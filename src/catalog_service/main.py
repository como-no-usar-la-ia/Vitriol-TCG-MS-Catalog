"""Catalog Service entry point."""

import asyncio
import signal
import sys
from contextlib import asynccontextmanager

import click
import uvicorn
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from mtcg_common.logging import configure_logging, get_logger
from mtcg_common.metrics import (
    PrometheusASGIMiddleware,
    init_metrics,
    metrics_endpoint,
)
from sqlalchemy import select

from catalog_service.adapters import get_adapter
from catalog_service.adapters.scryfall import ScryfallAdapter
from catalog_service.api.routes import router
from catalog_service.config import get_settings
from catalog_service.database import (
    close_db as close_db_engine,
)
from catalog_service.database import (
    get_db_session,
    init_db,
)
from catalog_service.db.models import Game
from catalog_service.db.repository import CatalogRepository
from catalog_service.startup import retry_with_backoff

settings = get_settings()

# Configure structured logging
configure_logging(
    service_name="catalog-service",
    environment=settings.environment if hasattr(settings, "environment") else "development",
    log_level=settings.log_level,
    json_format=True,
)

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup/shutdown."""
    logger.info("Starting Catalog Service...")

    # Initialize metrics
    init_metrics(
        service_name="catalog-service",
        service_version="0.1.0",
        environment=settings.environment if hasattr(settings, "environment") else "development",
    )

    # Initialize database (con reintentos: postgres puede tardar en compose)
    try:
        await retry_with_backoff("database connection", init_db)
        logger.info("Database connection established")
    except Exception as e:
        logger.error("Failed to connect to database", error=str(e))
        raise

    yield

    # Cleanup
    logger.info("Shutting down Catalog Service...")
    await close_db_engine()


# Create FastAPI app
app = FastAPI(
    title="Catalog Service",
    description="Card catalog management and resolution service",
    version="0.1.0",
    lifespan=lifespan,
)

# Prometheus metrics middleware (must be first)
app.add_middleware(PrometheusASGIMiddleware, app_name="catalog-service")

# Include routes
app.include_router(router)

# Exception handlers
@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """Global exception handler."""
    logger.exception("Unhandled exception", error=str(exc))
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"},
    )


@app.get("/")
async def root():
    return {
        "service": "catalog-service",
        "version": "0.1.0",
        "status": "running",
    }


@app.get("/health")
async def health():
    """Health check endpoint."""
    from datetime import UTC, datetime

    return {
        "status": "healthy",
        "service": "catalog-service",
        "version": "0.1.0",
        "timestamp": datetime.now(UTC).isoformat(),
    }


@app.get("/metrics")
async def metrics():
    """Metrics endpoint for observability."""
    return await metrics_endpoint()


# CLI
@click.group()
def cli():
    """Catalog Service CLI."""
    pass


@cli.command()
@click.option("--host", default=settings.api_host, help="Host to bind to")
@click.option("--port", default=settings.api_port, help="Port to bind to")
@click.option("--log-level", default=settings.log_level, help="Log level")
def serve(host: str, port: int, log_level: str):
    """Start the Catalog Service HTTP server."""

    def signal_handler(sig, frame):
        logger.info("Received shutdown signal")
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    uvicorn.run(
        "catalog_service.main:app",
        host=host,
        port=port,
        log_level=log_level.lower(),
    )


@cli.command("import-catalog")
@click.option("--game", default="mtg", help="Game code (mtg, lairen)")
def import_catalog(game: str):
    """Import catalog from external source (CLI utility)."""

    async def do_import():
        logger.info(f"Starting catalog import for game: {game}...")

        async with get_db_session() as db:
            # Get game record
            result = await db.execute(select(Game).where(Game.code == game))
            game_record = result.scalar_one_or_none()
            if not game_record:
                logger.error(f"Game '{game}' not found in database")
                return

            # Seleccionar adaptador según el juego
            try:
                adapter_factory = get_adapter(game)
            except ValueError:
                logger.error(f"No adapter available for game: {game}")
                return

            adapter = adapter_factory()
            try:
                cards = await adapter.fetch_bulk_data()
            finally:
                await adapter.close()

            logger.info(f"Fetched cards from {game} source", count=len(cards))

            # Upsert to database
            repo = CatalogRepository(db)
            stats = await repo.bulk_upsert(game_record.id, cards)

            logger.info(
                "Import completed",
                created=stats["created"],
                updated=stats["updated"],
                errors=stats["errors"],
            )

    asyncio.run(do_import())


@cli.command("import-translations")
@click.option(
    "--lang",
    default="all",
    help="Language code to import: es, fr, it, pt, de, or 'all' (default: all)",
)
@click.option("--dry-run", is_flag=True, help="Show counts without updating the database")
def import_translations(lang: str, dry_run: bool):
    """Import non-English card names (printed_name_*) from Scryfall.

    Fetches all cards in each requested language from the Scryfall search API
    (using the lang: operator), extracts the printed_name + oracle_id, and
    batch-updates the catalog_item table.

    Requires that import-catalog --game mtg has already been run so that
    oracle_ids exist in the attributes JSONB column.

    Example usage:
        catalog-service import-translations --lang es
        catalog-service import-translations --lang all --dry-run
    """
    supported_langs = ["es", "fr", "it", "pt", "de"]

    async def do_import():
        langs_to_import = supported_langs if lang == "all" else [lang]

        if lang != "all" and lang not in supported_langs:
            logger.error(
                "Unsupported language: %s. Must be one of: %s or 'all'",
                lang, ", ".join(supported_langs),
            )
            return

        adapter = ScryfallAdapter()
        try:
            for current_lang in langs_to_import:
                logger.info("Fetching Scryfall translations", lang=current_lang)

                # Scryfall search: lang:XX returns all cards printed in that language.
                # unique=cards ensures one result per oracle_id.
                raw_cards = await adapter._client.search_cards(
                    q=f"lang:{current_lang}", unique="cards"
                )

                # Build oracle_id → printed_name mapping.
                # Scryfall uses printed_name for the name as printed on the card.
                # For double-faced cards, printed_name may be on card_faces[0].
                oracle_to_name: dict[str, str] = {}
                for card in raw_cards:
                    oracle_id = card.get("oracle_id")
                    if not oracle_id:
                        continue

                    printed_name = card.get("printed_name")
                    if not printed_name:
                        # Double-faced cards: check first face
                        faces = card.get("card_faces", [])
                        if faces:
                            printed_name = faces[0].get("printed_name")
                    if not printed_name:
                        # Fallback: use regular name (may be English, but safe)
                        printed_name = card.get("name", "")

                    if oracle_id and printed_name:
                        oracle_to_name[oracle_id] = printed_name

                logger.info(
                    "Built translation map",
                    lang=current_lang,
                    count=len(oracle_to_name),
                )

                if dry_run:
                    logger.info(
                        "[DRY RUN] Would update up to %d catalog_item rows for lang=%s",
                        len(oracle_to_name), current_lang,
                    )
                    continue

                # Batch-update catalog_item using executemany.
                # Each oracle_id may map to multiple prints (same card, different sets),
                # so we UPDATE ALL rows matching that oracle_id at once.
                field_name = f"printed_name_{current_lang}"
                from sqlalchemy import text as sa_text

                update_stmt = sa_text(
                    f"UPDATE catalog_item "
                    f"SET {field_name} = :printed_name "
                    f"WHERE attributes->>'oracle_id' = :oracle_id"
                )
                params = [
                    {"oracle_id": oid, "printed_name": name}
                    for oid, name in oracle_to_name.items()
                ]

                batch_size = 500
                total_updated = 0
                async with get_db_session() as db:
                    for batch_start in range(0, len(params), batch_size):
                        batch = params[batch_start:batch_start + batch_size]
                        await db.execute(update_stmt, batch)
                        await db.commit()
                        total_updated += len(batch)
                        logger.info(
                            "Translation import progress",
                            lang=current_lang,
                            processed=total_updated,
                            total=len(params),
                        )

                logger.info(
                    "Translation import completed",
                    lang=current_lang,
                    oracle_ids_processed=len(oracle_to_name),
                )
        finally:
            await adapter.close()

    asyncio.run(do_import())


@cli.command()
@click.argument("query")
@click.option("--game", default="mtg", help="Game code (mtg, lairen)")
@click.option("--set-code", help="Filter by set code")
def search(query: str, game: str, set_code: str | None):
    """Search for a card by name (CLI utility)."""
    from catalog_service.config import get_settings

    settings = get_settings()

    async def do_search():
        async with get_db_session() as db:
            # Get game record
            result = await db.execute(select(Game).where(Game.code == game))
            game_record = result.scalar_one_or_none()
            if not game_record:
                logger.error(f"Game '{game}' not found in database")
                return

            repo = CatalogRepository(db)
            items = await repo.search_by_name(game_record.id, query, limit=settings.search_limit)

            if not items:
                logger.info("No results found", query=query, game=game)
                return

            for item in items:
                click.echo(
                    f"{item.canonical_name} ({item.set_code}) #{item.collector_number} "
                    f"- {item.rarity or ''}"
                )

    asyncio.run(do_search())


@cli.command("consumer")
def run_consumer():
    """Run the NATS event consumer."""

    async def start_consumer():
        from catalog_service.nats.consumer import IngestAcceptedConsumer
        from catalog_service.nats.handlers import IngestAcceptedHandler
        from catalog_service.nats.manager import NatsService, NatsServiceManager
        from catalog_service.services.resolution import CardResolutionService

        manager = NatsServiceManager(service_factory=NatsService)
        nats_service = await retry_with_backoff("NATS JetStream connection", manager.get_service)

        # Get settings for resolution service
        settings = get_settings()

        # Create resolution service factory
        def resolution_factory(session):
            return CardResolutionService(session, settings=settings)

        # Create handler
        handler = IngestAcceptedHandler(
            session_factory=get_db_session,
            resolution_service_factory=resolution_factory,
        )

        # Create and start consumer
        consumer = IngestAcceptedConsumer(
            js=nats_service.jetstream,
            handler=handler,
        )

        def signal_handler(sig, frame):
            logger.info("Received shutdown signal")
            sys.exit(0)

        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

        try:
            await consumer.start()
        except KeyboardInterrupt:
            logger.info("Received interrupt, shutting down...")
            await consumer.stop()
            await manager.close()

    asyncio.run(start_consumer())


@cli.command("outbox-relay")
def run_outbox_relay():
    """Run the outbox relay to publish events to NATS."""

    async def start_relay():
        from catalog_service.nats.manager import NatsService, NatsServiceManager
        from catalog_service.nats.publisher import OutboxRelay

        manager = NatsServiceManager(service_factory=NatsService)
        nats_service = await retry_with_backoff("NATS JetStream connection", manager.get_service)

        # Create and start relay
        relay = OutboxRelay(
            js=nats_service.jetstream,
            session_factory=get_db_session,
        )

        def signal_handler(sig, frame):
            logger.info("Received shutdown signal")
            sys.exit(0)

        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

        try:
            await relay.start()
        except KeyboardInterrupt:
            logger.info("Received interrupt, shutting down...")
            await relay.stop()
            await manager.close()

    asyncio.run(start_relay())


@cli.command("dlq-consumer")
def run_dlq_consumer():
    """Run the DLQ consumer to monitor failed messages."""

    async def start_dlq_consumer():
        from catalog_service.nats.dlq_consumer import DLQConsumer
        from catalog_service.nats.manager import NatsService, NatsServiceManager

        manager = NatsServiceManager(service_factory=NatsService)
        nats_service = await retry_with_backoff("NATS JetStream connection", manager.get_service)

        # Create and start DLQ consumer
        dlq_consumer = DLQConsumer(
            js=nats_service.jetstream,
            session_factory=get_db_session,
        )

        def signal_handler(sig, frame):
            logger.info("Received shutdown signal")
            sys.exit(0)

        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

        try:
            await dlq_consumer.start()
        except KeyboardInterrupt:
            logger.info("Received interrupt, shutting down...")
            await dlq_consumer.stop()
            await manager.close()

    asyncio.run(start_dlq_consumer())


if __name__ == "__main__":
    cli()
