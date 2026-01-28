"""Catalog Service entry point."""

import asyncio
import logging
from contextlib import asynccontextmanager

import click
import uvicorn
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from catalog_service.api.routes import router
from catalog_service.config import get_settings
from catalog_service.database import (
    async_session_maker,
    close_db as close_db_engine,
    get_db_session,
    init_db,
)
from catalog_service.adapters.scryfall import ScryfallAdapter
from catalog_service.db.models import Game
from catalog_service.db.repository import CatalogRepository

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

settings = get_settings()


# FastAPI dependency for database session
async def get_db() -> AsyncSession:  # type: ignore
    """Get database session (auto-managed by FastAPI)."""
    async with async_session_maker() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup/shutdown."""
    logger.info("Starting Catalog Service...")

    # Initialize database
    try:
        await init_db()
        logger.info("Database connection established")
    except Exception as e:
        logger.error(f"Failed to connect to database: {e}")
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

# Include routes with proper dependency injection
from catalog_service.api import routes as api_routes

app.include_router(router)

# Override the placeholder get_db dependency with the real implementation
app.dependency_overrides[api_routes.get_db] = get_db

# Exception handlers
@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """Global exception handler."""
    logger.exception(f"Unhandled exception: {exc}")
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"},
    )


# Health check
@app.get("/")
async def root():
    return {
        "service": "catalog-service",
        "version": "0.1.0",
        "status": "running",
    }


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
    uvicorn.run(
        "catalog_service.main:app",
        host=host,
        port=port,
        log_level=log_level.lower(),
    )


@cli.command("import-catalog")
def import_catalog():
    """Import catalog from external source (CLI utility)."""

    async def do_import():
        logger.info("Starting catalog import...")

        async with get_db_session() as db:
            # Get MTG game record
            result = await db.execute(select(Game).where(Game.code == "mtg"))
            game = result.scalar_one_or_none()
            if not game:
                logger.error("Game 'mtg' not found in database")
                return

            # Fetch from Scryfall
            adapter = ScryfallAdapter()
            try:
                cards = await adapter.fetch_bulk_data()
            finally:
                await adapter.close()

            logger.info(f"Fetched {len(cards)} cards from Scryfall")

            # Upsert to database
            repo = CatalogRepository(db)
            stats = await repo.bulk_upsert(game.id, cards)

            logger.info(
                f"Import completed: {stats['created']} created, "
                f"{stats['updated']} updated, {stats['errors']} errors"
            )

    asyncio.run(do_import())


@cli.command()
@click.argument("query")
@click.option("--set-code", help="Filter by set code")
def search(query: str, set_code: str | None):
    """Search for a card by name (CLI utility)."""
    async def do_search():
        async with get_db_session() as db:
            # Get MTG game record
            result = await db.execute(select(Game).where(Game.code == "mtg"))
            game = result.scalar_one_or_none()
            if not game:
                logger.error("Game 'mtg' not found in database")
                return

            repo = CatalogRepository(db)
            items = await repo.search_by_name(game.id, query, limit=10)

            if not items:
                logger.info(f"No results found for: {query}")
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
        from catalog_service.nats.client import get_nats_service, close_nats_service
        from catalog_service.nats.consumer import IngestAcceptedConsumer
        from catalog_service.nats.handlers import IngestAcceptedHandler
        from catalog_service.services.resolution import CardResolutionService

        # Initialize NATS
        nats_service = await get_nats_service()

        # Create resolution service factory
        def resolution_factory(session):
            return CardResolutionService(session)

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

        try:
            await consumer.start()
        except KeyboardInterrupt:
            logger.info("Received interrupt, shutting down...")
            await consumer.stop()
            await close_nats_service()

    asyncio.run(start_consumer())


@cli.command("outbox-relay")
def run_outbox_relay():
    """Run the outbox relay to publish events to NATS."""

    async def start_relay():
        from catalog_service.nats.client import get_nats_service, close_nats_service
        from catalog_service.nats.publisher import OutboxRelay

        # Initialize NATS
        nats_service = await get_nats_service()

        # Create and start relay
        relay = OutboxRelay(
            js=nats_service.jetstream,
            session_factory=get_db_session,
        )

        try:
            await relay.start()
        except KeyboardInterrupt:
            logger.info("Received interrupt, shutting down...")
            await relay.stop()
            await close_nats_service()

    asyncio.run(start_relay())


@cli.command("dlq-consumer")
def run_dlq_consumer():
    """Run the DLQ consumer to monitor failed messages."""

    async def start_dlq_consumer():
        from catalog_service.nats.client import get_nats_service, close_nats_service
        from catalog_service.nats.dlq_consumer import DLQConsumer

        # Initialize NATS
        nats_service = await get_nats_service()

        # Create and start DLQ consumer
        dlq_consumer = DLQConsumer(
            js=nats_service.jetstream,
            session_factory=get_db_session,
        )

        try:
            await dlq_consumer.start()
        except KeyboardInterrupt:
            logger.info("Received interrupt, shutting down...")
            await dlq_consumer.stop()
            await close_nats_service()

    asyncio.run(start_dlq_consumer())


if __name__ == "__main__":
    cli()
