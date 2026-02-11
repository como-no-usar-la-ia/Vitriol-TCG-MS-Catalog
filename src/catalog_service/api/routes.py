"""HTTP routes for catalog admin operations."""

import logging
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from catalog_service.adapters.scryfall import ScryfallAdapter, ScryfallAPIError
from catalog_service.api.dependencies import RequestContext, get_request_context
from catalog_service.db.models import CatalogItem, Game
from catalog_service.db.repository import CatalogRepository

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/catalog", tags=["catalog"])


# Dependency for database session
async def get_db() -> AsyncSession:  # type: ignore
    """Get database session (to be implemented)."""
    raise NotImplementedError("Database session dependency not yet implemented")


# Request/Response models
class ImportRequest(BaseModel):
    """Request model for catalog import."""

    game_code: str = Field(..., description="Game code (e.g., 'mtg')")
    full_import: bool = Field(default=True, description="Import all cards or incremental")


class ImportResponse(BaseModel):
    """Response model for catalog import."""

    status: str
    created: int
    updated: int
    errors: int
    total_processed: int
    message: str | None = None


class CatalogItemResponse(BaseModel):
    """Response model for a catalog item."""

    id: UUID
    canonical_name: str
    set_code: str
    collector_number: str
    rarity: str | None
    type_line: str | None
    image_uri: str | None

    @classmethod
    def from_db(cls, item: CatalogItem) -> "CatalogItemResponse":
        return cls(
            id=item.id,
            canonical_name=item.canonical_name,
            set_code=item.set_code,
            collector_number=item.collector_number,
            rarity=item.rarity,
            type_line=item.type_line,
            image_uri=item.image_uri,
        )


class ResolveRequest(BaseModel):
    """Request model for manual card resolution."""

    raw_text: str = Field(..., description="Raw card text to resolve")
    set_code: str | None = Field(None, description="Optional set code filter")


class ResolveResponse(BaseModel):
    """Response model for card resolution."""

    found: bool
    candidates: list[CatalogItemResponse]
    message: str | None = None


# Routes
@router.post("/import", response_model=ImportResponse)
async def import_catalog(
    request: ImportRequest,
    ctx: RequestContext = Depends(get_request_context),
    db: AsyncSession = Depends(get_db),
) -> ImportResponse:
    """Import catalog from external source (e.g., Scryfall).

    This endpoint triggers a bulk import of card data from the
    external API for the specified game.

    Requires X-Tenant-ID header for authorization and auditing.
    """
    log_ctx = ctx.log_context()

    if request.game_code != "mtg":
        raise HTTPException(status_code=400, detail="Only 'mtg' is currently supported")

    try:
        # Get game_id from database
        game_result = await db.execute(select(Game).where(Game.code == "mtg"))
        game = game_result.scalar_one_or_none()
        if not game:
            raise HTTPException(status_code=404, detail="Game 'mtg' not found in database")

        logger.info(f"Starting catalog import for game={request.game_code}", extra=log_ctx)

        # Initialize adapter and fetch data
        adapter = ScryfallAdapter()
        try:
            cards = await adapter.fetch_bulk_data()
        finally:
            await adapter.close()

        logger.info(f"Fetched {len(cards)} cards from Scryfall", extra=log_ctx)

        # Upsert to database
        repo = CatalogRepository(db)
        stats = await repo.bulk_upsert(
            game_id=game.id,
            cards=cards,
            batch_size=1000,
        )

        total_processed = stats["created"] + stats["updated"] + stats["errors"]

        logger.info(
            f"Import completed: {stats['created']} new, {stats['updated']} updated, {stats['errors']} errors",
            extra=log_ctx,
        )

        return ImportResponse(
            status="completed",
            created=stats["created"],
            updated=stats["updated"],
            errors=stats["errors"],
            total_processed=total_processed,
            message=f"Import completed: {stats['created']} new, {stats['updated']} updated, {stats['errors']} errors",
        )

    except HTTPException:
        # Re-raise HTTP exceptions as-is
        raise
    except Exception as e:
        logger.exception("Failed to import catalog", extra=log_ctx)
        raise HTTPException(status_code=500, detail=f"Import failed: {e}")


@router.get("/items", response_model=list[CatalogItemResponse])
async def search_catalog(
    game_code: str = Query(..., description="Game code filter"),
    name: str | None = Query(None, description="Name search (fuzzy)"),
    set_code: str | None = Query(None, description="Set code filter"),
    limit: int = Query(10, ge=1, le=100, description="Max results"),
    offset: int = Query(0, ge=0, description="Skip N results"),
    ctx: RequestContext = Depends(get_request_context),
    db: AsyncSession = Depends(get_db),
) -> list[CatalogItemResponse]:
    """Search catalog items.

    Supports fuzzy name search using pg_trgm.
    Requires X-Tenant-ID header for authorization.
    """
    log_ctx = ctx.log_context()

    # Get game_id
    game_result = await db.execute(select(Game).where(Game.code == game_code))
    game = game_result.scalar_one_or_none()
    if not game:
        raise HTTPException(status_code=404, detail=f"Game '{game_code}' not found")

    repo = CatalogRepository(db)

    if name:
        # Fuzzy name search
        logger.debug(f"Searching catalog: name={name}, set_code={set_code}, offset={offset}, limit={limit}", extra=log_ctx)
        items = await repo.search_by_name(game.id, name, limit=limit, offset=offset)
    else:
        # Get by set (simplified)
        # TODO: Implement more complex filtering
        items = []

    return [CatalogItemResponse.from_db(item) for item in items]


@router.post("/resolve", response_model=ResolveResponse)
async def resolve_card(
    request: ResolveRequest,
    ctx: RequestContext = Depends(get_request_context),
    db: AsyncSession = Depends(get_db),
) -> ResolveResponse:
    """Manually resolve a card from raw text.

    This endpoint can be used for testing or reprocessing failed resolutions.
    Requires X-Tenant-ID header for authorization.
    """
    log_ctx = ctx.log_context()

    # Get game_id
    game_result = await db.execute(select(Game).where(Game.code == "mtg"))
    game = game_result.scalar_one_or_none()
    if not game:
        raise HTTPException(status_code=404, detail="Game 'mtg' not found")

    logger.info(f"Resolving card: raw_text={request.raw_text!r}", extra=log_ctx)

    # Use Scryfall adapter to search
    adapter = ScryfallAdapter()
    try:
        search_results = await adapter.search_by_name(request.raw_text, request.set_code)
    except ScryfallAPIError as e:
        # Scryfall is unavailable (firewall, timeout, etc.)
        # Return a graceful response instead of 500 error
        logger.warning(f"Scryfall API unavailable during resolution: {e}", extra=log_ctx)
        return ResolveResponse(
            found=False,
            candidates=[],
            message="Card resolution service temporarily unavailable"
        )
    except Exception as e:
        # Log other unexpected errors
        logger.error(f"Unexpected error during resolution: {e}", extra=log_ctx)
        return ResolveResponse(
            found=False,
            candidates=[],
            message="Card resolution failed"
        )
    finally:
        await adapter.close()

    if not search_results:
        logger.info(f"No matches found for: {request.raw_text!r}", extra=log_ctx)
        return ResolveResponse(found=False, candidates=[], message="No matches found")

    # Map Scryfall results to our catalog
    repo = CatalogRepository(db)
    candidates = []

    for result in search_results[:10]:  # Limit to 10 candidates
        # Try to find in our catalog by Scryfall ID
        scryfall_id = result.get("id")
        if scryfall_id:
            item = await repo.get_by_external_id("scryfall", scryfall_id)
            if item:
                candidates.append(CatalogItemResponse.from_db(item))

    logger.info(f"Resolution completed: {len(candidates)} candidate(s) found", extra=log_ctx)

    return ResolveResponse(
        found=len(candidates) > 0,
        candidates=candidates,
        message=f"Found {len(candidates)} candidate(s)",
    )


@router.get("/items/{item_id}", response_model=CatalogItemResponse)
async def get_catalog_item(
    item_id: UUID,
    ctx: RequestContext = Depends(get_request_context),
    db: AsyncSession = Depends(get_db),
) -> CatalogItemResponse:
    """Get a specific catalog item by ID.

    Requires X-Tenant-ID header for authorization.
    """
    log_ctx = ctx.log_context()
    logger.info(f"Fetching catalog item: {item_id}", extra=log_ctx)

    repo = CatalogRepository(db)
    item = await repo.get_by_id(item_id)

    if not item:
        raise HTTPException(status_code=404, detail=f"Catalog item {item_id} not found")

    return CatalogItemResponse.from_db(item)


@router.get("/health")
async def health_check() -> dict[str, str]:
    """Health check endpoint."""
    return {"status": "healthy", "service": "catalog-service"}


@router.get("/sets")
async def get_sets(
    game_code: str | None = Query(None, description="Game code filter"),
    ctx: RequestContext = Depends(get_request_context),
    db: AsyncSession = Depends(get_db),
) -> list[dict]:
    """Get all distinct sets with card counts.

    Requires X-Tenant-ID header for authorization.
    """
    log_ctx = ctx.log_context()

    # Get game_id if game_code is provided
    game_id = None
    if game_code:
        game_result = await db.execute(select(Game).where(Game.code == game_code))
        game = game_result.scalar_one_or_none()
        if not game:
            raise HTTPException(status_code=404, detail=f"Game '{game_code}' not found")
        game_id = game.id

    repo = CatalogRepository(db)
    sets = await repo.get_distinct_sets(game_id)

    logger.debug(f"Retrieved {len(sets)} sets", extra=log_ctx)
    return sets


@router.get("/rarities")
async def get_rarities(
    game_code: str | None = Query(None, description="Game code filter"),
    ctx: RequestContext = Depends(get_request_context),
    db: AsyncSession = Depends(get_db),
) -> list[str]:
    """Get all distinct rarity values.

    Requires X-Tenant-ID header for authorization.
    """
    log_ctx = ctx.log_context()

    # Get game_id if game_code is provided
    game_id = None
    if game_code:
        game_result = await db.execute(select(Game).where(Game.code == game_code))
        game = game_result.scalar_one_or_none()
        if not game:
            raise HTTPException(status_code=404, detail=f"Game '{game_code}' not found")
        game_id = game.id

    repo = CatalogRepository(db)
    rarities = await repo.get_distinct_rarities(game_id)

    logger.debug(f"Retrieved {len(rarities)} rarities", extra=log_ctx)
    return rarities


@router.get("/types")
async def get_types(
    game_code: str | None = Query(None, description="Game code filter"),
    ctx: RequestContext = Depends(get_request_context),
    db: AsyncSession = Depends(get_db),
) -> list[str]:
    """Get all distinct card types.

    Requires X-Tenant-ID header for authorization.
    """
    log_ctx = ctx.log_context()

    # Get game_id if game_code is provided
    game_id = None
    if game_code:
        game_result = await db.execute(select(Game).where(Game.code == game_code))
        game = game_result.scalar_one_or_none()
        if not game:
            raise HTTPException(status_code=404, detail=f"Game '{game_code}' not found")
        game_id = game.id

    repo = CatalogRepository(db)
    types = await repo.get_distinct_types(game_id)

    logger.debug(f"Retrieved {len(types)} types", extra=log_ctx)
    return types
