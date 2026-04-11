"""FastAPI dependencies for request context."""

import logging
from dataclasses import dataclass
from typing import Annotated
from uuid import UUID

from fastapi import Depends, Header, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from catalog_service.db.models import Game

logger = logging.getLogger(__name__)


async def get_game_by_code(db: AsyncSession, game_code: str) -> Game:
    """Buscar un Game por código. Lanza HTTPException 404 si no existe.

    Reutilizable desde routes, resolution service, y CLI.
    """
    result = await db.execute(select(Game).where(Game.code == game_code))
    game = result.scalar_one_or_none()
    if not game:
        raise HTTPException(status_code=404, detail=f"Game '{game_code}' not found")
    return game


async def validate_internal_token(
    x_internal_token: Annotated[str | None, Header(alias="X-Internal-Token")] = None,
) -> None:
    """Validar que el request provenga del BFF (internal token)."""
    from catalog_service.config import get_settings
    settings = get_settings()
    if not settings.internal_api_secret:
        return  # Dev mode: sin validación
    if x_internal_token != settings.internal_api_secret:
        raise HTTPException(status_code=403, detail="Invalid internal token")


@dataclass
class RequestContext:
    """Request context with tenant and tracing information."""

    tenant_id: UUID
    correlation_id: str | None = None
    user_id: str | None = None

    def log_context(self) -> dict:
        """Return context dict for structured logging."""
        ctx = {"tenant_id": str(self.tenant_id)}
        if self.correlation_id:
            ctx["correlation_id"] = self.correlation_id
        if self.user_id:
            ctx["user_id"] = self.user_id
        return ctx


async def get_request_context(
    x_tenant_id: str = Header(..., description="Tenant UUID"),
    x_correlation_id: str | None = Header(None, description="Correlation ID for tracing"),
    x_user_id: str | None = Header(None, description="User ID"),
    _internal: None = Depends(validate_internal_token),
) -> RequestContext:
    """Extract and validate request context from headers.

    Required headers:
    - X-Tenant-ID: UUID of the tenant (required for all requests)

    Optional headers:
    - X-Correlation-ID: Trace ID for distributed tracing
    - X-User-ID: User identifier (when applicable)
    """
    try:
        tenant_uuid = UUID(x_tenant_id)
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail="Invalid X-Tenant-ID header: must be a valid UUID",
        )

    ctx = RequestContext(
        tenant_id=tenant_uuid,
        correlation_id=x_correlation_id,
        user_id=x_user_id,
    )

    logger.debug(f"Request context: {ctx.log_context()}")
    return ctx


async def get_optional_request_context(
    x_tenant_id: str | None = Header(None, description="Tenant UUID"),
    x_correlation_id: str | None = Header(None, description="Correlation ID for tracing"),
    x_user_id: str | None = Header(None, description="User ID"),
) -> RequestContext | None:
    """Extract request context from headers (optional).

    Returns None if X-Tenant-ID is not provided.
    Used for public endpoints like health checks.
    """
    if not x_tenant_id:
        return None

    try:
        tenant_uuid = UUID(x_tenant_id)
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail="Invalid X-Tenant-ID header: must be a valid UUID",
        )

    return RequestContext(
        tenant_id=tenant_uuid,
        correlation_id=x_correlation_id,
        user_id=x_user_id,
    )


async def get_db_session() -> AsyncSession:
    """Get database session for FastAPI dependency injection."""
    from catalog_service.database import async_session_maker

    async with async_session_maker() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
