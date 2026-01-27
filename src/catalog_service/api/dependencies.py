"""FastAPI dependencies for request context."""

import logging
from dataclasses import dataclass
from uuid import UUID

from fastapi import Header, HTTPException

logger = logging.getLogger(__name__)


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
            detail=f"Invalid X-Tenant-ID header: must be a valid UUID",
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
            detail=f"Invalid X-Tenant-ID header: must be a valid UUID",
        )

    return RequestContext(
        tenant_id=tenant_uuid,
        correlation_id=x_correlation_id,
        user_id=x_user_id,
    )
