"""SQLAlchemy models for Catalog Service.

This service owns the catalog data and imports shared models from mtcg_common.
Only Catalog-specific models are defined here.

WHY CatalogEmbedding is defined here (not in mtcg-common):
- CatalogEmbedding uses pgvector.sqlalchemy.Vector type for the embedding column
- pgvector is only installed in services that need it (Catalog, Vector)
- If defined in mtcg-common, services without pgvector (like Search) would fail to import
- This is a deliberate design decision to avoid forcing pgvector dependency on all services

Models defined locally:
- CatalogEmbedding: Vector embeddings (requires pgvector)
"""

from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from mtcg_common.db.catalog import (
    CatalogItem,
    CatalogItemExternalId,
    Game,
    GameFormat,
)

# Import shared models from mtcg_common
from mtcg_common.db.models import Base, OutboxEvent, OutboxPoison, ProcessedEvent
from pgvector.sqlalchemy import Vector
from sqlalchemy import DateTime, ForeignKey, String, Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship


def utc_now() -> datetime:
    """Return current UTC datetime (timezone-aware)."""
    return datetime.now(UTC)


# Note: CatalogItem is imported directly from mtcg_common.db.catalog
# We do NOT subclass it to avoid SQLAlchemy "multiple classes for same table" error
# Catalog Service is the owner but uses the shared model


class CatalogEmbedding(Base):
    """Vector embeddings for semantic search.

    WHY THIS MODEL IS DEFINED LOCALLY (not in mtcg-common):
    - The 'embedding' column uses pgvector.sqlalchemy.Vector type
    - pgvector is only installed in Catalog and Vector services
    - Other services (Search, BFF, etc.) don't have pgvector and would fail on import
    - This allows shared catalog models without forcing pgvector on all services

    Maps to: catalog_embedding
    """

    __tablename__ = "catalog_embedding"
    __table_args__ = {'extend_existing': True}  # Allow multiple definitions for Alembic

    # Embedding dimension for multilingual-e5-large
    EMBEDDING_DIM = 1024

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    catalog_item_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("catalog_item.id", ondelete="CASCADE"), nullable=False, unique=True
    )

    # Vector embedding (1024 dimensions for multilingual-e5-large)
    # Requires pgvector extension
    embedding: Mapped[Any] = mapped_column(Vector(1024), nullable=True)

    # Embedding metadata
    embedding_model: Mapped[str] = mapped_column(String(100), nullable=False)
    embedding_version: Mapped[int] = mapped_column(default=1)

    # Pre-computed filters for hybrid search
    filters: Mapped[dict] = mapped_column(JSONB, default=dict)

    # Debug/audit
    doc_text: Mapped[str | None] = mapped_column(Text)

    # Timestamps
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)

    # Relationships - unidirectional (no back_populates in CatalogItem)
    # This avoids the need to define the relationship in mtcg-common
    catalog_item: Mapped["CatalogItem"] = relationship(
        "CatalogItem",
        foreign_keys=[catalog_item_id],
        lazy="joined",  # Eager load for Catalog Service
    )


__all__ = [
    # Shared infrastructure models
    "Base",
    "OutboxEvent",
    "ProcessedEvent",
    "OutboxPoison",
    # Catalog models (from mtcg-common)
    "Game",
    "GameFormat",
    "CatalogItem",
    "CatalogItemExternalId",
    # Catalog models (defined locally due to pgvector)
    "CatalogEmbedding",
]
