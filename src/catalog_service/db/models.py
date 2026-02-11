"""SQLAlchemy models for catalog tables."""

from datetime import UTC, date, datetime
from uuid import UUID, uuid4

from pgvector.sqlalchemy import Vector
from sqlalchemy import Boolean, Date, DateTime, ForeignKey, Integer, Numeric, SmallInteger, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utc_now() -> datetime:
    """Return current UTC datetime (timezone-aware)."""
    return datetime.now(UTC)


class Base(DeclarativeBase):
    """Base class for all models."""

    pass


class Game(Base):
    """Game table - TCG types (MTG, Pokémon, Yu-Gi-Oh!).

    Maps to: game
    """

    __tablename__ = "game"

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    code: Mapped[str] = mapped_column(String(20), unique=True, nullable=False)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class CatalogItem(Base):
    """Catalog item table - global card repository.

    Maps to: catalog_item
    """

    __tablename__ = "catalog_item"

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    game_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)

    # Card identification
    canonical_name: Mapped[str] = mapped_column(String(300), nullable=False)
    set_code: Mapped[str] = mapped_column(String(20), nullable=False)
    collector_number: Mapped[str] = mapped_column(String(20), nullable=False)

    # Card details
    rarity: Mapped[str | None] = mapped_column(String(20))
    type_line: Mapped[str | None] = mapped_column(String(300))
    oracle_text: Mapped[str | None] = mapped_column(Text)
    mana_cost: Mapped[str | None] = mapped_column(String(100))
    cmc: Mapped[float | None] = mapped_column(Numeric(10, 2))

    # Game-specific attributes (flexible schema)
    attributes: Mapped[dict] = mapped_column(JSONB, default=dict)

    # Images
    image_uri: Mapped[str | None] = mapped_column(Text)
    image_uri_small: Mapped[str | None] = mapped_column(Text)

    # Metadata
    released_at: Mapped[date | None] = mapped_column(Date)
    is_reprint: Mapped[bool] = mapped_column(Boolean, default=False)
    is_digital: Mapped[bool] = mapped_column(Boolean, default=False)

    # Timestamps
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)

    # Unique constraint
    __table_args__ = (
        UniqueConstraint("game_id", "set_code", "collector_number", name="uq_catalog_item"),
    )

    # Relationships
    external_ids: Mapped[list["CatalogItemExternalId"]] = relationship(
        "CatalogItemExternalId", back_populates="catalog_item", cascade="all, delete-orphan"
    )
    embedding: Mapped["CatalogEmbedding"] = relationship(
        "CatalogEmbedding", back_populates="catalog_item", uselist=False, cascade="all, delete-orphan"
    )


class CatalogItemExternalId(Base):
    """External IDs for catalog items (Scryfall, TCGPlayer, etc.).

    Maps to: catalog_item_external_id
    """

    __tablename__ = "catalog_item_external_id"

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    catalog_item_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("catalog_item.id", ondelete="CASCADE"), nullable=False
    )
    source: Mapped[str] = mapped_column(String(50), nullable=False)  # 'scryfall', 'tcgplayer', etc.
    external_id: Mapped[str] = mapped_column(String(200), nullable=False)
    external_uri: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)

    # Unique constraints
    __table_args__ = (
        UniqueConstraint("catalog_item_id", "source", name="uq_catalog_item_external_id_item"),
        UniqueConstraint("source", "external_id", name="uq_catalog_item_external_id_source"),
    )

    # Relationships
    catalog_item: Mapped["CatalogItem"] = relationship("CatalogItem", back_populates="external_ids")


class CatalogEmbedding(Base):
    """Vector embeddings for semantic search.

    Maps to: catalog_embedding
    """

    __tablename__ = "catalog_embedding"

    # Embedding dimension for OpenAI ada-002 / text-embedding-3-small
    EMBEDDING_DIM = 1536

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    catalog_item_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("catalog_item.id", ondelete="CASCADE"), nullable=False, unique=True
    )

    # Vector embedding (1536 dimensions for OpenAI embeddings)
    # Uses pgvector extension for efficient similarity search
    embedding = mapped_column(Vector(1536), nullable=True)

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

    # Relationships
    catalog_item: Mapped["CatalogItem"] = relationship("CatalogItem", back_populates="embedding")


class IngestionItem(Base):
    """Ingestion item table - individual cards being processed.

    Maps to: ingestion_item

    Note: This model is read-only for Catalog Service.
    The Ingest Service owns this table.
    """

    __tablename__ = "ingestion_item"

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    ingestion_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("ingestion.id", ondelete="CASCADE"), nullable=False
    )
    item_index: Mapped[int] = mapped_column(Integer, nullable=False)

    # Input
    raw_text: Mapped[str] = mapped_column(Text, nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, default=1)
    # 'metadata' is reserved in SQLAlchemy, use 'meta' mapped to 'metadata' column
    meta: Mapped[dict] = mapped_column("metadata", JSONB, default=dict)

    # Resolution result (0=pending, 1=resolved, 2=unresolved, 3=failed)
    status: Mapped[int] = mapped_column(SmallInteger, default=0)
    catalog_item_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("catalog_item.id")
    )

    # For ambiguous matches
    candidates: Mapped[list] = mapped_column(JSONB, default=list)
    resolution_reason: Mapped[str | None] = mapped_column(String(50))

    # Timestamps
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    # Unique constraint
    __table_args__ = (
        UniqueConstraint("ingestion_id", "item_index", name="uq_ingestion_item"),
    )
