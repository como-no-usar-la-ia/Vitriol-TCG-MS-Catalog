"""SQLAlchemy models for catalog tables."""

from datetime import UTC, date, datetime
from uuid import UUID, uuid4

from pgvector.sqlalchemy import Vector
from sqlalchemy import Boolean, Date, DateTime, ForeignKey, Integer, Numeric, SmallInteger, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

# Import shared models from mtcg_common
from mtcg_common.db.models import Base, OutboxEvent, ProcessedEvent, OutboxPoison


def utc_now() -> datetime:
    """Return current UTC datetime (timezone-aware)."""
    return datetime.now(UTC)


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

    # Relationships
    formats: Mapped[list["GameFormat"]] = relationship("GameFormat", back_populates="game")


class GameFormat(Base):
    """Game format table - play formats for each game (Commander, Standard, etc.).

    Maps to: game_format
    """

    __tablename__ = "game_format"
    __table_args__ = (
        UniqueConstraint("game_id", "code", name="uq_game_format"),
    )

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    game_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("game.id"), nullable=False
    )
    code: Mapped[str] = mapped_column(String(50), nullable=False)  # 'commander', 'standard', etc.
    name: Mapped[str] = mapped_column(String(100), nullable=False)  # 'Commander', 'Standard', etc.
    ruleset_version: Mapped[str | None] = mapped_column(String(20))
    constraints: Mapped[dict] = mapped_column(JSONB, default=dict)  # deck size, card limits, etc.
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)

    # Relationships
    game: Mapped["Game"] = relationship("Game", back_populates="formats")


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

    # Embedding dimension for BGE-M3
    EMBEDDING_DIM = 1024

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), primary_key=True, default=uuid4
    )
    catalog_item_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("catalog_item.id", ondelete="CASCADE"), nullable=False, unique=True
    )

    # Vector embedding (1024 dimensions for BGE-M3)
    # Uses pgvector extension for efficient similarity search
    embedding = mapped_column(Vector(1024), nullable=True)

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
