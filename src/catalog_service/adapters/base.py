"""Base game adapter interface."""

from abc import ABC, abstractmethod
from datetime import date
from typing import Any

from pydantic import BaseModel


class CatalogCardData(BaseModel):
    """Normalized card data for catalog storage.

    All fields are optional at the base level since different TCGs
    may have different attributes. The `attributes` JSONB field
    stores game-specific data.
    """

    game_id: str
    canonical_name: str
    set_code: str
    collector_number: str
    rarity: str | None = None
    type_line: str | None = None
    oracle_text: str | None = None
    mana_cost: str | None = None
    cmc: float | None = None
    image_uri: str | None = None
    image_uri_small: str | None = None
    released_at: date | None = None
    is_reprint: bool = False
    is_digital: bool = False
    attributes: dict[str, Any] = {}

    # External IDs
    external_ids: dict[str, str] = {}  # {source: id, source2: id}


class GameAdapter(ABC):
    """Abstract base for game-specific catalog adapters.

    Each TCG (MTG, Pokémon, Yu-Gi-Oh!) has its own data format
    and external APIs. This interface defines the contract for
    normalizing that data into our unified catalog schema.
    """

    @property
    @abstractmethod
    def game_code(self) -> str:
        """Game identifier (e.g., 'mtg', 'pokemon', 'yugioh')."""
        ...

    @abstractmethod
    async def fetch_bulk_data(self) -> list[CatalogCardData]:
        """Fetch and parse all cards from the external source.

        Returns a list of normalized card data ready for database insertion.
        Should handle pagination, rate limiting, and retries internally.
        """
        ...

    @abstractmethod
    async def search_by_name(
        self, query: str, set_code: str | None = None
    ) -> list[dict[str, Any]]:
        """Search for cards by name, optionally filtered by set.

        Returns raw search results with confidence scoring for resolution.
        """
        ...

    @abstractmethod
    def normalize_card(self, raw_card: dict[str, Any]) -> CatalogCardData:
        """Convert a raw card from the external API to our schema.

        This is the core normalization method that maps game-specific
        fields to our unified catalog schema.
        """
        ...
