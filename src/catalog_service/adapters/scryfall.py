"""Scryfall API client and adapter for MTG catalog import.

Scryfall API documentation: https://scryfall.com/docs/api
"""

import asyncio
import logging
from datetime import UTC, date, datetime
from typing import Any

import httpx

from catalog_service.adapters.base import CatalogCardData, GameAdapter

logger = logging.getLogger(__name__)


class ScryfallAPIError(Exception):
    """Error from Scryfall API."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class ScryfallClient:
    """Client for Scryfall API with rate limiting and bulk data support.

    Scryfall asks for 50-75ms delay between requests.
    Bulk data updates once per day around midnight Pacific.
    """

    BULK_DATA_URL = "https://api.scryfall.com/bulk-data"
    CARDS_URL = "https://api.scryfall.com/cards"

    def __init__(
        self,
        base_url: str = "https://api.scryfall.com",
        request_delay_ms: int = 75,
        timeout: float = 30.0,
        user_agent: str = "MTCG-CatalogService/0.1.0",
    ) -> None:
        self._client = httpx.AsyncClient(
            base_url=base_url,
            timeout=timeout,
            headers={
                "User-Agent": user_agent,
                "Accept": "application/json",
            },
        )
        self._request_delay = request_delay_ms / 1000.0
        self._last_request_time = 0.0

    async def close(self) -> None:
        """Close the HTTP client."""
        await self._client.aclose()

    async def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        """Make a rate-limited request to Scryfall API."""
        # Rate limiting: Scryfall asks for 50-75ms between requests
        now = asyncio.get_event_loop().time()
        time_since_last = now - self._last_request_time
        if time_since_last < self._request_delay:
            await asyncio.sleep(self._request_delay - time_since_last)

        response = await self._client.request(method, path, **kwargs)
        self._last_request_time = asyncio.get_event_loop().time()

        # Scryfall returns 429 for rate limit, but with our delay we shouldn't hit it
        if response.status_code >= 400:
            raise ScryfallAPIError(
                f"Scryfall API error: {response.status_code} {response.text}",
                status_code=response.status_code,
            )

        return response.json()

    async def get_bulk_data_types(self) -> dict[str, Any]:
        """Get available bulk data types.

        Returns:
            Dict with bulk data information including download URIs.
            Example: {
                "data": [
                    {
                        "object": "bulk_data",
                        "id": "...",
                        "type": "default_cards",
                        "download_uri": "https://...",
                        "updated_at": "2024-01-01",
                        ...
                    },
                    ...
                ]
            }
        """
        return await self._request("GET", "/bulk-data")

    async def download_bulk_data(self, bulk_data_uri: str) -> list[dict[str, Any]]:
        """Download and parse bulk card data.

        Args:
            bulk_data_uri: URI from bulk data endpoint

        Returns:
            List of card objects
        """
        logger.info(f"Downloading bulk data from {bulk_data_uri}")
        # For bulk data downloads, Scryfall recommends streaming the file
        # but for simplicity we'll load it into memory
        response = await self._client.get(bulk_data_uri)
        return response.json()

    async def get_card_by_scryfall_id(self, scryfall_id: str) -> dict[str, Any]:
        """Get a single card by Scryfall ID."""
        return await self._request("GET", f"/cards/{scryfall_id}")

    async def search_cards(
        self, q: str, set_code: str | None = None, unique: str = "cards"
    ) -> list[dict[str, Any]]:
        """Search for cards using Scryfall syntax.

        Args:
            q: Search query (Scryfall syntax)
            set_code: Optional set code to filter
            unique: Strategy for duplicates - 'cards', 'art', 'prints', etc.

        Returns:
            List of card objects (empty if no results)
        """
        if set_code:
            q = f"set:{set_code} {q}"

        results = []
        url = f"/cards/search?q={q}&unique={unique}"

        while url:
            try:
                data = await self._request("GET", url)
            except ScryfallAPIError as e:
                # Scryfall returns 404 when no results found
                if e.status_code == 404:
                    break
                raise

            results.extend(data.get("data", []))

            # Scryfall uses `has_more` and `next_page` for pagination
            if data.get("has_more"):
                url = data["next_page"]
            else:
                url = None

        return results


class ScryfallAdapter(GameAdapter):
    """MTG adapter using Scryfall as the data source.

    Scryfall provides:
    - Bulk data downloads for full catalog import
    - Search API for card resolution
    - Comprehensive card metadata including images
    """

    GAME_ID = "mtg"  # Will be resolved to UUID from game table

    def __init__(
        self,
        client: ScryfallClient | None = None,
        bulk_data_type: str = "default_cards",
    ) -> None:
        self._client = client or ScryfallClient()
        self._bulk_data_type = bulk_data_type
        self._game_id_resolved: str | None = None

    @property
    def game_code(self) -> str:
        return "mtg"

    async def fetch_bulk_data(self) -> list[CatalogCardData]:
        """Fetch all MTG cards from Scryfall bulk data.

        Uses the configured bulk data type (default: 'default_cards').
        Available types: default_cards, unique_artwork, oracle_cards, etc.

        Returns:
            List of normalized CatalogCardData objects
        """
        # Get bulk data info to find the download URI
        bulk_info = await self._client.get_bulk_data_types()

        # Find the requested bulk data type
        target_bulk_data = None
        for item in bulk_info.get("data", []):
            if item.get("type") == self._bulk_data_type:
                target_bulk_data = item
                break

        if not target_bulk_data:
            raise ScryfallAPIError(f"Could not find '{self._bulk_data_type}' bulk data type")

        # Download and parse
        raw_cards = await self._client.download_bulk_data(target_bulk_data["download_uri"])
        logger.info(f"Downloaded {len(raw_cards)} cards from Scryfall")

        # Normalize each card
        normalized = []
        for card in raw_cards:
            try:
                normalized.append(self.normalize_card(card))
            except Exception as e:
                logger.warning(f"Failed to normalize card {card.get('name')}: {e}")

        logger.info(f"Normalized {len(normalized)} cards for catalog")
        return normalized

    async def search_by_name(
        self, query: str, set_code: str | None = None
    ) -> list[dict[str, Any]]:
        """Search for cards by name using Scryfall search API.

        Args:
            query: Card name or partial name
            set_code: Optional set code filter

        Returns:
            List of search results with metadata for confidence scoring
        """
        # Scryfall search syntax for exact or fuzzy name match
        search_query = f'!"{query}"'  # Exact match preferred
        results = await self._client.search_cards(search_query, set_code)

        # If no exact results, try fuzzy search
        if not results:
            results = await self._client.search_cards(query, set_code)

        return results

    def normalize_card(self, raw_card: dict[str, Any]) -> CatalogCardData:
        """Convert Scryfall card to CatalogCardData.

        Scryfall card object reference:
        https://scryfall.com/docs/api/cards

        Key mappings:
        - name -> canonical_name
        - set -> set_code
        - collector_number -> collector_number
        - oracle_id -> external_ids.scryfall
        - face_oracle_id (for double-faced) -> external_ids.scryfall_face
        """
        # Handle double-faced cards - use the card face data
        card_faces = raw_card.get("card_faces", [])
        if card_faces and raw_card.get("layout") in [
            "transform",
            "modal_dfc",
            "reversible_card",
        ]:
            # For transform cards, use the front face for primary data
            face = card_faces[0]
            name = face.get("name", raw_card["name"])
            oracle_text = face.get("oracle_text")
            mana_cost = face.get("mana_cost")
            type_line = face.get("type_line")
        else:
            name = raw_card["name"]
            oracle_text = raw_card.get("oracle_text")
            mana_cost = raw_card.get("mana_cost")
            type_line = raw_card.get("type_line")

        # Build external IDs mapping
        external_ids: dict[str, str] = {}
        if raw_card.get("id"):
            external_ids["scryfall"] = raw_card["id"]

        # Add oracle_id for reference (also stored in attributes)
        if raw_card.get("oracle_id"):
            external_ids["scryfall_oracle"] = raw_card["oracle_id"]

        # For double-faced cards, add face-specific oracle IDs
        if card_faces and raw_card.get("layout") in [
            "transform",
            "modal_dfc",
            "reversible_card",
        ]:
            for i, face in enumerate(card_faces):
                if face.get("oracle_id"):
                    external_ids[f"scryfall_face_{i}"] = face["oracle_id"]

        # Image URIs - prefer the small/normal versions
        image_uri = None
        image_uri_small = None

        # Check card_faces first for double-faced cards
        if card_faces:
            face_images = card_faces[0].get("image_uris", {})
            image_uri = face_images.get("large") or face_images.get("normal")
            image_uri_small = face_images.get("small") or face_images.get("normal")
        else:
            all_images = raw_card.get("image_uris", {})
            image_uri = all_images.get("large") or all_images.get("normal")
            image_uri_small = all_images.get("small") or all_images.get("normal")

        # Parse release date
        released_at = None
        if raw_card.get("released_at"):
            try:
                # Scryfall dates are ISO 8601, convert to date object
                released_at = datetime.fromisoformat(raw_card["released_at"]).date()
            except Exception:
                pass

        # Build game-specific attributes JSON
        attributes: dict[str, Any] = {}

        # Oracle ID (for grouping same card across printings)
        if raw_card.get("oracle_id"):
            attributes["oracle_id"] = raw_card["oracle_id"]

        # Color identity (important for deck building)
        if raw_card.get("color_identity"):
            attributes["color_identity"] = raw_card["color_identity"]

        # Colors (mana cost colors)
        if raw_card.get("colors"):
            attributes["colors"] = raw_card["colors"]

        # Layout (normal, transform, meld, etc.)
        if raw_card.get("layout"):
            attributes["layout"] = raw_card["layout"]

        # Keywords (flying, trample, etc.)
        if raw_card.get("keywords"):
            attributes["keywords"] = raw_card["keywords"]

        # Power/Toughness for creatures
        if raw_card.get("power"):
            attributes["power"] = raw_card["power"]
        if raw_card.get("toughness"):
            attributes["toughness"] = raw_card["toughness"]

        # Loyalty for planeswalkers
        if raw_card.get("loyalty"):
            attributes["loyalty"] = raw_card["loyalty"]

        # Set name for display
        if raw_card.get("set_name"):
            attributes["set_name"] = raw_card["set_name"]

        # Artist
        if raw_card.get("artist"):
            attributes["artist"] = raw_card["artist"]

        # EDHREC rank (useful for recommendations)
        if raw_card.get("edhrec_rank"):
            attributes["edhrec_rank"] = raw_card["edhrec_rank"]

        # Prices (optional)
        if raw_card.get("prices"):
            attributes["prices"] = raw_card["prices"]

        # Legalities (format legality for search filtering)
        if raw_card.get("legalities"):
            attributes["legalities"] = raw_card["legalities"]

        return CatalogCardData(
            game_id=self.GAME_ID,  # Will be resolved to UUID
            canonical_name=name,
            set_code=raw_card["set"],
            collector_number=raw_card.get("collector_number") or "",
            rarity=raw_card.get("rarity"),
            type_line=type_line,
            oracle_text=oracle_text,
            mana_cost=mana_cost,
            cmc=raw_card.get("cmc"),
            image_uri=image_uri,
            image_uri_small=image_uri_small,
            released_at=released_at,
            is_reprint=raw_card.get("reprint", False),
            is_digital=raw_card.get("digital", False),
            attributes=attributes,
            external_ids=external_ids,
        )

    async def close(self) -> None:
        """Close the underlying client."""
        await self._client.close()

    async def __aenter__(self) -> "ScryfallAdapter":
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.close()
