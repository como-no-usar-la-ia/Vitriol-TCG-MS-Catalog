"""Card resolution service for matching raw input to catalog items."""

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from mtcg_events.events.catalog import CandidateCard, ResolvedCardInfo
from mtcg_events.types import ResolutionReason

from catalog_service.db.models import CatalogItem, CatalogItemExternalId, Game
from catalog_service.db.repository import CatalogRepository
from catalog_service.adapters.scryfall import ScryfallAdapter

if TYPE_CHECKING:
    from catalog_service.config import Settings

logger = logging.getLogger(__name__)


@dataclass
class ResolutionResult:
    """Result of card resolution."""

    is_resolved: bool
    catalog_item_id: UUID | None = None
    card_info: ResolvedCardInfo | None = None
    reason: ResolutionReason | None = None
    candidates: list[CandidateCard] | None = None


class CardResolutionService:
    """Service for resolving cards against the catalog.

    Configuration is loaded from Settings with the following defaults:
    - confidence_threshold: 0.9 (90% for auto-resolution)
    - default_game_code: "mtg"
    - search_limit: 10
    - max_candidates: 5
    - max_fallback_candidates: 5
    """

    def __init__(
        self,
        session: AsyncSession,
        settings: "Settings | None" = None,
    ) -> None:
        self._session = session
        self._catalog_repo = CatalogRepository(session)

        # Load configuration from settings or use defaults
        if settings is not None:
            self._confidence_threshold = settings.resolution_confidence_threshold
            self._default_game_code = settings.resolution_default_game_code
            self._search_limit = settings.resolution_search_limit
            self._max_candidates = settings.resolution_max_candidates
            self._max_fallback_candidates = settings.resolution_max_fallback_candidates
        else:
            # Default values for backward compatibility
            self._confidence_threshold = 0.9
            self._default_game_code = "mtg"
            self._search_limit = 10
            self._max_candidates = 5
            self._max_fallback_candidates = 5

    @property
    def CONFIDENCE_THRESHOLD(self) -> float:
        """Confidence threshold for auto-resolution (deprecated: use _confidence_threshold)."""
        return self._confidence_threshold

    async def resolve(
        self,
        raw_text: str,
        game_code: str = "",
    ) -> ResolutionResult:
        """Resolve a card from raw text.

        Args:
            raw_text: Raw card name or identifier
            game_code: Game code (mtg, pokemon, etc.). Defaults to configured default.

        Returns:
            ResolutionResult with resolution status
        """
        # Use default game code if not provided
        if not game_code:
            game_code = self._default_game_code

        # Get game_id from game code
        game_id = await self._get_game_id(game_code)
        if not game_id:
            return ResolutionResult(
                is_resolved=False,
                reason=ResolutionReason.NOT_FOUND,
            )

        # Search by name in local catalog
        items = await self._catalog_repo.search_by_name(
            game_id=game_id,
            name=raw_text,
            limit=self._search_limit,
        )

        if not items:
            # Not found locally, check Scryfall
            return await self._resolve_via_scryfall(raw_text, game_id)

        # Single match - resolve immediately
        if len(items) == 1:
            return self._create_resolved_result(items[0], game_code)

        # Multiple matches - check for exact match
        exact_match = next(
            (i for i in items if i.canonical_name.lower() == raw_text.lower()),
            None
        )

        if exact_match:
            return self._create_resolved_result(exact_match, game_code)

        # Ambiguous - return candidates
        candidates = self._create_candidates(items, raw_text)
        if candidates and candidates[0].confidence >= self._confidence_threshold:
            # Top candidate is confident enough
            item = next((i for i in items if str(i.id) == candidates[0].catalog_card_id), None)
            if item:
                return self._create_resolved_result(item, game_code)

        return ResolutionResult(
            is_resolved=False,
            reason=ResolutionReason.AMBIGUOUS,
            candidates=candidates,
        )

    async def _get_game_id(self, game_code: str) -> UUID | None:
        """Get game UUID from code."""
        stmt = select(Game.id).where(Game.code == game_code)
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    def _create_resolved_result(self, item: CatalogItem, game_code: str) -> ResolutionResult:
        """Create a resolved result from a catalog item."""
        # Get set_name from attributes
        set_name = item.attributes.get("set_name", "")

        return ResolutionResult(
            is_resolved=True,
            catalog_item_id=item.id,
            card_info=ResolvedCardInfo(
                catalog_item_id=str(item.id),
                catalog_card_id=str(item.id),  # Same as catalog_item_id for backward compat
                name=item.canonical_name,
                set_code=item.set_code,
                set_name=set_name,
                collector_number=item.collector_number,
                tcg=game_code,
                rarity=item.rarity,
                image_uri=item.image_uri,
            ),
        )

    def _create_candidates(self, items: list[CatalogItem], query: str) -> list[CandidateCard]:
        """Create candidate list from items."""
        query_lower = query.lower()
        candidates = []

        for item in items[: self._max_candidates]:
            confidence = self._calculate_confidence(query_lower, item.canonical_name.lower())
            candidates.append(
                CandidateCard(
                    catalog_card_id=str(item.id),
                    name=item.canonical_name,
                    set_code=item.set_code,
                    confidence=confidence,
                )
            )

        # Sort by confidence descending
        candidates.sort(key=lambda c: c.confidence, reverse=True)
        return candidates

    def _calculate_confidence(self, query: str, name: str) -> float:
        """Calculate confidence score for a match."""
        if query == name:
            return 1.0
        if name.startswith(query):
            return 0.9
        if query in name:
            return 0.7
        # Simple word overlap check
        query_words = set(query.split())
        name_words = set(name.split())
        if query_words and query_words.issubset(name_words):
            return 0.6
        return 0.5

    async def _resolve_via_scryfall(self, raw_text: str, game_id: UUID) -> ResolutionResult:
        """Fallback to Scryfall when not found locally."""
        from catalog_service.adapters.scryfall import ScryfallAPIError

        try:
            async with ScryfallAdapter() as adapter:
                results = await adapter.search_by_name(raw_text)

            if not results:
                return ResolutionResult(
                    is_resolved=False,
                    reason=ResolutionReason.NOT_FOUND,
                )

            # Found on Scryfall but not in local catalog
            # This indicates catalog needs refresh
            candidates = [
                CandidateCard(
                    catalog_card_id=r.get("id", ""),
                    name=r.get("name", ""),
                    set_code=r.get("set", ""),
                    confidence=0.8,
                )
                for r in results[: self._max_fallback_candidates]
            ]

            return ResolutionResult(
                is_resolved=False,
                reason=ResolutionReason.NOT_IN_CATALOG,
                candidates=candidates,
            )

        except (ScryfallAPIError, OSError) as e:
            logger.error(f"Scryfall unavailable during resolution: {e}")
            return ResolutionResult(
                is_resolved=False,
                reason=ResolutionReason.NOT_FOUND,
            )
