"""Repository for catalog CRUD operations."""

import logging
from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from catalog_service.adapters.base import CatalogCardData
from catalog_service.db.models import CatalogItem, CatalogItemExternalId, utc_now

logger = logging.getLogger(__name__)


class CatalogRepository:
    """Repository for catalog item operations."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, item_id: UUID) -> CatalogItem | None:
        """Get a catalog item by ID."""
        stmt = select(CatalogItem).where(CatalogItem.id == item_id)
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_external_id(self, source: str, external_id: str) -> CatalogItem | None:
        """Get a catalog item by external ID (e.g., Scryfall ID)."""
        stmt = (
            select(CatalogItem)
            .join(CatalogItemExternalId)
            .where(
                CatalogItemExternalId.source == source,
                CatalogItemExternalId.external_id == external_id,
            )
            .options(selectinload(CatalogItem.external_ids))
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def find_by_set_collector(
        self, game_id: UUID, set_code: str, collector_number: str
    ) -> CatalogItem | None:
        """Find a catalog item by set code and collector number."""
        stmt = (
            select(CatalogItem)
            .where(
                CatalogItem.game_id == game_id,
                CatalogItem.set_code == set_code.lower(),
                CatalogItem.collector_number == collector_number,
            )
            .options(selectinload(CatalogItem.external_ids))
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def search_by_name(
        self, game_id: UUID, name: str, limit: int = 10, offset: int = 0
    ) -> list[CatalogItem]:
        """Search catalog items by name (using pg_trgm fuzzy matching).

        Args:
            game_id: UUID of the game
            name: Name to search for (fuzzy matching)
            limit: Maximum number of results (default: 10)
            offset: Number of results to skip (default: 0)
        """
        # Use pg_trgm similarity search
        stmt = (
            select(CatalogItem)
            .where(CatalogItem.game_id == game_id)
            .where(CatalogItem.canonical_name.op("%>")(name))  # pg_trgm similarity operator
            .order_by(CatalogItem.canonical_name.op("<->>")(name))  # pg_trgm distance
            .limit(limit)
            .offset(offset)
        )
        result = await self._session.execute(stmt)
        return list(result.scalars().all())

    async def search_by_filters(
        self,
        game_id: UUID,
        name: str | None = None,
        set_code: str | None = None,
        limit: int = 10,
        offset: int = 0,
    ) -> list[CatalogItem]:
        """Buscar items con filtros combinados (nombre fuzzy + set_code exacto).

        Args:
            game_id: UUID del juego
            name: Nombre a buscar (fuzzy matching con pg_trgm). Opcional.
            set_code: Filtrar por set code exacto. Opcional.
            limit: Máximo de resultados
            offset: Saltar N resultados
        """
        stmt = select(CatalogItem).where(CatalogItem.game_id == game_id)

        if set_code:
            stmt = stmt.where(CatalogItem.set_code == set_code.lower())

        if name:
            stmt = (
                stmt.where(CatalogItem.canonical_name.op("%>")(name))
                .order_by(CatalogItem.canonical_name.op("<->>")(name))
            )
        else:
            stmt = stmt.order_by(CatalogItem.canonical_name)

        stmt = stmt.limit(limit).offset(offset)
        result = await self._session.execute(stmt)
        return list(result.scalars().all())

    async def upsert_card(
        self,
        game_id: UUID,
        card_data: CatalogCardData,
    ) -> tuple[CatalogItem, bool]:
        """Insert or update a catalog item.

        Args:
            game_id: UUID of the game (MTG, Pokémon, etc.)
            card_data: Normalized card data from adapter

        Returns:
            Tuple of (CatalogItem, created: bool)

        Note:
            Each card version in a set should be a separate item. Reprints across
            sets are NOT merged - they represent different printings with different
            art, set codes, and potentially different collector numbers.
        """
        # First, try to find existing by unique external ID (scryfall ID is unique per printing)
        existing = None

        # scryfall ID is unique per printing (set-specific)
        # scryfall_oracle is shared across reprints, so DON'T use it for lookup
        if "scryfall" in card_data.external_ids:
            existing = await self.get_by_external_id(
                "scryfall", card_data.external_ids["scryfall"]
            )

        # Fallback to set+collector lookup (also set-specific)
        if not existing:
            existing = await self.find_by_set_collector(
                game_id, card_data.set_code, card_data.collector_number
            )

        if existing:
            # Update existing item
            await self._update_item(existing, card_data)
            return existing, False
        else:
            # Create new item
            new_item = await self._create_item(game_id, card_data)
            return new_item, True

    async def _create_item(
        self, game_id: UUID, card_data: CatalogCardData
    ) -> CatalogItem:
        """Create a new catalog item with external IDs."""
        item = CatalogItem(
            game_id=game_id,
            canonical_name=card_data.canonical_name,
            set_code=card_data.set_code.lower(),
            collector_number=card_data.collector_number,
            rarity=card_data.rarity,
            type_line=card_data.type_line,
            oracle_text=card_data.oracle_text,
            mana_cost=card_data.mana_cost,
            cmc=float(card_data.cmc) if card_data.cmc is not None else None,
            attributes=card_data.attributes,
            image_uri=card_data.image_uri,
            image_uri_small=card_data.image_uri_small,
            released_at=card_data.released_at,
            is_reprint=card_data.is_reprint,
            is_digital=card_data.is_digital,
        )

        self._session.add(item)

        # Flush to get the ID before creating external IDs
        await self._session.flush()

        # Create external IDs
        # Note: We skip scryfall_oracle and scryfall_face_* to avoid conflicts
        # These IDs are shared across reprints of the same card
        for source, external_id in card_data.external_ids.items():
            # Only add unique IDs (not shared across reprints)
            if source not in ("scryfall_oracle", "scryfall_face_0", "scryfall_face_1"):
                external_id_obj = CatalogItemExternalId(
                    catalog_item_id=item.id,
                    source=source,
                    external_id=external_id,
                )
                self._session.add(external_id_obj)

        logger.info(
            f"Created catalog item: {card_data.canonical_name} ({card_data.set_code}) #{card_data.collector_number}"
        )

        return item

    async def _update_item(
        self, item: CatalogItem, card_data: CatalogCardData
    ) -> None:
        """Update an existing catalog item."""
        item.canonical_name = card_data.canonical_name
        item.set_code = card_data.set_code.lower()
        item.collector_number = card_data.collector_number
        item.rarity = card_data.rarity
        item.type_line = card_data.type_line
        item.oracle_text = card_data.oracle_text
        item.mana_cost = card_data.mana_cost
        item.cmc = float(card_data.cmc) if card_data.cmc is not None else None
        item.attributes = card_data.attributes
        item.image_uri = card_data.image_uri
        item.image_uri_small = card_data.image_uri_small
        item.released_at = card_data.released_at
        item.is_reprint = card_data.is_reprint
        item.is_digital = card_data.is_digital
        item.updated_at = utc_now()

        # Update external IDs - add new ones, don't delete existing
        existing_sources = {
            eid.source: eid.external_id for eid in item.external_ids
        }

        for source, external_id in card_data.external_ids.items():
            if source not in existing_sources or existing_sources[source] != external_id:
                # Check if we need to update or insert
                found = False
                for eid in item.external_ids:
                    if eid.source == source:
                        eid.external_id = external_id
                        found = True
                        break

                if not found:
                    new_eid = CatalogItemExternalId(
                        catalog_item_id=item.id,
                        source=source,
                        external_id=external_id,
                    )
                    self._session.add(new_eid)

        logger.info(
            f"Updated catalog item: {card_data.canonical_name} ({card_data.set_code}) #{card_data.collector_number}"
        )

    async def bulk_upsert(
        self,
        game_id: UUID,
        cards: list[CatalogCardData],
        batch_size: int = 500,
    ) -> dict[str, int]:
        """Bulk insert/update catalog items.

        Args:
            game_id: UUID of the game
            cards: List of normalized card data
            batch_size: Commit batch size (default 500 for better progress visibility)

        Returns:
            Dict with 'created' and 'updated' counts
        """
        stats = {"created": 0, "updated": 0, "errors": 0}

        # Create a nested transaction for each card to isolate failures
        for i, card_data in enumerate(cards):
            # Use savepoint/rollback for isolation on error
            try:
                item, created = await self.upsert_card(game_id, card_data)
                if created:
                    stats["created"] += 1
                else:
                    stats["updated"] += 1

                # Commit periodically
                if (i + 1) % batch_size == 0:
                    await self._session.commit()
                    logger.info(f"Processed {i + 1}/{len(cards)} cards")

            except Exception as e:
                # Rollback only the current transaction (if in a sub-transaction)
                # or just skip this card
                logger.warning(f"Skipping card {card_data.canonical_name}: {e}")
                stats["errors"] += 1
                # Continue with next card

        # Final commit
        try:
            await self._session.commit()
        except Exception as e:
            logger.error(f"Error during final commit: {e}")
            await self._session.rollback()

        return stats

    async def delete_by_game(self, game_id: UUID) -> int:
        """Delete all catalog items for a game."""
        stmt = delete(CatalogItem).where(CatalogItem.game_id == game_id)
        result = await self._session.execute(stmt)
        return result.rowcount

    async def get_distinct_sets(self, game_id: UUID | None = None) -> list[dict]:
        """Get all distinct sets with card counts."""
        from sqlalchemy import func

        stmt = (
            select(
                CatalogItem.set_code,
                func.count().label("card_count"),
            )
            .group_by(CatalogItem.set_code)
        )

        if game_id:
            stmt = stmt.where(CatalogItem.game_id == game_id)

        stmt = stmt.order_by(CatalogItem.set_code)

        result = await self._session.execute(stmt)
        return [
            {
                "code": row.set_code,
                "card_count": row.card_count,
            }
            for row in result.all()
        ]

    async def get_distinct_rarities(self, game_id: UUID | None = None) -> list[str]:
        """Get all distinct rarity values."""
        stmt = select(CatalogItem.rarity).distinct().order_by(CatalogItem.rarity)

        if game_id:
            stmt = stmt.where(CatalogItem.game_id == game_id)

        result = await self._session.execute(stmt)
        return list(result.scalars().all())

    async def get_distinct_types(self, game_id: UUID | None = None) -> list[str]:
        """Get distinct card types from type_line.

        Extracts main card types from type_line (before "—" if present).
        """
        stmt = select(CatalogItem.type_line).distinct().where(CatalogItem.type_line.isnot(None))

        if game_id:
            stmt = stmt.where(CatalogItem.game_id == game_id)

        result = await self._session.execute(stmt)
        types_set = set()

        for type_line in result.scalars().all():
            if type_line:
                # Extract types (first word(s) before "—")
                if "—" in type_line:
                    main_types = type_line.split("—")[0].strip()
                else:
                    main_types = type_line.strip()

                # Split by " // " for double-faced cards and by space
                for part in main_types.split(" // "):
                    # Extract main type (Creature, Instant, etc.)
                    # Usually first word or first word before punctuation
                    words = part.strip().split()
                    if words:
                        # Take first word as main type
                        main_type = words[0].strip()
                        if main_type and main_type not in types_set:
                            types_set.add(main_type)

        return sorted(list(types_set))
