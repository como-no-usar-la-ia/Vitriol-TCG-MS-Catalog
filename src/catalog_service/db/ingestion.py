"""Repository for ingestion_item table (read-only for Catalog Service)."""

import logging
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)


@dataclass
class IngestionItem:
    """Model for ingestion_item row."""

    id: UUID
    ingestion_id: UUID
    item_index: int
    raw_text: str
    quantity: int
    metadata: dict
    status: str
    catalog_item_id: UUID | None
    candidates: list[dict]
    resolution_reason: str | None
    created_at: datetime
    resolved_at: datetime | None


class IngestionRepository:
    """Repository for ingestion_item operations."""

    STATUS_PENDING = "pending"
    STATUS_RESOLVED = "resolved"
    STATUS_UNRESOLVED = "unresolved"
    STATUS_FAILED = "failed"

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_pending_items(self, ingestion_id: UUID) -> list[IngestionItem]:
        """Get pending items for an ingestion batch."""
        from catalog_service.db.models import IngestionItem as IngestionItemModel

        stmt = select(IngestionItemModel).where(
            IngestionItemModel.ingestion_id == ingestion_id,
            IngestionItemModel.status == self.STATUS_PENDING,
        ).order_by(IngestionItemModel.item_index)

        result = await self._session.execute(stmt)
        rows = result.scalars().all()

        # Map ORM objects to dataclass
        return [
            IngestionItem(
                id=row.id,
                ingestion_id=row.ingestion_id,
                item_index=row.item_index,
                raw_text=row.raw_text,
                quantity=row.quantity,
                metadata=row.metadata if isinstance(row.metadata, dict) else {},
                status=row.status,
                catalog_item_id=row.catalog_item_id,
                candidates=row.candidates if isinstance(row.candidates, list) else [],
                resolution_reason=row.resolution_reason,
                created_at=row.created_at,
                resolved_at=row.resolved_at,
            )
            for row in rows
        ]

    async def mark_resolved(
        self,
        item_id: UUID,
        catalog_item_id: UUID,
    ) -> None:
        """Mark item as resolved."""
        from catalog_service.db.models import IngestionItem as IngestionItemModel
        from catalog_service.db.models import utc_now

        await self._session.execute(
            update(IngestionItemModel)
            .where(IngestionItemModel.id == item_id)
            .values(
                status=self.STATUS_RESOLVED,
                catalog_item_id=catalog_item_id,
                resolved_at=utc_now(),
            )
        )
        logger.debug(f"Marked ingestion item {item_id} as resolved -> {catalog_item_id}")

    async def mark_unresolved(
        self,
        item_id: UUID,
        reason: str,
        candidates: list[dict],
    ) -> None:
        """Mark item as unresolved (ambiguous)."""
        from catalog_service.db.models import IngestionItem as IngestionItemModel
        from catalog_service.db.models import utc_now

        await self._session.execute(
            update(IngestionItemModel)
            .where(IngestionItemModel.id == item_id)
            .values(
                status=self.STATUS_UNRESOLVED,
                resolution_reason=reason,
                candidates=candidates,
                resolved_at=utc_now(),
            )
        )
        logger.debug(f"Marked ingestion item {item_id} as unresolved: {reason}")

    async def mark_failed(
        self,
        item_id: UUID,
        error_message: str,
    ) -> None:
        """Mark item as failed."""
        from catalog_service.db.models import IngestionItem as IngestionItemModel
        from catalog_service.db.models import utc_now

        await self._session.execute(
            update(IngestionItemModel)
            .where(IngestionItemModel.id == item_id)
            .values(
                status=self.STATUS_FAILED,
                resolution_reason="system_error",
                resolved_at=utc_now(),
            )
        )
        logger.warning(f"Marked ingestion item {item_id} as failed: {error_message}")

    async def get_game_code_for_ingestion(self, ingestion_id: UUID) -> str | None:
        """Get the game_code for an ingestion batch.

        Joins ingestion -> game to get the game.code.

        Args:
            ingestion_id: The ingestion batch ID

        Returns:
            The game code (e.g., "mtg", "pokemon", "yugioh") or None if not found
        """
        result = await self._session.execute(
            text("""
                SELECT g.code
                FROM ingestion i
                JOIN game g ON i.game_id = g.id
                WHERE i.id = :ingestion_id
            """),
            {"ingestion_id": str(ingestion_id)}
        )
        row = result.first()
        return row[0] if row else None

    async def mark_batch_completed(self, ingestion_id: UUID) -> None:
        """Mark ingestion batch as completed.

        Updates the ingestion batch status to 'completed' and sets completed_at.

        Args:
            ingestion_id: The ingestion batch ID
        """
        await self._session.execute(
            text("""
                UPDATE ingestion
                SET status = 'completed',
                    status_enum = 'completed',
                    completed_at = NOW()
                WHERE id = :ingestion_id
            """),
            {"ingestion_id": str(ingestion_id)}
        )
        logger.info(f"Marked ingestion batch {ingestion_id} as completed")

    async def mark_batch_failed(self, ingestion_id: UUID, error_code: str, error_message: str) -> None:
        """Mark ingestion batch as failed.

        Args:
            ingestion_id: The ingestion batch ID
            error_code: Error code
            error_message: Error message
        """
        await self._session.execute(
            text("""
                UPDATE ingestion
                SET status = 'failed',
                    status_enum = 'failed',
                    error_code = :error_code,
                    error_message = :error_message,
                    completed_at = NOW()
                WHERE id = :ingestion_id
            """),
            {
                "ingestion_id": str(ingestion_id),
                "error_code": error_code,
                "error_message": error_message,
            }
        )
        logger.warning(f"Marked ingestion batch {ingestion_id} as failed: {error_code}")

    async def count_total_items(self, ingestion_id: UUID) -> int:
        """Count total items in an ingestion batch.

        Args:
            ingestion_id: The ingestion batch ID

        Returns:
            Total number of items
        """
        result = await self._session.execute(
            text("""
                SELECT COUNT(*) as total
                FROM ingestion_item
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": str(ingestion_id)}
        )
        row = result.first()
        return row[0] if row else 0

    async def count_processed_items(self, ingestion_id: UUID) -> int:
        """Count processed (resolved/unresolved/failed) items in an ingestion batch.

        Args:
            ingestion_id: The ingestion batch ID

        Returns:
            Number of processed items
        """
        result = await self._session.execute(
            text("""
                SELECT COUNT(*) as processed
                FROM ingestion_item
                WHERE ingestion_id = :ingestion_id
                  AND status IN ('resolved', 'unresolved', 'failed')
            """),
            {"ingestion_id": str(ingestion_id)}
        )
        row = result.first()
        return row[0] if row else 0
