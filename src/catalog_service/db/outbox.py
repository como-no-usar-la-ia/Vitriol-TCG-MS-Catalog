"""Repositories for outbox and processed_event tables (uses mtcg-nats-common)."""

import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from mtcg_events.envelope import EventEnvelope
from mtcg_nats_common import (
    BaseOutboxRepository,
    OutboxEventRow as BaseOutboxEventRow,
    ProcessedEventRepository as BaseProcessedEventRepository,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)

SERVICE_NAME = "catalog"


@dataclass
class OutboxEvent(BaseOutboxEventRow):
    """Model for outbox_event_unified row (Catalog-specific)."""

    pass


class OutboxRepository(BaseOutboxRepository):
    """Repository for outbox_event_unified table (Catalog Service)."""

    @property
    def service_name(self) -> str:
        """Get service name for filtering."""
        return SERVICE_NAME

    async def get_unpublished(self, limit: int = 100) -> list[OutboxEvent]:
        """Get unpublished events.

        Args:
            limit: Maximum events to return

        Returns:
            List of unpublished events
        """
        result = await self._session.execute(
            text("""
                SELECT id, service_name, event_id, event_type, schema_version,
                       occurred_at, producer, topic, partition_key,
                       tenant_id, user_id, correlation_id, idempotency_key,
                       payload, published, published_at, retry_count, last_error,
                       created_at
                FROM outbox_event_unified
                WHERE service_name = :service_name
                  AND published = FALSE
                  AND retry_count < 5
                ORDER BY occurred_at
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            """),
            {"service_name": self.service_name, "limit": limit},
        )

        events = []
        for row in result:
            # Row indices based on the SELECT above:
            # 0:id, 1:service_name, 2:event_id, 3:event_type, 4:schema_version,
            # 5:occurred_at, 6:producer, 7:topic, 8:partition_key,
            # 9:tenant_id, 10:user_id, 11:correlation_id, 12:idempotency_key,
            # 13:payload, 14:published, 15:published_at, 16:retry_count,
            # 17:last_error, 18:created_at
            payload = json.loads(row[13]) if isinstance(row[13], str) else row[13]
            events.append(OutboxEvent(
                id=UUID(str(row[0])),  # Convert asyncpg UUID to string first
                service_name=row[1],
                topic=row[7],
                partition_key=row[8],
                event_id=row[2],
                event_type=row[3],
                schema_version=row[4],
                occurred_at=row[5],
                producer=row[6],
                tenant_id=row[9],
                user_id=row[10],
                correlation_id=row[11] if len(row) > 11 else None,
                idempotency_key=row[12] if len(row) > 12 else None,
                payload=payload,
                published=row[14],
                published_at=row[15],
                retry_count=row[16],
                last_error=row[17] if len(row) > 17 else None,
                created_at=row[18],
            ))
        return events


class ProcessedEventRepository(BaseProcessedEventRepository):
    """Repository for processed_event_unified table (Catalog Service).

    This wrapper pre-configures the service name for backward compatibility.
    """

    def __init__(self, session: AsyncSession) -> None:
        """Initialize repository with Catalog service name.

        Args:
            session: SQLAlchemy async session
        """
        super().__init__(session, SERVICE_NAME)
