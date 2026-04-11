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
        for row in result.mappings():
            payload_raw = row["payload"]
            payload = json.loads(payload_raw) if isinstance(payload_raw, str) else payload_raw
            events.append(OutboxEvent(
                id=UUID(str(row["id"])),
                service_name=row["service_name"],
                topic=row["topic"],
                partition_key=row["partition_key"],
                event_id=row["event_id"],
                event_type=row["event_type"],
                schema_version=row["schema_version"],
                occurred_at=row["occurred_at"],
                producer=row["producer"],
                tenant_id=row["tenant_id"],
                user_id=row["user_id"],
                correlation_id=row["correlation_id"],
                idempotency_key=row["idempotency_key"],
                payload=payload,
                published=row["published"],
                published_at=row["published_at"],
                retry_count=row["retry_count"],
                last_error=row["last_error"],
                created_at=row["created_at"],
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
