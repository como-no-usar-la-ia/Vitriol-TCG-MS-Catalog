"""Repositories for outbox and processed_event tables."""

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from mtcg_events.envelope import EventEnvelope
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)


@dataclass
class OutboxEvent:
    """Model for outbox_event row."""

    id: UUID
    topic: str
    partition_key: str | None
    event_id: UUID
    event_type: str
    payload: dict
    published_at: datetime | None
    retry_count: int
    last_error: str | None
    occurred_at: datetime
    created_at: datetime


class OutboxRepository:
    """Repository for outbox_event table."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert(self, event: EventEnvelope) -> None:
        """Insert event into outbox."""
        import uuid
        outbox_id = uuid.uuid4()

        await self._session.execute(
            text("""
                INSERT INTO outbox_event (
                    id, topic, partition_key, event_id, event_type,
                    payload, occurred_at
                ) VALUES (
                    :id, :topic, :partition_key, :event_id,
                    :event_type, :payload, :occurred_at
                )
            """),
            {
                "id": str(outbox_id),
                "topic": event.event_type,
                "partition_key": f"{event.tenant_id}:{event.user_id}",
                "event_id": str(event.event_id),
                "event_type": event.event_type,
                "payload": event.model_dump_json(),
                "occurred_at": event.occurred_at,
            }
        )
        logger.debug(f"Inserted outbox event {event.event_id} ({event.event_type})")

    async def get_unpublished(self, limit: int = 100) -> list[OutboxEvent]:
        """Get unpublished events."""
        result = await self._session.execute(
            text("""
                SELECT id, topic, partition_key, event_id, event_type,
                       payload, retry_count, occurred_at, created_at
                FROM outbox_event
                WHERE published_at IS NULL
                  AND retry_count < 5
                ORDER BY occurred_at
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            """),
            {"limit": limit}
        )

        events = []
        for row in result:
            # Row indices: 0:id, 1:topic, 2:partition_key, 3:event_id, 4:event_type,
            #               5:payload, 6:retry_count, 7:occurred_at, 8:created_at
            payload = json.loads(row[5]) if isinstance(row[5], str) else row[5]
            events.append(OutboxEvent(
                id=UUID(row[0]),
                topic=row[1],
                partition_key=row[2],
                event_id=UUID(row[3]),
                event_type=row[4],
                payload=payload,
                published_at=None,
                retry_count=row[6],
                last_error=None,
                occurred_at=row[7],
                created_at=row[8],
            ))
        return events

    async def mark_published(self, outbox_id: UUID) -> None:
        """Mark event as published."""
        await self._session.execute(
            text("""
                UPDATE outbox_event
                SET published_at = NOW()
                WHERE id = :id
            """),
            {"id": str(outbox_id)}
        )
        logger.debug(f"Marked outbox event {outbox_id} as published")

    async def increment_retry(self, outbox_id: UUID, error: str) -> None:
        """Increment retry counter."""
        await self._session.execute(
            text("""
                UPDATE outbox_event
                SET retry_count = retry_count + 1,
                    last_error = :error
                WHERE id = :id
            """),
            {"id": str(outbox_id), "error": error}
        )
        logger.warning(f"Incremented retry for outbox event {outbox_id}: {error}")

    async def move_to_poison(self, limit: int = 100) -> int:
        """Move events with retry_count >= 5 to poison table.

        Args:
            limit: Max events to move

        Returns:
            Number of events moved
        """
        result = await self._session.execute(
            text("""
                WITH moved AS (
                    DELETE FROM outbox_event
                    WHERE id IN (
                        SELECT id FROM outbox_event
                        WHERE published_at IS NULL
                          AND retry_count >= 5
                        ORDER BY created_at
                        LIMIT :limit
                        FOR UPDATE SKIP LOCKED
                    )
                    RETURNING id, topic, event_id, event_type,
                              payload, retry_count, last_error
                )
                INSERT INTO outbox_poison (
                    original_id, topic, event_id, event_type,
                    payload, retry_count, last_error
                )
                SELECT id, topic, event_id, event_type,
                       payload, retry_count, last_error
                FROM moved
                RETURNING original_id
            """),
            {"limit": limit}
        )
        moved_ids = [row[0] for row in result]
        count = len(moved_ids)
        if count > 0:
            logger.warning(f"Moved {count} events to outbox_poison table")
        return count


class ProcessedEventRepository:
    """Repository for processed_event table (idempotence)."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def is_processed(self, event_id: UUID, consumer_name: str) -> bool:
        """Check if event was already processed."""
        result = await self._session.execute(
            text("""
                SELECT 1 FROM processed_event
                WHERE event_id = :event_id AND consumer_name = :consumer_name
            """),
            {"event_id": str(event_id), "consumer_name": consumer_name}
        )
        row = result.first()
        return row is not None

    async def mark_processed(self, event_id: UUID, consumer_name: str) -> None:
        """Mark event as processed."""
        await self._session.execute(
            text("""
                INSERT INTO processed_event (event_id, consumer_name)
                VALUES (:event_id, :consumer_name)
                ON CONFLICT (event_id, consumer_name) DO NOTHING
            """),
            {"event_id": str(event_id), "consumer_name": consumer_name}
        )
        logger.debug(f"Marked event {event_id} as processed by {consumer_name}")
