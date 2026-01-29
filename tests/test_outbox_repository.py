"""Tests for OutboxRepository."""

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest

from catalog_service.db.outbox import OutboxRepository, OutboxEvent
from mtcg_events.envelope import EventEnvelope


@pytest.fixture
def mock_db_session():
    """Mock database session for unit tests."""
    session = MagicMock()
    session.execute = AsyncMock()
    return session


@pytest.fixture
def sample_event() -> EventEnvelope:
    """Sample event for testing."""
    return EventEnvelope(
        event_id=uuid.uuid4(),
        event_type="evt.test.event.v1",
        schema_version="1.0",
        occurred_at="2024-01-01T00:00:00Z",
        producer="test-service",
        tenant_id="tenant-123",
        user_id="user123",
        correlation_id="corr123",
        idempotency_key="idemp123",
        payload={"test": "data"},
    )


class TestOutboxRepository:
    """Tests for OutboxRepository."""

    @pytest.mark.asyncio
    async def test_insert(self, mock_db_session, sample_event):
        """Test inserting an event into outbox."""
        repo = OutboxRepository(mock_db_session)
        await repo.insert(sample_event)

        mock_db_session.execute.assert_called_once()
        call_args = mock_db_session.execute.call_args
        assert "INSERT INTO outbox_event_unified" in call_args[0][0].text

    @pytest.mark.asyncio
    async def test_get_unpublished(self, mock_db_session):
        """Test getting unpublished events."""
        # Mock response - must match SQL query order in outbox.py:
        # SELECT id, service_name, event_id, event_type, schema_version,
        #        occurred_at, producer, topic, partition_key,
        #        tenant_id, user_id, correlation_id, idempotency_key,
        #        payload, published, published_at, retry_count, last_error,
        #        created_at
        mock_rows = MagicMock()
        test_row = [
            str(uuid.uuid4()),  # id (0)
            "catalog",  # service_name (1)
            str(uuid.uuid4()),  # event_id (2)
            "evt.test.event.v1",  # event_type (3)
            1,  # schema_version (4)
            "2024-01-01T00:00:00Z",  # occurred_at (5)
            "test-service",  # producer (6)
            "evt.test.event.v1",  # topic (7)
            "tenant-123:user123",  # partition_key (8)
            "tenant-123",  # tenant_id (9)
            "user123",  # user_id (10)
            "corr123",  # correlation_id (11)
            "idemp123",  # idempotency_key (12)
            '{"test": "data"}',  # payload (13)
            False,  # published (14)
            None,  # published_at (15)
            0,  # retry_count (16)
            None,  # last_error (17)
            "2024-01-01T00:00:00Z",  # created_at (18)
        ]
        mock_rows.__iter__ = lambda self: iter([test_row])
        mock_result = MagicMock()
        mock_result.__iter__ = lambda self: iter(mock_rows)
        mock_db_session.execute.return_value = mock_result

        repo = OutboxRepository(mock_db_session)
        events = await repo.get_unpublished(limit=10)

        assert len(events) > 0
        assert isinstance(events[0], OutboxEvent)

    @pytest.mark.asyncio
    async def test_mark_published(self, mock_db_session):
        """Test marking an event as published."""
        outbox_id = uuid.uuid4()
        repo = OutboxRepository(mock_db_session)
        await repo.mark_published(outbox_id)

        mock_db_session.execute.assert_called_once()
        call_args = mock_db_session.execute.call_args
        assert "UPDATE outbox_event_unified" in call_args[0][0].text
        assert "published_at = NOW()" in call_args[0][0].text

    @pytest.mark.asyncio
    async def test_increment_retry(self, mock_db_session):
        """Test incrementing retry counter."""
        outbox_id = uuid.uuid4()
        repo = OutboxRepository(mock_db_session)
        await repo.increment_retry(outbox_id, "Test error")

        mock_db_session.execute.assert_called_once()
        call_args = mock_db_session.execute.call_args
        assert "UPDATE outbox_event_unified" in call_args[0][0].text
        assert "retry_count = retry_count + 1" in call_args[0][0].text
        assert "last_error" in call_args[0][0].text
