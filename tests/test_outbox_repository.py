"""Tests for OutboxRepository."""

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest

from catalog_service.db.outbox import OutboxRepository, OutboxEvent
from mtcg_events.envelope import EventEnvelope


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
        # Mock response - uses named column mapping (no positional indices).
        test_mapping = {
            "id": str(uuid.uuid4()),
            "service_name": "catalog",
            "event_id": str(uuid.uuid4()),
            "event_type": "evt.test.event.v1",
            "schema_version": 1,
            "occurred_at": "2024-01-01T00:00:00Z",
            "producer": "test-service",
            "topic": "evt.test.event.v1",
            "partition_key": "tenant-123:user123",
            "tenant_id": "tenant-123",
            "user_id": "user123",
            "correlation_id": "corr123",
            "idempotency_key": "idemp123",
            "payload": '{"test": "data"}',
            "published": False,
            "published_at": None,
            "retry_count": 0,
            "last_error": None,
            "created_at": "2024-01-01T00:00:00Z",
        }
        mock_mapping_result = MagicMock()
        mock_mapping_result.__iter__ = lambda self: iter([test_mapping])
        mock_result = MagicMock()
        mock_result.mappings = MagicMock(return_value=mock_mapping_result)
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
