"""Tests for ProcessedEventRepository."""

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest

from catalog_service.db.outbox import ProcessedEventRepository


@pytest.fixture
def mock_db_session():
    """Mock database session for unit tests."""
    session = MagicMock()
    session.execute = AsyncMock()
    return session


class TestProcessedEventRepository:
    """Tests for ProcessedEventRepository."""

    @pytest.mark.asyncio
    async def test_is_processed_true(self, mock_db_session):
        """Test checking if event is processed (returns True)."""
        # Mock result that returns a row
        mock_row = MagicMock()
        mock_result = MagicMock()
        mock_result.first.return_value = mock_row
        mock_db_session.execute.return_value = mock_result

        repo = ProcessedEventRepository(mock_db_session)
        result = await repo.is_processed(uuid.uuid4(), "test-consumer")

        assert result is True
        mock_db_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_is_processed_false(self, mock_db_session):
        """Test checking if event is processed (returns False)."""
        # Mock result that returns None
        mock_result = MagicMock()
        mock_result.first.return_value = None
        mock_db_session.execute.return_value = mock_result

        repo = ProcessedEventRepository(mock_db_session)
        result = await repo.is_processed(uuid.uuid4(), "test-consumer")

        assert result is False

    @pytest.mark.asyncio
    async def test_mark_processed(self, mock_db_session):
        """Test marking an event as processed."""
        event_id = uuid.uuid4()
        repo = ProcessedEventRepository(mock_db_session)
        await repo.mark_processed(event_id, "test-consumer")

        mock_db_session.execute.assert_called_once()
        call_args = mock_db_session.execute.call_args
        assert "INSERT INTO processed_event" in call_args[0][0].text
        assert "ON CONFLICT" in call_args[0][0].text

    @pytest.mark.asyncio
    async def test_mark_processed_idempotent(self, mock_db_session):
        """Test that marking an already processed event is idempotent."""
        event_id = uuid.uuid4()
        consumer_name = "test-consumer"

        repo = ProcessedEventRepository(mock_db_session)

        # Mark twice - should not raise error
        await repo.mark_processed(event_id, consumer_name)
        await repo.mark_processed(event_id, consumer_name)

        assert mock_db_session.execute.call_count == 2
