"""Tests for NATS DLQ consumer."""

import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from catalog_service.nats.dlq_consumer import DLQConsumer


@pytest.fixture
def mock_js():
    """Mock JetStream context."""
    js = MagicMock()
    js.pull_subscribe = AsyncMock()
    return js


@pytest.fixture
def mock_session_factory():
    """Mock session factory that returns an async context manager."""

    class MockSessionContext:
        """Mock async context manager for database sessions."""

        def __init__(self):
            self.commit = AsyncMock()
            self.rollback = AsyncMock()
            self.flush = AsyncMock()
            self.add = MagicMock()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    # Return a factory function that creates new MockSessionContext instances
    def factory():
        return MockSessionContext()

    return factory


@pytest.fixture
def sample_dlq_message():
    """Sample DLQ message data."""
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "evt.ingest.accepted.v1",
        "schema_version": "1.0",
        "occurred_at": "2024-01-01T00:00:00Z",
        "producer": "ingest-service",
        "tenant_id": "tenant-123",
        "user_id": "user123",
        "correlation_id": "corr123",
        "idempotency_key": "idemp123",
        "payload": {
            "batch_id": str(uuid.uuid4()),
            "source": "scan",
            "item_count": 1,
            "accepted_at": "2024-01-01T00:00:00Z",
        },
    }


class TestDLQConsumer:
    """Tests for DLQConsumer."""

    def test_init(self, mock_js, mock_session_factory):
        """Test DLQ consumer initialization."""
        consumer = DLQConsumer(
            js=mock_js,
            session_factory=mock_session_factory,
            consumer_name="test-dlq-consumer",
        )

        assert consumer._js is mock_js
        assert consumer._session_factory is mock_session_factory
        assert consumer._consumer_name == "test-dlq-consumer"

    @pytest.mark.asyncio
    async def test_start_creates_consumer(self, mock_js, mock_session_factory):
        """Test that start() creates the NATS DLQ consumer."""
        # Mock subscription
        mock_subscription = MagicMock()
        mock_subscription.fetch = AsyncMock(side_effect=asyncio.TimeoutError())
        mock_js.pull_subscribe = AsyncMock(return_value=mock_subscription)

        consumer = DLQConsumer(
            js=mock_js,
            session_factory=mock_session_factory,
            consumer_name="test-dlq-consumer",
        )

        # Start will enter loop, but will timeout immediately
        start_task = asyncio.create_task(consumer.start())

        # Give it a moment to start
        await asyncio.sleep(0.01)

        # Stop the consumer
        await consumer.stop()

        # Wait for start task to complete
        try:
            await asyncio.wait_for(start_task, timeout=0.1)
        except asyncio.TimeoutError:
            start_task.cancel()

        # Verify subscription was created with DLQ subject/stream
        mock_js.pull_subscribe.assert_called_once()
        call_kwargs = mock_js.pull_subscribe.call_args.kwargs
        assert "dlq." in call_kwargs["subject"]
        assert call_kwargs["stream"] == "S_DLQ"

    @pytest.mark.asyncio
    async def test_process_message_success(
        self, mock_js, mock_session_factory, sample_dlq_message
    ):
        """Test successful DLQ message processing."""
        import json

        consumer = DLQConsumer(
            js=mock_js,
            session_factory=mock_session_factory,
        )

        # Create mock message
        mock_msg = MagicMock()
        mock_msg.data = json.dumps(sample_dlq_message).encode()
        mock_msg.ack = AsyncMock()

        # Process message
        with patch(
            "catalog_service.db.outbox.ProcessedEventRepository"
        ) as mock_repo_cls:
            mock_repo = MagicMock()
            mock_repo.is_processed = AsyncMock(return_value=False)
            mock_repo.mark_processed = AsyncMock()
            mock_repo_cls.return_value = mock_repo

            await consumer._process_message(mock_msg)

        # Message should be acknowledged
        mock_msg.ack.assert_called_once()

    @pytest.mark.asyncio
    async def test_process_message_already_recorded(
        self, mock_js, mock_session_factory, sample_dlq_message
    ):
        """Test DLQ message that was already recorded."""
        import json

        consumer = DLQConsumer(
            js=mock_js,
            session_factory=mock_session_factory,
        )

        # Create mock message
        mock_msg = MagicMock()
        mock_msg.data = json.dumps(sample_dlq_message).encode()
        mock_msg.ack = AsyncMock()

        # Mock repository - event already recorded
        with patch(
            "catalog_service.db.outbox.ProcessedEventRepository"
        ) as mock_repo_cls:
            mock_repo = MagicMock()
            mock_repo.is_processed = AsyncMock(return_value=True)
            mock_repo_cls.return_value = mock_repo

            await consumer._process_message(mock_msg)

        # Message should still be acknowledged
        mock_msg.ack.assert_called_once()

    @pytest.mark.asyncio
    async def test_process_message_unparseable(self, mock_js, mock_session_factory):
        """Test DLQ message with unparseable data."""
        consumer = DLQConsumer(
            js=mock_js,
            session_factory=mock_session_factory,
        )

        # Create mock message with invalid data
        mock_msg = MagicMock()
        mock_msg.data = b'{"invalid": "data"}'
        mock_msg.ack = AsyncMock()

        # Process message - should log and acknowledge
        await consumer._process_message(mock_msg)

        # Message should be acknowledged
        mock_msg.ack.assert_called_once()

    @pytest.mark.asyncio
    async def test_stop(self, mock_js, mock_session_factory):
        """Test stopping the DLQ consumer."""
        mock_subscription = MagicMock()
        mock_subscription.unsubscribe = AsyncMock()

        consumer = DLQConsumer(
            js=mock_js,
            session_factory=mock_session_factory,
        )
        consumer._subscription = mock_subscription

        await consumer.stop()

        mock_subscription.unsubscribe.assert_called_once()
        assert consumer._running is False
