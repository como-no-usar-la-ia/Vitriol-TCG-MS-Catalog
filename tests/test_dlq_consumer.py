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
        """Test que start() crea el DLQ consumer con el subject y stream correctos.

        Usa asyncio.Event en lugar de sleep arbitrario para sincronizar el inicio.
        """
        mock_subscription = MagicMock()
        mock_subscription.fetch = AsyncMock(side_effect=asyncio.TimeoutError)
        mock_subscription.unsubscribe = AsyncMock()

        # Event que se activa cuando pull_subscribe completa
        consumer_started = asyncio.Event()

        async def subscribe_and_signal(*args, **kwargs):
            consumer_started.set()
            return mock_subscription

        mock_js.pull_subscribe = AsyncMock(side_effect=subscribe_and_signal)

        consumer = DLQConsumer(
            js=mock_js,
            session_factory=mock_session_factory,
            consumer_name="test-dlq-consumer",
        )

        start_task = asyncio.create_task(consumer.start())

        # Esperar a que el consumer haya invocado pull_subscribe
        await asyncio.wait_for(consumer_started.wait(), timeout=1.0)

        await consumer.stop()
        try:
            await asyncio.wait_for(start_task, timeout=1.0)
        except asyncio.TimeoutError:
            start_task.cancel()
            try:
                await start_task
            except asyncio.CancelledError:
                pass

        # Verificar que se suscribió al subject y stream DLQ correctos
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
