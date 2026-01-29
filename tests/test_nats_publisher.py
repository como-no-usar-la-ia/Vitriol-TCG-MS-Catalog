"""Tests for NATS OutboxRelay."""

import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from catalog_service.db.outbox import OutboxEvent, OutboxRepository
from catalog_service.nats.publisher import OutboxRelay


@pytest.fixture
def mock_js():
    """Mock JetStream context."""
    js = MagicMock()
    js.publish = AsyncMock()
    return js


@pytest.fixture
def mock_session_factory():
    """Mock session factory that returns a proper async context manager."""

    # Shared async mocks to track calls across all session instances
    shared_commit = AsyncMock()
    shared_rollback = AsyncMock()
    shared_flush = AsyncMock()
    shared_add = MagicMock()

    class MockSessionContext:
        """Mock async context manager for database sessions."""

        def __init__(self):
            # Use shared mocks so all instances share the same call tracking
            self.commit = shared_commit
            self.rollback = shared_rollback
            self.flush = shared_flush
            self.add = shared_add

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    # Return a factory function that creates new MockSessionContext instances
    def factory():
        return MockSessionContext()

    return factory


@pytest.fixture
def sample_outbox_event() -> OutboxEvent:
    """Sample OutboxEvent for testing."""
    event_id = uuid.uuid4()
    return OutboxEvent(
        id=uuid.uuid4(),
        service_name="catalog",
        topic="evt.catalog.resolved.v1",
        partition_key="tenant:user",
        event_id=str(event_id),
        event_type="evt.catalog.resolved.v1",
        schema_version=1,
        occurred_at="2024-01-01T00:00:00Z",
        producer="catalog-service",
        tenant_id="tenant-123",
        user_id="user123",
        correlation_id="corr123",
        idempotency_key="idemp123",
        payload={"test": "data"},
        published=False,
        published_at=None,
        retry_count=0,
        last_error=None,
        created_at="2024-01-01T00:00:00Z",
    )


class TestOutboxRelay:
    """Tests for OutboxRelay."""

    def test_init(self, mock_js, mock_session_factory):
        """Test relay initialization."""
        relay = OutboxRelay(
            js=mock_js,
            session_factory=mock_session_factory,
            batch_size=50,
        )
        assert relay._js is mock_js
        assert relay._batch_size == 50

    @pytest.mark.asyncio
    async def test_publish_pending_no_events(self, mock_js, mock_session_factory):
        """Test publishing when there are no pending events."""
        relay = OutboxRelay(
            js=mock_js,
            session_factory=mock_session_factory,
        )

        # Mock empty outbox
        with patch.object(OutboxRepository, "get_unpublished", return_value=[]):
            count = await relay._publish_pending()

        assert count == 0
        # Should not attempt to publish anything
        mock_js.publish.assert_not_called()

    @pytest.mark.asyncio
    async def test_publish_pending_success(
        self, mock_js, mock_session_factory, sample_outbox_event
    ):
        """Test successfully publishing events."""
        relay = OutboxRelay(
            js=mock_js,
            session_factory=mock_session_factory,
        )

        # Track calls
        mark_published_calls = []

        async def mock_mark_published(self, event_id):
            mark_published_calls.append(event_id)

        # Mock repository methods
        with patch.object(
            OutboxRepository, "get_unpublished", return_value=[sample_outbox_event]
        ), patch.object(
            OutboxRepository, "mark_published", new=mock_mark_published
        ):
            count = await relay._publish_pending()

        assert count == 1
        mock_js.publish.assert_called_once()

        # Verify mark_published was called
        assert len(mark_published_calls) == 1
        assert mark_published_calls[0] == sample_outbox_event.id

    @pytest.mark.asyncio
    async def test_publish_pending_with_error(
        self, mock_js, mock_session_factory, sample_outbox_event
    ):
        """Test handling publish error."""
        relay = OutboxRelay(
            js=mock_js,
            session_factory=mock_session_factory,
        )

        # Mock publish to raise error
        mock_js.publish = AsyncMock(side_effect=Exception("NATS error"))

        # Track calls
        increment_retry_calls = []

        async def mock_increment_retry(self, event_id, error):
            increment_retry_calls.append((event_id, error))

        # Mock repository methods
        with patch.object(
            OutboxRepository, "get_unpublished", return_value=[sample_outbox_event]
        ), patch.object(
            OutboxRepository, "increment_retry", new=mock_increment_retry
        ):
            count = await relay._publish_pending()

        # Should have 0 published (error occurred)
        assert count == 0

        # Verify increment_retry was called with error
        assert len(increment_retry_calls) == 1
        assert increment_retry_calls[0][0] == sample_outbox_event.id
        assert "NATS error" in increment_retry_calls[0][1]

    @pytest.mark.asyncio
    async def test_publish_pending_multiple_events(
        self, mock_js, mock_session_factory
    ):
        """Test publishing multiple events in sequence."""
        relay = OutboxRelay(
            js=mock_js,
            session_factory=mock_session_factory,
        )

        # Create multiple events
        events = [
            OutboxEvent(
                id=uuid.uuid4(),
                service_name="catalog",
                topic="evt.catalog.resolved.v1",
                partition_key="tenant:user",
                event_id=str(uuid.uuid4()),
                event_type="evt.catalog.resolved.v1",
                schema_version=1,
                occurred_at="2024-01-01T00:00:00Z",
                producer="catalog-service",
                tenant_id="tenant-123",
                user_id="user123",
                correlation_id=f"corr-{i}",
                idempotency_key=f"idemp-{i}",
                payload={"test": f"data-{i}"},
                published=False,
                published_at=None,
                retry_count=0,
                last_error=None,
                created_at="2024-01-01T00:00:00Z",
            )
            for i in range(3)
        ]

        # Track calls
        mark_published_calls = []

        async def mock_mark_published(self, event_id):
            mark_published_calls.append(event_id)

        with patch.object(
            OutboxRepository, "get_unpublished", return_value=events
        ), patch.object(
            OutboxRepository, "mark_published", new=mock_mark_published
        ):
            count = await relay._publish_pending()

        # All 3 events should be published
        assert count == 3

        # Verify publish was called 3 times
        assert mock_js.publish.call_count == 3

        # Verify mark_published was called for all events
        assert len(mark_published_calls) == 3

    @pytest.mark.asyncio
    async def test_publish_pending_second_event_fails(
        self, mock_js, mock_session_factory
    ):
        """Test that first event commits even if second fails."""
        relay = OutboxRelay(
            js=mock_js,
            session_factory=mock_session_factory,
        )

        event1 = OutboxEvent(
            id=uuid.uuid4(),
            service_name="catalog",
            topic="evt.catalog.resolved.v1",
            partition_key="tenant:user",
            event_id=str(uuid.uuid4()),
            event_type="evt.catalog.resolved.v1",
            schema_version=1,
            occurred_at="2024-01-01T00:00:00Z",
            producer="catalog-service",
            tenant_id="tenant-123",
            user_id="user123",
            correlation_id="corr-1",
            idempotency_key="idemp-1",
            payload={"test": "data-1"},
            published=False,
            published_at=None,
            retry_count=0,
            last_error=None,
            created_at="2024-01-01T00:00:00Z",
        )

        event2 = OutboxEvent(
            id=uuid.uuid4(),
            service_name="catalog",
            topic="evt.catalog.resolved.v1",
            partition_key="tenant:user",
            event_id=str(uuid.uuid4()),
            event_type="evt.catalog.resolved.v1",
            schema_version=1,
            occurred_at="2024-01-01T00:00:00Z",
            producer="catalog-service",
            tenant_id="tenant-123",
            user_id="user123",
            correlation_id="corr-2",
            idempotency_key="idemp-2",
            payload={"test": "data-2"},
            published=False,
            published_at=None,
            retry_count=0,
            last_error=None,
            created_at="2024-01-01T00:00:00Z",
        )

        # Make second publish fail
        call_count = 0

        async def publish_with_failure(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 2:
                raise Exception("Second event fails")

        mock_js.publish = AsyncMock(side_effect=publish_with_failure)

        mark_published_calls = []
        increment_retry_calls = []

        async def mock_mark_published(self, event_id):
            mark_published_calls.append(event_id)

        async def mock_increment_retry(self, event_id, error):
            increment_retry_calls.append((event_id, error))

        with patch.object(
            OutboxRepository, "get_unpublished", return_value=[event1, event2]
        ), patch.object(
            OutboxRepository, "mark_published", new=mock_mark_published
        ), patch.object(
            OutboxRepository, "increment_retry", new=mock_increment_retry
        ):
            count = await relay._publish_pending()

        # Only first event should count as published
        assert count == 1

        # First event should be marked published
        assert event1.id in mark_published_calls

        # Second event should have retry incremented
        assert len(increment_retry_calls) == 1
        assert increment_retry_calls[0][0] == event2.id

    @pytest.mark.asyncio
    async def test_start_and_stop(self, mock_js, mock_session_factory):
        """Test the relay start/stop loop."""
        relay = OutboxRelay(
            js=mock_js,
            session_factory=mock_session_factory,
            poll_interval=0.01,  # Very __REDACTADO_INTERNAL_API_SECRET__ for testing
        )

        # Mock no pending events
        with patch.object(OutboxRepository, "get_unpublished", return_value=[]):
            # Start in background
            start_task = asyncio.create_task(relay.start())

            # Let it run a few loops
            await asyncio.sleep(0.05)

            # Stop it
            await relay.stop()

            # Wait for completion
            try:
                await asyncio.wait_for(start_task, timeout=0.5)
            except asyncio.TimeoutError:
                start_task.cancel()
                try:
                    await start_task
                except asyncio.CancelledError:
                    pass

        # Verify it stopped cleanly
        assert relay._running is False
