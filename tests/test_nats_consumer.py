"""Tests for NATS consumer."""

import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from catalog_service.nats.consumer import IngestAcceptedConsumer


@pytest.fixture
def mock_js():
    """Mock JetStream context."""
    js = MagicMock()
    js.pull_subscribe = AsyncMock()
    return js


@pytest.fixture
def mock_handler():
    """Mock handler."""
    handler = MagicMock()
    handler.handle = AsyncMock()
    return handler


class TestIngestAcceptedConsumer:
    """Tests for IngestAcceptedConsumer."""

    def test_init(self, mock_js, mock_handler):
        """Test consumer initialization."""
        consumer = IngestAcceptedConsumer(
            js=mock_js,
            handler=mock_handler,
            consumer_name="test-consumer",
        )

        assert consumer._js is mock_js
        assert consumer._handler is mock_handler
        assert consumer._consumer_name == "test-consumer"

    @pytest.mark.asyncio
    async def test_start_creates_consumer(self, mock_js, mock_handler):
        """Test that start() crea el consumer NATS y comienza a hacer fetch.

        Usa asyncio.Event en lugar de sleep arbitrario para sincronizar el inicio.
        """
        mock_subscription = MagicMock()
        mock_subscription.fetch = AsyncMock(side_effect=asyncio.TimeoutError)
        mock_subscription.unsubscribe = AsyncMock()

        # Event que se activa cuando pull_subscribe completa (consumer arrancó)
        consumer_started = asyncio.Event()

        async def subscribe_and_signal(*args, **kwargs):
            consumer_started.set()
            return mock_subscription

        mock_js.pull_subscribe = AsyncMock(side_effect=subscribe_and_signal)

        consumer = IngestAcceptedConsumer(
            js=mock_js,
            handler=mock_handler,
            consumer_name="test-consumer",
        )

        start_task = asyncio.create_task(consumer.start())

        # Esperar a que el consumer haya invocado pull_subscribe
        await asyncio.wait_for(consumer_started.wait(), timeout=1.0)

        await consumer.stop()
        await asyncio.wait_for(start_task, timeout=2.0)

        mock_js.pull_subscribe.assert_called_once()
        assert mock_subscription.fetch.call_count > 0

    @pytest.mark.asyncio
    async def test_process_message_success(self, mock_js, mock_handler):
        """Test successful message processing."""
        consumer = IngestAcceptedConsumer(
            js=mock_js,
            handler=mock_handler,
        )

        # Create mock message
        mock_msg = MagicMock()
        mock_msg.data = b'{"test": "data"}'
        mock_msg.ack = AsyncMock()

        # Process message
        await consumer._process_message(mock_msg)

        # Handler should have been called
        mock_handler.handle.assert_called_once_with(mock_msg.data)
        # Message should be acknowledged
        mock_msg.ack.assert_called_once()

    @pytest.mark.asyncio
    async def test_process_message_error(self, mock_js, mock_handler):
        """Test message processing with error."""
        consumer = IngestAcceptedConsumer(
            js=mock_js,
            handler=mock_handler,
        )

        # Create mock message
        mock_msg = MagicMock()
        mock_msg.data = b'{"test": "data"}'
        mock_msg.ack = AsyncMock()
        mock_msg.nak = AsyncMock()

        # Mock handler to raise error
        mock_handler.handle = AsyncMock(side_effect=Exception("Test error"))

        # Process message - should not raise
        await consumer._process_message(mock_msg)

        # Message should be nak'd (negative acknowledged) due to error
        mock_msg.nak.assert_called_once_with(delay=5)

    @pytest.mark.asyncio
    async def test_stop(self, mock_js, mock_handler):
        """Test stopping the consumer."""
        mock_subscription = MagicMock()
        mock_subscription.unsubscribe = AsyncMock()

        consumer = IngestAcceptedConsumer(
            js=mock_js,
            handler=mock_handler,
        )
        consumer._subscription = mock_subscription

        await consumer.stop()

        mock_subscription.unsubscribe.assert_called_once()
        assert consumer._running is False

    @pytest.mark.asyncio
    async def test_start_processes_messages(self, mock_js, mock_handler):
        """Test that start() processes actual messages."""
        # Mock subscription to return a message then stop
        mock_subscription = MagicMock()
        mock_msg = MagicMock()
        mock_msg.data = b'{"test": "message"}'
        mock_msg.ack = AsyncMock()

        # Use an event to synchronize when handler is called (replaces arbitrary sleep)
        handler_called = asyncio.Event()

        # Wrap handler to set event when called
        original_handle = mock_handler.handle
        async def handle_with_event(*args, **kwargs):
            handler_called.set()
            return await original_handle(*args, **kwargs)

        mock_handler.handle = AsyncMock(side_effect=handle_with_event)

        # Use a counter to limit fetch calls (prevents infinite loops)
        fetch_counter = {"count": 0}
        message_delivered = False

        async def fetch_one_message(*args, **kwargs):
            nonlocal message_delivered
            fetch_counter["count"] += 1
            if fetch_counter["count"] <= 10 and not message_delivered:
                message_delivered = True
                return [mock_msg]
            # After message or limit, timeout to allow loop to check _running
            raise asyncio.TimeoutError()

        mock_subscription.fetch = AsyncMock(side_effect=fetch_one_message)
        mock_subscription.unsubscribe = AsyncMock()
        mock_js.pull_subscribe = AsyncMock(return_value=mock_subscription)

        consumer = IngestAcceptedConsumer(
            js=mock_js,
            handler=mock_handler,
        )

        # Start consumer
        start_task = asyncio.create_task(consumer.start())

        # Wait for handler to be called (replaces arbitrary sleep)
        try:
            await asyncio.wait_for(handler_called.wait(), timeout=2.0)
        except asyncio.TimeoutError:
            await consumer.stop()
            try:
                await start_task
            except Exception:
                pass
            pytest.fail("Handler was not called within timeout")

        # Stop consumer
        await consumer.stop()

        # Wait for graceful shutdown
        try:
            await asyncio.wait_for(start_task, timeout=2.0)
        except asyncio.TimeoutError:
            start_task.cancel()
            try:
                await start_task
            except asyncio.CancelledError:
                pass

        # Verify handler processed the message
        mock_handler.handle.assert_called_once_with(mock_msg.data)
        mock_msg.ack.assert_called_once()

        # Verify fetch wasn't called excessively (no infinite loop)
        assert fetch_counter["count"] < 20, f"Too many fetch calls: {fetch_counter['count']}"

    @pytest.mark.asyncio
    async def test_consumer_respects_running_flag(self, mock_js, mock_handler):
        """Test that consumer stops immediately when _running is set to False."""
        mock_subscription = MagicMock()

        # Counter to track fetch calls
        fetch_count = 0

        async def fetch_with_counter(*args, **kwargs):
            nonlocal fetch_count
            fetch_count += 1
            # Timeout to make loop check _running quickly
            raise asyncio.TimeoutError()

        mock_subscription.fetch = AsyncMock(side_effect=fetch_with_counter)
        mock_subscription.unsubscribe = AsyncMock()
        mock_js.pull_subscribe = AsyncMock(return_value=mock_subscription)

        consumer = IngestAcceptedConsumer(
            js=mock_js,
            handler=mock_handler,
        )

        # Start consumer
        start_task = asyncio.create_task(consumer.start())

        # Give it a moment to start the loop
        await asyncio.sleep(0.01)

        # Stop consumer immediately
        await consumer.stop()

        # Wait for completion
        try:
            await asyncio.wait_for(start_task, timeout=0.5)
        except asyncio.TimeoutError:
            start_task.cancel()
            try:
                await start_task
            except asyncio.CancelledError:
                pass

        # The loop should have stopped relatively quickly
        # fetch_count should be reasonable (not in the thousands)
        assert fetch_count < 100, f"Too many fetch calls: {fetch_count}, loop may not be respecting _running flag"
