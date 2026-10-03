"""End-to-end NATS integration tests for Catalog Service.

These tests verify the complete message flow from NATS ingestion
through to database storage and event publishing.
"""

import asyncio
import json
import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock

import pytest
from nats.js import JetStreamContext
from sqlalchemy import text

from catalog_service.nats.consumer import IngestAcceptedConsumer
from catalog_service.nats.publisher import OutboxRelay

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_outbox_relay_publishes_to_nats(
    integration_db_session,
    integration_tenant_id: str,
    integration_user_id: str,
    integration_cleanup_sample_data,
):
    """Test that outbox relay correctly publishes events to NATS."""

    # Create a resolved event in the outbox
    from mtcg_events.envelope import EventEnvelope

    from catalog_service.db.outbox import OutboxRepository

    event_id = uuid.uuid4()
    event = EventEnvelope(
        event_id=event_id,
        event_type="evt.catalog.resolved.v1",
        schema_version=1,
        occurred_at=datetime.now(UTC),
        producer="catalog-service",
        tenant_id=integration_tenant_id,
        user_id=integration_user_id,
        correlation_id=str(uuid.uuid4()),
        idempotency_key=str(uuid.uuid4()),
        payload={
            "batch_id": str(uuid.uuid4()),
            "item_index": 0,
            "raw_text": "Lightning Bolt",
            "quantity": 4,
            "card": {
                "catalog_card_id": "scryfall-123",
                "name": "Lightning Bolt",
                "set_code": "m10",
                "set_name": "Magic 2010",
                "collector_number": "146",
                "tcg": "mtg",
                "rarity": "common",
                "image_uri": "https://images.scryfall.com/large.jpg",
            },
            "resolved_at": datetime.now(UTC).isoformat(),
        },
    )

    outbox_repo = OutboxRepository(integration_db_session)
    await outbox_repo.insert(event)
    await integration_db_session.commit()

    # Create mock JetStream for publishing
    mock_js = Mock(spec=JetStreamContext)
    mock_js.publish = AsyncMock()

    # Create and run outbox relay
    relay = OutboxRelay(
        js=mock_js,
        session_factory=lambda: integration_db_session,
        poll_interval=0.01,
    )

    # Publish pending events
    published = await relay._publish_pending()

    # Verify at least our event was published
    assert published >= 1

    # Verify NATS publish was called
    assert mock_js.publish.called

    # Find our event in the calls
    our_call = None
    for call in mock_js.publish.call_args_list:
        kwargs = call.kwargs
        if "evt.catalog.resolved" in kwargs.get("subject", ""):
            our_call = kwargs
            break

    assert our_call is not None
    assert our_call["subject"] == "evt.catalog.resolved.v1"

    # Verify payload structure
    payload = json.loads(our_call["payload"])
    assert "payload" in payload
    # The published payload is the full EventEnvelope as JSON
    # payload["payload"] should contain the inner payload with card data
    assert "card" in payload["payload"], f"Expected 'card' in payload, got keys: {list(payload['payload'].keys())}"
    assert payload["payload"]["card"]["name"] == "Lightning Bolt"


@pytest.mark.asyncio
async def test_consumer_handles_invalid_events_gracefully(
    integration_db_session,
    integration_tenant_id: str,
    integration_user_id: str,
    integration_cleanup_sample_data,
):
    """Test that consumer handles malformed events without crashing."""

    # Create mock JetStream
    mock_js = Mock(spec=JetStreamContext)
    mock_subscription = Mock()

    # Create invalid message (malformed JSON)
    mock_msg_invalid = Mock()
    mock_msg_invalid.data = b'{"invalid": "json"'  # Missing closing brace
    mock_msg_invalid.ack = AsyncMock()
    mock_msg_invalid.nak = AsyncMock()

    # Create valid message
    valid_event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "evt.ingest.accepted.v1",
        "schema_version": 1,
        "occurred_at": datetime.now(UTC).isoformat(),
        "producer": "ingest-service",
        "tenant_id": integration_tenant_id,
        "user_id": integration_user_id,
        "correlation_id": str(uuid.uuid4()),
        "idempotency_key": str(uuid.uuid4()),
        "payload": {
            "batch_id": str(uuid.uuid4()),
            "total_items": 0,
            "items": [],
        },
    }
    mock_msg_valid = Mock()
    mock_msg_valid.data = json.dumps(valid_event).encode()
    mock_msg_valid.ack = AsyncMock()
    mock_msg_valid.nak = AsyncMock()

    messages = [mock_msg_invalid, mock_msg_valid]
    message_index = [0]

    async def fetch_messages(*args, **kwargs):
        if message_index[0] < len(messages):
            msg = messages[message_index[0]]
            message_index[0] += 1
            return [msg]
        raise TimeoutError()

    mock_subscription.fetch = AsyncMock(side_effect=fetch_messages)
    mock_subscription.unsubscribe = AsyncMock()
    mock_js.pull_subscribe = AsyncMock(return_value=mock_subscription)

    # Create mock resolution service
    mock_resolution = Mock()
    mock_resolution.resolve_items = AsyncMock(return_value=[])

    # Create handler and consumer
    from catalog_service.nats.handlers import IngestAcceptedHandler

    handler = IngestAcceptedHandler(
        session_factory=lambda: integration_db_session,
        resolution_service_factory=lambda: mock_resolution,
    )
    consumer = IngestAcceptedConsumer(js=mock_js, handler=handler)

    # Start consumer
    consumer_task = asyncio.create_task(consumer.start())

    # Wait for messages to be processed
    await asyncio.sleep(0.5)

    # Stop consumer
    await consumer.stop()

    # Wait for shutdown
    try:
        await asyncio.wait_for(consumer_task, timeout=2.0)
    except TimeoutError:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass

    # Invalid message should be NAKed
    mock_msg_invalid.nak.assert_called_once()

    # Valid message should be ACKed
    mock_msg_valid.ack.assert_called_once()


@pytest.mark.asyncio
async def test_outbox_poison_queue_cleanup(
    integration_db_session,
    integration_tenant_id: str,
    integration_user_id: str,
    integration_cleanup_sample_data,
):
    """Test that poison messages can be moved and cleaned up."""
    from mtcg_events.envelope import EventEnvelope

    from catalog_service.db.outbox import OutboxRepository

    event_id = uuid.uuid4()
    event = EventEnvelope(
        event_id=event_id,
        event_type="evt.catalog.resolved.v1",
        schema_version=1,
        occurred_at=datetime.now(UTC),
        producer="catalog-service",
        tenant_id=integration_tenant_id,
        user_id=integration_user_id,
        correlation_id=str(uuid.uuid4()),
        idempotency_key=str(uuid.uuid4()),
        payload={"test": "poison"},
    )

    outbox_repo = OutboxRepository(integration_db_session)
    await outbox_repo.insert(event)
    await integration_db_session.commit()

    # Get the outbox event by querying directly
    result = await integration_db_session.execute(
        text("""
            SELECT id FROM outbox_event_unified
            WHERE event_id = :eid AND service_name = 'catalog'
        """),
        {"eid": str(event_id)},
    )
    row = result.first()
    assert row is not None
    outbox_id = row[0]

    # Increment retries to max
    for _ in range(5):
        await outbox_repo.increment_retry(outbox_id, "Poison test")
    await integration_db_session.commit()

    # Move to poison
    moved = await outbox_repo.move_to_poison(limit=10)
    assert moved >= 1

    # Verify in poison table
    poison_result = await integration_db_session.execute(
        text("""
            SELECT COUNT(*) FROM outbox_poison_unified
            WHERE event_id = :eid
        """),
        {"eid": str(event_id)},
    )
    count = poison_result.scalar()
    assert count >= 1

    # Cleanup
    await integration_db_session.execute(
        text("DELETE FROM outbox_poison_unified WHERE event_id = :eid"),
        {"eid": str(event_id)},
    )
    await integration_db_session.commit()


@pytest.mark.asyncio
async def test_outbox_service_isolation(
    integration_db_session,
    integration_tenant_id: str,
    integration_user_id: str,
    integration_cleanup_sample_data,
):
    """Test that outbox events from different services are properly isolated."""
    from mtcg_events.envelope import EventEnvelope

    from catalog_service.db.outbox import OutboxRepository

    # Create catalog events
    catalog_events = []
    for i in range(3):
        event = EventEnvelope(
            event_id=uuid.uuid4(),
            event_type="evt.catalog.resolved.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="catalog-service",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(uuid.uuid4()),
            payload={"catalog": f"data-{i}"},
        )
        catalog_events.append(event)

    outbox_repo = OutboxRepository(integration_db_session)
    for event in catalog_events:
        await outbox_repo.insert(event)
    await integration_db_session.commit()

    # Retrieve catalog events
    catalog_unpublished = await outbox_repo.get_unpublished(limit=10)

    # Should have our catalog events
    assert len(catalog_unpublished) >= 3

    # Verify all are from catalog service
    assert all(e.service_name == "catalog" for e in catalog_unpublished)

    # Verify event types
    catalog_resolved = [e for e in catalog_unpublished if e.event_type == "evt.catalog.resolved.v1"]
    assert len(catalog_resolved) >= 3
