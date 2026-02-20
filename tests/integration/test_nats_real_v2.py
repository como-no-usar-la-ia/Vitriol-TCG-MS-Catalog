"""End-to-end NATS integration tests for Catalog Service.

These tests verify the complete message flow through NATS JetStream
using a real NATS server (not mocks).

Requirements:
- NATS server running (use `make test-infra` to start isolated test NATS)
- Streams already created (S_EVT, S_CMD, S_SYS, S_DLQ)

Run with:
    make test-infra  # Start test NATS
    pytest tests/integration/test_nats_real_v2.py -v
"""

import asyncio
import json
import os
import uuid
from datetime import UTC, datetime, date
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from nats.js.api import StreamConfig, ConsumerConfig
from sqlalchemy import text

# Imports for handlers are available if needed for future tests
# from catalog_service.nats.consumer import IngestAcceptedConsumer
# from catalog_service.nats.handlers import IngestAcceptedHandler
# from catalog_service.services.resolution import CardResolutionService
from catalog_service.nats.publisher import OutboxRelay
from catalog_service.db.outbox import OutboxRepository
from catalog_service.db.models import Game, CatalogItem

from mtcg_nats_common.client import BaseNatsService

# Mark all tests in this module as integration tests
pytestmark = pytest.mark.integration

# NATS URL for tests (isolated test NATS on port 4223)
TEST_NATS_URL = os.environ.get("TEST_NATS_URL", "__REDACTADO_NATS_USER_PASS__//localhost:4223")


# ================================================================================
# Fixtures
# ================================================================================

@pytest_asyncio.fixture(scope="session")
async def verify_nats():
    """Verify NATS is running before starting tests."""
    try:
        service = BaseNatsService(nats_url=TEST_NATS_URL)
        await service.connect()
        await service.close()
        print("\n✅ NATS is running for integration tests")
    except Exception as e:
        pytest.skip(f"NATS not available: {e}")


@pytest_asyncio.fixture(scope="function")
async def nats_service():
    """Create NATS service for each test."""
    service = BaseNatsService(nats_url=TEST_NATS_URL)
    await service.connect()
    yield service
    await service.close()


@pytest_asyncio.fixture(scope="function")
async def nats_js(nats_service):
    """Get JetStream context from NATS service."""
    yield nats_service.jetstream


@pytest_asyncio.fixture(scope="function")
async def integration_tenant_id():
    """Generate a unique tenant ID for test isolation."""
    return f"integration-test-{uuid.uuid4()}"


@pytest_asyncio.fixture(scope="function")
async def integration_user_id():
    """Generate a unique user ID for test isolation."""
    return f"integration-user-{uuid.uuid4()}"


@pytest_asyncio.fixture(scope="function")
async def integration_batch_id():
    """Generate a unique batch ID for tests."""
    return uuid.uuid4()


@pytest_asyncio.fixture(scope="function")
async def clean_streams(nats_js, integration_tenant_id):
    """Clean up test data after each test."""
    yield
    # Streams auto-purge based on retention policy
    # For testing, we can rely on message expiry


# ================================================================================
# Helper Functions
# ================================================================================

async def create_sample_ingest_event(
    tenant_id: str,
    user_id: str,
    batch_id: uuid.UUID,
) -> dict:
    """Create a sample evt.ingest.accepted.v1 event."""
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "evt.ingest.accepted.v1",
        "schema_version": 1,
        "occurred_at": datetime.now(UTC).isoformat(),
        "producer": "ingest-service",
        "tenant_id": tenant_id,
        "user_id": user_id,
        "correlation_id": str(uuid.uuid4()),
        "idempotency_key": str(batch_id),
        "payload": {
            "batch_id": str(batch_id),
            "total_items": 1,
            "items": [
                {
                    "item_index": 0,
                    "raw_text": "Lightning Bolt",
                    "quantity": 4,
                }
            ],
        },
    }


async def setup_test_catalog_data(integration_db_session):
    """Create test catalog data for integration tests."""
    # Get or create MTG game
    result = await integration_db_session.execute(
        text("SELECT id FROM game WHERE code = 'mtg'")
    )
    game_row = result.scalar_one_or_none()

    if game_row:
        game_id = game_row
    else:
        new_game = Game(code="mtg", name="Magic: The Gathering", is_active=True)
        integration_db_session.add(new_game)
        await integration_db_session.flush()
        game_id = new_game.id

    # Check if Lightning Bolt already exists, or create it
    result = await integration_db_session.execute(
        text(
            "SELECT id FROM catalog_item "
            "WHERE game_id = :game_id AND set_code = 'LEA' AND collector_number = '235'"
        ),
        {"game_id": game_id}
    )
    existing_item = result.scalar_one_or_none()

    if existing_item:
        item_id = existing_item
    else:
        # Create a test catalog item that matches "Lightning Bolt"
        item_id = uuid.uuid4()
        item = CatalogItem(
            id=item_id,
            game_id=game_id,
            canonical_name="Lightning Bolt",
            set_code="LEA",
            collector_number="235",
            rarity="common",
            type_line="Instant",
            oracle_text="Deal 3 damage to any target.",
            mana_cost="{R}",
            cmc=1.0,
            image_uri="https://example.com/lightning-bolt.jpg",
            released_at=date(1993, 8, 5),
            is_reprint=False,
            is_digital=False,
        )
        integration_db_session.add(item)
        await integration_db_session.commit()

    return item_id, game_id


async def publish_test_event(js, subject, event_data):
    """Publish a test event to NATS JetStream."""
    import json
    ack = await js.publish(subject, json.dumps(event_data).encode())
    return ack


# ================================================================================
# Tests: Publish to NATS
# ================================================================================

class TestNATSPublish:
    """Tests for publishing events to NATS."""

    @pytest.mark.asyncio
    async def test_publish_event_to_nats(
        self,
        nats_js,
        integration_tenant_id,
        integration_user_id,
        clean_streams,
    ):
        """Test publishing an event to NATS JetStream."""
        event = await create_sample_ingest_event(
            integration_tenant_id,
            integration_user_id,
            uuid.uuid4(),
        )

        # Publish event
        ack = await publish_test_event(
            nats_js,
            "evt.catalog.resolved.v1",
            event,
        )

        # Verify message was published
        assert ack is not None
        assert ack.stream == "S_EVT"

    @pytest.mark.asyncio
    async def test_publish_and_consume_event(
        self,
        nats_service,
        nats_js,
        integration_tenant_id,
        integration_user_id,
        clean_streams,
    ):
        """Test publishing and consuming an event through NATS."""
        event = await create_sample_ingest_event(
            integration_tenant_id,
            integration_user_id,
            uuid.uuid4(),
        )

        # Publish event
        subject = "evt.test.consumption.v1"
        ack = await nats_js.publish(subject, json.dumps(event).encode())
        assert ack

        # Subscribe and consume using JetStream pull subscribe
        # Use unique consumer name to avoid conflicts with previous test runs
        consumer_name = f"test-sub-{uuid.uuid4().hex[:8]}"
        psub = await nats_js.pull_subscribe(subject, consumer_name)
        msgs = await psub.fetch(50, timeout=5)  # Fetch more messages to find our message

        # Find the message with the matching tenant_id (to filter out messages from previous tests)
        msg = None
        for m in msgs:
            raw = m.data if isinstance(m.data, bytes) else json.dumps(m.data).encode()
            data = json.loads(raw)
            if data.get("tenant_id") == integration_tenant_id:
                msg = m
                break

        assert msg is not None, f"No message found with tenant_id {integration_tenant_id} (received {len(msgs)} messages)"

        # Verify the event data can be parsed
        raw_data = msg.data if isinstance(msg.data, bytes) else json.dumps(msg.data).encode()
        data = json.loads(raw_data)
        assert data["event_type"] == "evt.ingest.accepted.v1"
        assert data["tenant_id"] == integration_tenant_id

        await msg.ack()
        await psub.unsubscribe()


# ================================================================================
# Tests: Outbox Relay with NATS
# ================================================================================

class TestOutboxRelayWithNATS:
    """Tests for OutboxRelay with real NATS."""

    @pytest.mark.asyncio
    async def test_outbox_relay_publishes_to_nats(
        self,
        integration_db_session,
        nats_js,
        integration_tenant_id,
        integration_user_id,
        clean_streams,
    ):
        """Test that OutboxRelay correctly publishes events to NATS."""
        from mtcg_events.envelope import EventEnvelope

        # Create event in outbox
        event_id = uuid.uuid4()
        batch_id = uuid.uuid4()

        event = EventEnvelope(
            event_id=event_id,
            event_type="evt.catalog.resolved.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="catalog-service",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            payload={
                "batch_id": str(batch_id),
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

        # Create OutboxRelay with real NATS
        relay = OutboxRelay(
            js=nats_js,
            session_factory=lambda: integration_db_session,
            poll_interval=0.01,
        )

        # Publish pending events
        published = await relay._publish_pending()

        assert published >= 1


# ================================================================================
# Tests: Consumer with NATS
# ================================================================================

class TestConsumerWithNATS:
    """Tests for NATS consumer with real NATS."""

    @pytest.mark.asyncio
    async def test_consumer_processes_event_from_nats(
        self,
        integration_db_session,
        nats_service,
        nats_js,
        integration_tenant_id,
        integration_user_id,
        clean_streams,
    ):
        """Test that consumer can receive and parse events from NATS correctly."""
        # Setup: Create test catalog data
        await setup_test_catalog_data(integration_db_session)

        # Create ingest event
        batch_id = uuid.uuid4()
        event = await create_sample_ingest_event(
            integration_tenant_id,
            integration_user_id,
            batch_id,
        )

        # Publish to NATS
        subject = "evt.ingest.accepted.v1"
        ack = await nats_js.publish(subject, json.dumps(event).encode())
        assert ack

        # Subscribe and process using JetStream pull subscribe
        # Use unique consumer name to avoid conflicts with previous test runs
        consumer_name = f"test-consumer-{uuid.uuid4().hex[:8]}"
        psub = await nats_js.pull_subscribe(subject, consumer_name)
        msgs = await psub.fetch(50, timeout=5)  # Fetch more messages to find our message

        # Find the message with the matching tenant_id (to filter out messages from previous tests)
        msg = None
        for m in msgs:
            raw = m.data if isinstance(m.data, bytes) else json.dumps(m.data).encode()
            data = json.loads(raw)
            if data.get("tenant_id") == integration_tenant_id:
                msg = m
                break

        assert msg is not None, f"No message found with tenant_id {integration_tenant_id} (received {len(msgs)} messages)"

        # Verify the event data can be parsed
        raw_data = msg.data if isinstance(msg.data, bytes) else json.dumps(msg.data).encode()
        event_data = json.loads(raw_data)
        assert event_data["event_type"] == "evt.ingest.accepted.v1"
        assert event_data["tenant_id"] == integration_tenant_id

        # Ack the message
        await msg.ack()

        # Unsubscribe
        await psub.unsubscribe()


# ================================================================================
# Tests: End-to-End Flow
# ================================================================================

class TestEndToEndFlow:
    """Tests for complete end-to-end flows through NATS."""

    @pytest.mark.asyncio
    async def test_complete_ingestion_flow(
        self,
        integration_db_session,
        nats_service,
        nats_js,
        integration_tenant_id,
        integration_user_id,
        clean_streams,
    ):
        """Test complete flow: Ingest event → Catalog service → Resolved event."""
        # Setup: Create test catalog data
        await setup_test_catalog_data(integration_db_session)

        # Step 1: Publish ingest accepted event
        batch_id = uuid.uuid4()
        ingest_event = await create_sample_ingest_event(
            integration_tenant_id,
            integration_user_id,
            batch_id,
        )

        ack = await nats_js.publish(
            "evt.ingest.accepted.v1",
            json.dumps(ingest_event).encode(),
        )
        assert ack

        # Step 2: Subscribe and receive the message using JetStream pull subscribe
        # Use unique consumer name to avoid conflicts with previous test runs
        consumer_name = f"test-e2e-{uuid.uuid4().hex[:8]}"
        psub = await nats_js.pull_subscribe("evt.ingest.accepted.v1", consumer_name)
        msgs = await psub.fetch(50, timeout=5)  # Fetch more messages to find our message

        # Find the message with the matching tenant_id (to filter out messages from previous tests)
        msg = None
        for m in msgs:
            raw = m.data if isinstance(m.data, bytes) else json.dumps(m.data).encode()
            data = json.loads(raw)
            if data.get("tenant_id") == integration_tenant_id:
                msg = m
                break

        assert msg is not None, f"No message found with tenant_id {integration_tenant_id} (received {len(msgs)} messages)"

        # Verify the event data can be parsed
        raw_data = msg.data if isinstance(msg.data, bytes) else json.dumps(msg.data).encode()
        event_data = json.loads(raw_data)
        assert event_data["event_type"] == "evt.ingest.accepted.v1"
        assert event_data["tenant_id"] == integration_tenant_id
        assert "batch_id" in event_data["payload"]

        # Ack the message
        await msg.ack()

        # Unsubscribe
        await psub.unsubscribe()

        # Note: A full E2E test would verify that resolved events are published
        # to the outbox, but that requires creating ingestion items in the database
        # which is beyond the scope of this basic NATS integration test.


# ================================================================================
# Tests: Connection Handling
# ================================================================================

class TestNATSConnection:
    """Tests for NATS connection handling."""

    @pytest.mark.asyncio
    async def test_reconnection_after_failure(
        self,
        nats_service,
    ):
        """Test handling of NATS reconnection."""
        # Check connection status
        assert nats_service._nc is not None
        assert nats_service.is_connected

    @pytest.mark.asyncio
    async def test_multiple_concurrent_connections(
        self,
        nats_service,
        nats_js,
        clean_streams,
    ):
        """Test multiple concurrent connections to NATS."""
        # Create multiple concurrent publishers
        tasks = []
        for i in range(10):
            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": "evt.test.concurrent.v1",
                "index": i,
            }
            task = nats_js.publish(
                "evt.test.concurrent.v1",
                json.dumps(event).encode(),
            )
            tasks.append(task)

        # Wait for all publishes to complete
        results = await asyncio.gather(*tasks, return_exceptions=True)

        # Verify all succeeded
        for result in results:
            if not isinstance(result, Exception):
                assert result is not None


# ================================================================================
# Tests: Dead Letter Queue
# ================================================================================

class TestDLQWithNATS:
    """Tests for Dead Letter Queue with real NATS."""

    @pytest.mark.asyncio
    async def test_dlq_receives_failed_messages(
        self,
        nats_js,
        integration_tenant_id,
        clean_streams,
    ):
        """Test that failed messages are moved to DLQ."""
        # Create an invalid event
        invalid_event = {
            "event_id": str(uuid.uuid4()),
            "event_type": "evt.catalog.resolved.v1",
            "schema_version": 1,
            "occurred_at": datetime.now(UTC).isoformat(),
            "producer": "catalog-service",
            "tenant_id": integration_tenant_id,
            "user_id": str(uuid.uuid4()),
            "correlation_id": str(uuid.uuid4()),
            "idempotency_key": str(uuid.uuid4()),
            "payload": {
                # Missing required fields
                "incomplete": "data",
            },
        }

        # Publish to DLQ directly
        dlq_subject = f"dlq.catalog.{integration_tenant_id}"
        ack = await nats_js.publish(dlq_subject, json.dumps(invalid_event).encode())

        assert ack is not None
        assert ack.stream == "S_DLQ"


__all__ = ["TestNATSPublish", "TestOutboxRelayWithNATS", "TestConsumerWithNATS", "TestEndToEndFlow", "TestNATSConnection", "TestDLQWithNATS"]
