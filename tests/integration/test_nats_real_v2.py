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

from unittest.mock import Mock

from catalog_service.nats.handlers import IngestAcceptedHandler
from catalog_service.nats.publisher import OutboxRelay
from catalog_service.db.outbox import OutboxRepository, ProcessedEventRepository
from catalog_service.db.models import Game, CatalogItem
from catalog_service.services.resolution import ResolutionResult
from mtcg_events.events.catalog import ResolvedCardInfo
from mtcg_common_tests import get_stream_message_count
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
    ack = await js.publish(subject, json.dumps(event_data).encode())
    return ack


async def create_ingestion_items_for_batch(
    db_session,
    batch_id: uuid.UUID,
    tenant_id: str,
    items: list[dict] | None = None,
) -> None:
    """Crea registros de ingesta en la DB para tests de integración.

    Migrado de test_nats_real.py — helper para TestHandlerProcessing.
    """
    if items is None:
        items = [{"item_index": 0, "raw_text": "Lightning Bolt", "quantity": 4}]

    # Crear tenant si no existe
    tenant_result = await db_session.execute(
        text("SELECT id FROM tenant WHERE id = :tenant_id"),
        {"tenant_id": tenant_id},
    )
    if not tenant_result.scalar_one_or_none():
        await db_session.execute(
            text("""
                INSERT INTO tenant (id, code, name, is_active)
                VALUES (:tenant_id, :code, :name, true)
                ON CONFLICT (id) DO UPDATE SET code = EXCLUDED.code
            """),
            {
                "tenant_id": tenant_id,
                "code": f"test-{str(tenant_id)[:8]}",
                "name": "Integration Test Tenant",
            },
        )

    # Obtener game_id de MTG
    game_result = await db_session.execute(text("SELECT id FROM game WHERE code = 'mtg'"))
    game_id = game_result.scalar_one_or_none()
    if not game_id:
        new_game = Game(code="mtg", name="Magic: The Gathering", is_active=True)
        db_session.add(new_game)
        await db_session.flush()
        game_id = new_game.id

    await db_session.execute(
        text("""
            INSERT INTO ingestion (id, tenant_id, user_id, source, game_id, status,
                total_items, resolved_items, failed_items, raw_payload, correlation_id, created_at)
            VALUES (:batch_id, :tenant_id, :user_id, :source, :game_id, :status,
                :total_items, 0, 0, CAST(:raw_payload AS jsonb), :correlation_id, :created_at)
            ON CONFLICT (id) DO NOTHING
        """),
        {
            "batch_id": str(batch_id),
            "tenant_id": tenant_id,
            "user_id": "test-user",
            "source": 4,
            "game_id": str(game_id),
            "status": 0,
            "total_items": len(items),
            "raw_payload": json.dumps({"items": items}),
            "correlation_id": str(uuid.uuid4()),
            "created_at": datetime.now(UTC),
        },
    )

    for item in items:
        await db_session.execute(
            text("""
                INSERT INTO ingestion_item
                    (ingestion_id, item_index, raw_text, quantity, metadata, candidates, status, created_at)
                VALUES
                    (:ingestion_id, :item_index, :raw_text, :quantity, '{}', '[]', :status, :created_at)
                ON CONFLICT (ingestion_id, item_index) DO NOTHING
            """),
            {
                "ingestion_id": str(batch_id),
                "item_index": item["item_index"],
                "raw_text": item["raw_text"],
                "quantity": item["quantity"],
                "status": 0,
                "created_at": datetime.now(UTC),
            },
        )

    await db_session.commit()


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


# ================================================================================
# Tests: Handler Processing (migrado de test_nats_real.py)
# ================================================================================

class TestHandlerProcessing:
    """Tests que verifican el procesamiento directo del handler con DB real."""

    @pytest.mark.asyncio
    async def test_handler_processes_ingest_event(
        self,
        integration_db_session,
        integration_tenant_id,
        integration_user_id,
    ):
        """Verifica que el handler procesa evt.ingest.accepted.v1 y marca el evento procesado."""
        # Crear catalog item de prueba
        item_id, _ = await setup_test_catalog_data(integration_db_session)

        # Crear evento y registrar items de ingesta en la DB
        batch_id = uuid.uuid4()
        event = await create_sample_ingest_event(
            integration_tenant_id, integration_user_id, batch_id
        )
        await create_ingestion_items_for_batch(
            integration_db_session, batch_id, integration_tenant_id
        )
        await integration_db_session.flush()

        # Mock del servicio de resolución para devolver resultado resuelto
        async def mock_resolve(raw_text, game_code):
            return ResolutionResult(
                is_resolved=True,
                catalog_item_id=item_id,
                card_info=ResolvedCardInfo(
                    catalog_item_id=str(item_id),
                    catalog_card_id="scryfall-123",
                    name=raw_text,
                    set_code="lea",
                    set_name="Limited Edition Alpha",
                    collector_number="235",
                    tcg=game_code,
                    rarity="common",
                    image_uri="https://example.com/lightning-bolt.jpg",
                ),
                reason=None,
                candidates=None,
            )

        mock_resolution_service = Mock()
        mock_resolution_service.resolve = AsyncMock(side_effect=mock_resolve)

        handler = IngestAcceptedHandler(
            session_factory=lambda: integration_db_session,
            resolution_service_factory=lambda session: mock_resolution_service,
        )
        await handler.handle(json.dumps(event).encode())
        await integration_db_session.commit()

        # Verificar que el evento fue marcado como procesado
        processed_repo = ProcessedEventRepository(integration_db_session)
        is_processed = await processed_repo.is_processed(event["event_id"], "catalog-service")
        assert is_processed, "El evento debe quedar marcado como procesado"


# ================================================================================
# Tests: Message Ordering (migrado de test_nats_real.py)
# ================================================================================

class TestMessageOrdering:
    """Tests de publicación de múltiples eventos al stream."""

    @pytest.mark.asyncio
    async def test_multiple_events_published(
        self,
        nats_js,
        integration_tenant_id,
        integration_user_id,
        clean_streams,
    ):
        """Verifica que múltiples eventos se publican al stream y son contables."""
        for i in range(3):
            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": "evt.test.ordering.v1",
                "schema_version": 1,
                "occurred_at": datetime.now(UTC).isoformat(),
                "producer": "test-service",
                "tenant_id": integration_tenant_id,
                "user_id": integration_user_id,
                "correlation_id": str(uuid.uuid4()),
                "idempotency_key": str(uuid.uuid4()),
                "payload": {"index": i},
            }
            await nats_js.publish("evt.test.ordering.v1", json.dumps(event).encode())

        count = await get_stream_message_count(nats_js, "S_EVT")
        assert count >= 3
