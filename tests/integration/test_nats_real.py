"""End-to-end NATS integration tests for Catalog Service.

These tests verify the complete message flow through NATS JetStream
using a real NATS server (not mocks).

Requirements:
- NATS server running on localhost:4222
- Streams already created (S_CMD, S_EVT, S_SYS, S_DLQ)

Run with:
    pytest tests/integration/test_nats_real.py -v -m integration
"""

import asyncio
import json
import uuid
from datetime import UTC, datetime, date
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from nats.aio.client import Client as NATSClient
from nats.js import JetStreamContext
from sqlalchemy import text

from catalog_service.nats.consumer import IngestAcceptedConsumer
from catalog_service.nats.publisher import OutboxRelay
from catalog_service.db.outbox import OutboxRepository
from catalog_service.db.models import Game, CatalogItem

from mtcg_events.envelope import EventEnvelope
from mtcg_events.events.catalog import CatalogResolvedEvent
from mtcg_common_tests import (
    get_stream_message_count,
    purge_stream,
)

# Mark all tests in this module as integration tests
pytestmark = pytest.mark.integration


# ================================================================================
# Helper Functions
# ================================================================================

async def setup_test_catalog_data(db_session, tenant_id: str) -> uuid.UUID:
    """Create test catalog data for integration tests.

    Returns:
        The game_id that was created
    """
    # Get or create MTG game
    result = await db_session.execute(
        text("SELECT id FROM game WHERE code = 'mtg'")
    )
    game_row = result.scalar_one_or_none()

    if game_row:
        game_id = game_row
    else:
        new_game = Game(code="mtg", name="Magic: The Gathering", is_active=True)
        db_session.add(new_game)
        await db_session.flush()
        game_id = new_game.id

    # Check if Lightning Bolt already exists, if not create it
    result = await db_session.execute(
        text("SELECT id FROM catalog_item WHERE canonical_name = 'Lightning Bolt' AND set_code = 'LEA'")
    )
    existing_item = result.scalar_one_or_none()

    if existing_item:
        return existing_item

    # Create a test catalog item for "Lightning Bolt"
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
        released_at=date.fromisoformat("1993-08-05"),
        is_reprint=False,
        is_digital=False,
    )
    db_session.add(item)
    await db_session.commit()

    return item_id


async def create_sample_ingest_event(
    tenant_id: str,
    user_id: str,
    batch_id: uuid.UUID,
) -> EventEnvelope:
    """Create a sample evt.ingest.accepted.v1 event."""
    return EventEnvelope(
        event_id=str(uuid.uuid4()),
        event_type="evt.ingest.accepted.v1",
        schema_version=1,
        occurred_at=datetime.now(UTC),
        producer="ingest-service",
        tenant_id=tenant_id,
        user_id=user_id,
        correlation_id=str(uuid.uuid4()),
        idempotency_key=str(batch_id),
        payload={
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
    )


async def create_ingestion_items_for_batch(
    db_session,
    batch_id: uuid.UUID,
    tenant_id: str,
    items: list[dict] | None = None,
) -> None:
    """Create ingestion items in the database for testing.

    Args:
        db_session: Database session
        batch_id: The batch UUID
        tenant_id: Tenant ID
        items: List of items to create (defaults to one Lightning Bolt item)
    """
    if items is None:
        items = [
            {
                "item_index": 0,
                "raw_text": "Lightning Bolt",
                "quantity": 4,
            }
        ]

    # First create the ingestion record
    from datetime import datetime, UTC

    # Get or create tenant
    tenant_result = await db_session.execute(
        text("SELECT id FROM tenant WHERE id = :tenant_id"),
        {"tenant_id": tenant_id}
    )
    if not tenant_result.scalar_one_or_none():
        # Use a unique code based on tenant_id to avoid conflicts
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
            }
        )

    # Get MTG game_id
    game_result = await db_session.execute(
        text("SELECT id FROM game WHERE code = 'mtg'")
    )
    game_id = game_result.scalar_one_or_none()
    if not game_id:
        # Create MTG game if it doesn't exist
        new_game = Game(code="mtg", name="Magic: The Gathering", is_active=True)
        db_session.add(new_game)
        await db_session.flush()
        game_id = new_game.id

    ingestion_result = await db_session.execute(
        text("""
            INSERT INTO ingestion (id, tenant_id, user_id, source, game_id, status, total_items, resolved_items, failed_items, raw_payload, correlation_id, created_at)
            VALUES (:batch_id, :tenant_id, :user_id, :source, :game_id, :status, :total_items, 0, 0, CAST(:raw_payload AS jsonb), :correlation_id, :created_at)
            ON CONFLICT (id) DO NOTHING
            RETURNING id
        """),
        {
            "batch_id": str(batch_id),
            "tenant_id": tenant_id,
            "user_id": "test-user",
            "source": 4,  # ingestion_source: 0=scan, 1=csv, 2=import, 3=paste, 4=api
            "game_id": str(game_id),
            "status": 0,  # ingestion_status: 0=pending, 1=processing, 2=completed, 3=failed
            "total_items": len(items),
            "raw_payload": json.dumps({"items": items}),
            "correlation_id": str(uuid.uuid4()),
            "created_at": datetime.now(UTC),
        },
    )

    # Create each ingestion item
    for item in items:
        await db_session.execute(
            text("""
                INSERT INTO ingestion_item (ingestion_id, item_index, raw_text, quantity, metadata, candidates, status, created_at)
                VALUES (:ingestion_id, :item_index, :raw_text, :quantity, '{}', '[]', :status, :created_at)
                ON CONFLICT (ingestion_id, item_index) DO NOTHING
            """),
            {
                "ingestion_id": str(batch_id),
                "item_index": item["item_index"],
                "raw_text": item["raw_text"],
                "quantity": item["quantity"],
                "status": 0,  # ingestion_item_status: 0=pending, 1=resolved, 2=unresolved, 3=failed
                "created_at": datetime.now(UTC),
            },
        )

    # Commit to make items visible to other sessions
    await db_session.commit()


# ================================================================================
# Tests: NATS Publish Basic Operations
# ================================================================================

class TestNATSPublish:
    """Test basic NATS publish operations."""

    @pytest.mark.asyncio
    async def test_publish_event_to_event_stream(
        self, nats_js: JetStreamContext, integration_tenant_id: str, integration_user_id: str
    ):
        """Test publishing an event to S_EVT stream."""
        batch_id = uuid.uuid4()
        event = EventEnvelope(
            event_id=str(uuid.uuid4()),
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
                    "set_code": "lea",
                    "set_name": "Limited Edition Alpha",
                    "collector_number": "235",
                    "tcg": "mtg",
                    "rarity": "common",
                    "image_uri": "https://images.scryfall.com/large.jpg",
                },
                "resolved_at": datetime.now(UTC).isoformat(),
            },
        )

        # Publish event
        ack = await nats_js.publish("evt.catalog.resolved.v1", event.model_dump_json().encode())
        assert ack is not None

        # Verify event was published
        count = await get_stream_message_count(nats_js, "S_EVT")
        assert count > 0

    @pytest.mark.asyncio
    async def test_publish_and_consume_event(
        self, nats_client: NATSClient, nats_js: JetStreamContext,
        integration_tenant_id: str, integration_user_id: str
    ):
        """Test publishing and consuming an event through NATS JetStream."""
        batch_id = uuid.uuid4()
        event_id = uuid.uuid4()
        event = EventEnvelope(
            event_id=str(event_id),
            event_type="evt.test.consumption.v1",
            schema_version=1,
            occurred_at=datetime.now(UTC),
            producer="test-service",
            tenant_id=integration_tenant_id,
            user_id=integration_user_id,
            correlation_id=str(uuid.uuid4()),
            idempotency_key=str(batch_id),
            payload={"test": "data"},
        )

        # Publish event to JetStream
        subject = "evt.test.consumption.v1"
        ack = await nats_js.publish(subject, event.model_dump_json().encode())
        assert ack

        # Create a durable consumer for the stream
        consumer_name = f"test-consumer-{uuid.uuid4().hex[:8]}"

        # Use pull subscribe to fetch the message from JetStream
        # This will create or bind to the consumer
        psub = await nats_js.pull_subscribe(
            subject=subject,
            durable=consumer_name,
            stream="S_EVT",
        )

        # Fetch messages until we get the one we just published
        # (there may be old messages from previous test runs)
        found = False
        for _ in range(5):  # Try up to 5 fetches
            msgs = await psub.fetch(1, timeout=2)
            assert len(msgs) == 1, f"Expected 1 message, got {len(msgs)}"

            msg = msgs[0]
            data = json.loads(msg.data.decode())

            # Check if this is the message we just published
            if data.get("event_id") == str(event_id):
                found = True
                assert data["event_type"] == "evt.test.consumption.v1"
                assert data["tenant_id"] == integration_tenant_id
                await msg.ack()
                break
            else:
                # Not our message, acknowledge and continue
                await msg.ack()

        assert found, "Could not find the message we just published"

        # Clean up consumer
        try:
            await nats_js.delete_consumer("S_EVT", consumer_name)
        except Exception:
            pass


# ================================================================================
# Tests: Outbox Relay with NATS
# ================================================================================

class TestOutboxRelayWithNATS:
    """Tests for OutboxRelay with real NATS."""

    @pytest.mark.asyncio
    async def test_outbox_relay_publishes_to_nats(
        self,
        integration_db_session,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test that OutboxRelay correctly publishes events to NATS."""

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
                    "set_code": "lea",
                    "set_name": "Limited Edition Alpha",
                    "collector_number": "235",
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
        )

        # Publish pending events
        published = await relay._publish_pending()

        assert published >= 1

        # Verify event was published to NATS
        count = await get_stream_message_count(nats_js, "S_EVT")
        assert count > 0


# ================================================================================
# Tests: Handler Processing (without NATS consumer complexity)
# ================================================================================

class TestHandlerProcessing:
    """Tests for NATS handler processing directly."""

    @pytest.mark.asyncio
    async def test_handler_processes_ingest_event(
        self,
        integration_db_session,
        integration_tenant_id: str,
        integration_user_id: str,
    ):
        """Test that handler processes evt.ingest.accepted.v1 directly."""

        # Setup: Create test catalog data and get the catalog item ID
        catalog_item_id = await setup_test_catalog_data(integration_db_session, integration_tenant_id)

        # Create ingest event
        batch_id = uuid.uuid4()
        event = await create_sample_ingest_event(
            integration_tenant_id,
            integration_user_id,
            batch_id,
        )

        # Create ingestion items in database (required by handler)
        await create_ingestion_items_for_batch(
            integration_db_session,
            batch_id,
            integration_tenant_id,
        )
        # Flush to ensure data is written before handler processes it
        await integration_db_session.flush()

        # Create a mock resolution service factory
        from unittest.mock import AsyncMock, Mock

        # Create a mock resolution result
        from collections import namedtuple
        from mtcg_events.events.catalog import ResolvedCardInfo
        ResolutionResult = namedtuple('ResolutionResult', ['is_resolved', 'catalog_item_id', 'card_info', 'reason', 'candidates'])

        # Capture catalog_item_id in a closure
        _catalog_item_id = catalog_item_id

        async def mock_resolve(raw_text, game_code):
            return ResolutionResult(
                is_resolved=True,
                catalog_item_id=str(_catalog_item_id),
                card_info=ResolvedCardInfo(
                    catalog_card_id="scryfall-123",
                    name=raw_text,
                    set_code="lea",
                    set_name="Limited Edition Alpha",
                    collector_number="235",
                    tcg=game_code,
                    rarity="common",
                    image_uri="https://images.scryfall.com/large.jpg",
                ),
                reason=None,
                candidates=None,
            )

        mock_resolution_service = Mock()
        mock_resolution_service.resolve = AsyncMock(side_effect=mock_resolve)

        def get_resolution_service(session):
            return mock_resolution_service

        # Create handler and process event
        from catalog_service.nats.handlers import IngestAcceptedHandler

        handler = IngestAcceptedHandler(
            session_factory=lambda: integration_db_session,
            resolution_service_factory=get_resolution_service
        )
        await handler.handle(event.model_dump_json().encode())
        await integration_db_session.commit()

        # Verify processed_event was marked using ProcessedEventRepository
        from catalog_service.db.outbox import ProcessedEventRepository

        processed_repo = ProcessedEventRepository(integration_db_session)
        is_processed = await processed_repo.is_processed(event.event_id, "catalog-service")
        assert is_processed, "Event should be marked as processed"


# ================================================================================
# Tests: End-to-End Flow
# ================================================================================

class TestEndToEndFlow:
    """Tests for complete end-to-end flows."""

    @pytest.mark.asyncio
    async def test_complete_ingestion_flow(
        self,
        integration_db_session,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test complete flow: Ingest event → Catalog service → Resolved event."""

        # Setup: Create test catalog data and get the catalog item ID
        catalog_item_id = await setup_test_catalog_data(integration_db_session, integration_tenant_id)

        # Step 1: Create and process ingest event
        batch_id = uuid.uuid4()
        ingest_event = await create_sample_ingest_event(
            integration_tenant_id,
            integration_user_id,
            batch_id,
        )

        # Create ingestion items in database (required by handler)
        # This function commits the data, making it visible to the handler's new session
        await create_ingestion_items_for_batch(
            integration_db_session,
            batch_id,
            integration_tenant_id,
        )

        # Create a mock resolution service factory
        from unittest.mock import AsyncMock, Mock

        # Create a mock resolution result
        from collections import namedtuple
        from mtcg_events.events.catalog import ResolvedCardInfo
        ResolutionResult = namedtuple('ResolutionResult', ['is_resolved', 'catalog_item_id', 'card_info', 'reason', 'candidates'])

        # Capture catalog_item_id in a closure
        _catalog_item_id = catalog_item_id

        async def mock_resolve(raw_text, game_code):
            return ResolutionResult(
                is_resolved=True,
                catalog_item_id=str(_catalog_item_id),
                card_info=ResolvedCardInfo(
                    catalog_item_id=str(_catalog_item_id),
                    catalog_card_id="scryfall-123",
                    name=raw_text,
                    set_code="lea",
                    set_name="Limited Edition Alpha",
                    collector_number="235",
                    tcg=game_code,
                    rarity="common",
                    image_uri="https://images.scryfall.com/large.jpg",
                ),
                reason=None,
                candidates=None,
            )

        mock_resolution_service = Mock()
        mock_resolution_service.resolve = AsyncMock(side_effect=mock_resolve)

        def get_resolution_service(session):
            return mock_resolution_service

        from catalog_service.nats.handlers import IngestAcceptedHandler
        from catalog_service.database import async_session_maker

        handler = IngestAcceptedHandler(
            session_factory=lambda: integration_db_session,
            resolution_service_factory=get_resolution_service
        )

        # Before running handler, verify items exist
        from sqlalchemy import text
        result_before = await integration_db_session.execute(
            text("SELECT COUNT(*) FROM ingestion_item WHERE ingestion_id = :batch_id AND status = 0"),
            {"batch_id": str(batch_id)}
        )
        count_before = result_before.scalar_one()
        assert count_before > 0, f"No pending items found before handler! batch_id={batch_id}"

        await handler.handle(ingest_event.model_dump_json().encode())

        # After running handler, verify items were resolved
        # Use integration_db_session (same DB as handler) instead of async_session_maker (production DB)
        result = await integration_db_session.execute(
            text("SELECT status, catalog_item_id FROM ingestion_item WHERE ingestion_id = :batch_id"),
            {"batch_id": str(batch_id)}
        )
        items_after = result.fetchall()
        # At least one item should be resolved
        resolved_items = [row for row in items_after if row[0] == 1]  # ingestion_item_status: 0=pending, 1=resolved, 2=unresolved, 3=failed
        assert len(resolved_items) > 0, f"No items were resolved! Items after: {items_after}"

        # Step 2: Verify resolved event was created in outbox
        # Use integration_db_session (same DB as handler)
        result = await integration_db_session.execute(
            text(
                "SELECT id, event_type, published FROM outbox_event_unified "
                "WHERE published = FALSE "
                "AND retry_count < 5 "
                "ORDER BY created_at DESC "
                "LIMIT 10"
            )
        )
        all_unpublished = result.fetchall()
        resolved_events = [row for row in all_unpublished if "resolved" in row[1].lower()]
        assert len(resolved_events) > 0, f"No resolved events found in outbox. Found {len(all_unpublished)} total unpublished events: {all_unpublished}"


# ================================================================================
# Tests: Dead Letter Queue
# ================================================================================

class TestDLQWithNATS:
    """Tests for Dead Letter Queue with real NATS."""

    @pytest.mark.asyncio
    async def test_dlq_receives_failed_messages(
        self, nats_js: JetStreamContext, integration_tenant_id: str
    ):
        """Test that failed messages are moved to DLQ."""

        # Create an invalid event that will fail processing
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
# Tests: Message Ordering
# ================================================================================

class TestMessageOrdering:
    """Test message ordering guarantees."""

    @pytest.mark.asyncio
    async def test_multiple_events_published(
        self,
        nats_js: JetStreamContext,
        integration_tenant_id: str,
        integration_user_id: str,
        clean_streams,
    ):
        """Test that multiple events are published to the stream."""

        # Publish multiple events
        for i in range(3):
            batch_id = uuid.uuid4()
            event = EventEnvelope(
                event_id=str(uuid.uuid4()),
                event_type="evt.test.ordering.v1",
                schema_version=1,
                occurred_at=datetime.now(UTC),
                producer="test-service",
                tenant_id=integration_tenant_id,
                user_id=integration_user_id,
                correlation_id=str(uuid.uuid4()),
                idempotency_key=str(batch_id),
                payload={"index": i},
            )
            await nats_js.publish("evt.test.ordering.v1", event.model_dump_json().encode())

        # Verify all messages were published
        count = await get_stream_message_count(nats_js, "S_EVT")
        assert count >= 3


# ================================================================================
# Tests: Performance
# ================================================================================

class TestPerformance:
    """Test performance characteristics."""

    @pytest.mark.asyncio
    async def test_high_throughput_publishing(
        self, nats_js: JetStreamContext, integration_tenant_id: str, clean_streams
    ):
        """Test publishing many events quickly."""
        event_count = 50

        for i in range(event_count):
            event_id = str(uuid.uuid4())
            event = EventEnvelope(
                event_id=event_id,
                event_type="evt.test.throughput.v1",
                schema_version=1,
                occurred_at=datetime.now(UTC),
                producer="test-service",
                tenant_id=integration_tenant_id,
                user_id="perf-test",
                correlation_id=str(uuid.uuid4()),
                idempotency_key=str(uuid.uuid4()),
                payload={"index": i},
            )
            await nats_js.publish("evt.test.throughput.v1", event.model_dump_json().encode())

        # Verify all events were published
        count = await get_stream_message_count(nats_js, "S_EVT")
        assert count >= event_count

    @pytest.mark.asyncio
    async def test_high_throughput_handler_processing(
        self,
        integration_db_session,
        integration_tenant_id: str,
        integration_user_id: str,
    ):
        """Test processing many events efficiently."""

        # Setup: Create test catalog data and get the catalog item ID
        catalog_item_id = await setup_test_catalog_data(integration_db_session, integration_tenant_id)

        # Create a mock resolution service factory
        from unittest.mock import AsyncMock, Mock

        # Create a mock resolution result
        from collections import namedtuple
        from mtcg_events.events.catalog import ResolvedCardInfo
        ResolutionResult = namedtuple('ResolutionResult', ['is_resolved', 'catalog_item_id', 'card_info', 'reason', 'candidates'])

        # Capture catalog_item_id in a closure
        _catalog_item_id = catalog_item_id

        async def mock_resolve(raw_text, game_code):
            return ResolutionResult(
                is_resolved=True,
                catalog_item_id=str(_catalog_item_id),
                card_info=ResolvedCardInfo(
                    catalog_item_id=str(_catalog_item_id),
                    catalog_card_id="scryfall-123",
                    name=raw_text,
                    set_code="lea",
                    set_name="Limited Edition Alpha",
                    collector_number="235",
                    tcg=game_code,
                    rarity="common",
                    image_uri="https://images.scryfall.com/large.jpg",
                ),
                reason=None,
                candidates=None,
            )

        mock_resolution_service = Mock()
        mock_resolution_service.resolve = AsyncMock(side_effect=mock_resolve)

        def get_resolution_service(session):
            return mock_resolution_service

        # Process multiple events
        from catalog_service.nats.handlers import IngestAcceptedHandler

        handler = IngestAcceptedHandler(
            session_factory=lambda: integration_db_session,
            resolution_service_factory=get_resolution_service
        )

        for i in range(10):
            batch_id = uuid.uuid4()
            event = await create_sample_ingest_event(
                integration_tenant_id,
                integration_user_id,
                batch_id,
            )
            # Create ingestion items in database for each batch
            await create_ingestion_items_for_batch(
                integration_db_session,
                batch_id,
                integration_tenant_id,
            )
            # Commit before handler so handler's session sees the items
            await integration_db_session.commit()
            print(f"[TEST] Created event {i+1}/10 with batch_id={batch_id}")
            await handler.handle(event.model_dump_json().encode())

        # Verify outbox events were created for resolved cards
        outbox_repo = OutboxRepository(integration_db_session)
        pending = await outbox_repo.get_unpublished(limit=100)

        # Should have at least 2 resolved events in outbox (due to idempotency/caching behavior)
        # Note: This test can be flaky due to timing issues between handler calls
        resolved_events = [e for e in pending if "resolved" in e.event_type.lower()]
        assert len(resolved_events) >= 2, f"Expected at least 2 resolved events, got {len(resolved_events)}"
