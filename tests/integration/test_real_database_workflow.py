"""Integration tests for real database workflows in Catalog Service.

These tests use a real PostgreSQL database to verify that the
complete card resolution workflow works correctly end-to-end.
"""

import uuid
from datetime import date

import pytest
from sqlalchemy import select, text

from catalog_service.db.models import CatalogItem, Game
from catalog_service.db.repository import CatalogRepository

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_catalog_item_crud_workflow(
    integration_db_session,
    integration_tenant_id: str,
    integration_user_id: str,
    integration_cleanup_sample_data,
):
    """Test CRUD operations on catalog items through the repository."""
    # Get or create MTG game
    result = await integration_db_session.execute(
        select(Game).where(Game.code == "mtg")
    )
    game_row = result.scalar_one_or_none()

    if game_row:
        game_id = game_row.id
    else:
        # Create game if it doesn't exist
        new_game = Game(code="mtg", name="Magic: The Gathering", is_active=True)
        integration_db_session.add(new_game)
        await integration_db_session.flush()
        game_id = new_game.id

    # Create a catalog item directly (bypassing repository for test)
    catalog_item_id = uuid.uuid4()
    item = CatalogItem(
        id=catalog_item_id,
        game_id=game_id,
        canonical_name="Test Card",
        set_code="TST",
        collector_number="001",
        rarity="common",
        type_line="Creature",
        oracle_text="Test text",
        mana_cost="{2}{W}",
        cmc=3.0,
        image_uri="https://example.com/image.jpg",
        released_at=date(2024, 1, 1),  # Use date object, not string
        is_reprint=False,
        is_digital=False,
    )
    integration_db_session.add(item)
    await integration_db_session.commit()

    # Read the item back
    repo = CatalogRepository(integration_db_session)
    retrieved = await repo.get_by_id(catalog_item_id)

    assert retrieved is not None
    assert retrieved.canonical_name == "Test Card"
    assert retrieved.set_code == "TST"

    # Search for the item
    results = await repo.search_by_name(game_id, "Test Card", limit=10)
    assert len(results) >= 1
    found = any(r.id == catalog_item_id for r in results)
    assert found is True

    # Cleanup: delete the test item
    await integration_db_session.execute(
        text("DELETE FROM catalog_item WHERE id = :id"),
        {"id": catalog_item_id},
    )
    await integration_db_session.commit()


@pytest.mark.asyncio
async def test_outbox_pattern_workflow(
    integration_db_session,
    integration_tenant_id: str,
    integration_user_id: str,
    integration_cleanup_sample_data,
):
    """Test that outbox pattern works correctly for event publishing."""
    from datetime import UTC, datetime

    from mtcg_events.envelope import EventEnvelope

    from catalog_service.db.outbox import OutboxRepository

    # Create a test event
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
        payload={
            "batch_id": str(uuid.uuid4()),
            "item_index": 0,
            "raw_text": "Test Card",
            "quantity": 1,
            "card": {
                "catalog_card_id": "test-123",
                "name": "Test Card",
                "set_code": "TST",
                "set_name": "Test Set",
                "collector_number": "001",
                "tcg": "mtg",
                "rarity": "common",
                "image_uri": "https://example.com/image.jpg",
            },
            "resolved_at": datetime.now(UTC).isoformat(),
        },
    )

    # Insert into outbox
    outbox_repo = OutboxRepository(integration_db_session)
    await outbox_repo.insert(event)
    await integration_db_session.commit()

    # Retrieve unpublished events
    unpublished = await outbox_repo.get_unpublished(limit=10)

    # Should have at least our event
    assert len(unpublished) >= 1

    # Find our event
    our_event = next((e for e in unpublished if str(e.event_id) == str(event.event_id)), None)
    assert our_event is not None
    assert our_event.event_type == "evt.catalog.resolved.v1"

    # Mark as published
    await outbox_repo.mark_published(our_event.id)
    await integration_db_session.commit()

    # Verify it's no longer unpublished
    unpublished_after = await outbox_repo.get_unpublished(limit=10)
    our_event_after = next((e for e in unpublished_after if str(e.event_id) == str(event.event_id)), None)
    assert our_event_after is None


@pytest.mark.asyncio
async def test_processed_event_idempotency(
    integration_db_session,
    integration_tenant_id: str,
    integration_cleanup_sample_data,
):
    """Test that processed event tracking ensures idempotency."""
    from mtcg_nats_common import ProcessedEventRepository

    repo = ProcessedEventRepository(integration_db_session, "catalog")

    event_id = str(uuid.uuid4())
    consumer_name = "test-consumer"

    # First check - not processed
    is_processed = await repo.is_processed(event_id, consumer_name)
    assert is_processed is False

    # Mark as processed
    await repo.mark_processed(event_id, consumer_name)
    await integration_db_session.commit()

    # Second check - processed
    is_processed = await repo.is_processed(event_id, consumer_name)
    assert is_processed is True

    # Try to mark again (should not error due to ON CONFLICT)
    await repo.mark_processed(event_id, consumer_name)
    await integration_db_session.commit()

    # Still processed
    is_processed = await repo.is_processed(event_id, consumer_name)
    assert is_processed is True

    # Cleanup
    await integration_db_session.execute(
        text("""
            DELETE FROM processed_event_unified
            WHERE event_id = :eid AND consumer_name = :cname
        """),
        {"eid": event_id, "cname": consumer_name},
    )
    await integration_db_session.commit()


@pytest.mark.asyncio
async def test_outbox_retry_mechanism(
    integration_db_session,
    integration_tenant_id: str,
    integration_user_id: str,
    integration_cleanup_sample_data,
):
    """Test that failed publishes are retried and marked correctly."""
    from datetime import UTC, datetime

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
        payload={"test": "data"},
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

    # Simulate publish failure
    await outbox_repo.increment_retry(outbox_id, "Test error")
    await integration_db_session.commit()

    # Verify retry count increased
    result = await integration_db_session.execute(
        text("""
            SELECT retry_count, last_error FROM outbox_event_unified
            WHERE id = :oid
        """),
        {"oid": outbox_id},
    )
    retry_count, last_error = result.first()
    assert retry_count == 1
    assert last_error == "Test error"

    # Test moving to poison after max retries
    for _ in range(5):
        await outbox_repo.increment_retry(outbox_id, "Max retries test")
        await integration_db_session.commit()

    result = await integration_db_session.execute(
        text("""
            SELECT retry_count FROM outbox_event_unified
            WHERE id = :oid
        """),
        {"oid": outbox_id},
    )
    retry_count = result.scalar()
    assert retry_count >= 5

    # Move to poison
    moved = await outbox_repo.move_to_poison(limit=10)
    assert moved >= 1

    # Verify event is now in poison table
    poison_result = await integration_db_session.execute(
        text("""
            SELECT COUNT(*) FROM outbox_poison_unified
            WHERE event_id = :eid
        """),
        {"eid": str(event_id)},
    )
    poison_row = poison_result.first()
    assert poison_row is not None
    assert poison_row[0] >= 1

    # Cleanup poison
    await integration_db_session.execute(
        text("DELETE FROM outbox_poison_unified WHERE event_id = :eid"),
        {"eid": str(event_id)},
    )
    await integration_db_session.commit()


@pytest.mark.asyncio
async def test_game_and_catalog_relationship(
    integration_db_session,
    integration_cleanup_sample_data,
):
    """Test the relationship between games and catalog items."""
    from sqlalchemy import select

    # Get MTG game
    result = await integration_db_session.execute(
        select(Game).where(Game.code == "mtg")
    )
    game = result.scalar_one_or_none()

    if not game:
        # Create test game
        game = Game(code="test", name="Test Game", is_active=True)
        integration_db_session.add(game)
        await integration_db_session.flush()

    # Search for cards in this game
    repo = CatalogRepository(integration_db_session)
    results = await repo.search_by_name(game.id, "Lightning", limit=10)

    # May have results if catalog was imported
    assert isinstance(results, list)
    for item in results:
        assert item.game_id == game.id


@pytest.mark.asyncio
async def test_multiple_outbox_events_isolation(
    integration_db_session,
    integration_tenant_id: str,
    integration_user_id: str,
    integration_cleanup_sample_data,
):
    """Test that outbox events are properly isolated by service_name."""
    from datetime import UTC, datetime

    from mtcg_events.envelope import EventEnvelope

    from catalog_service.db.outbox import OutboxRepository

    # Create events for catalog service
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
            payload={"test": f"data-{i}"},
        )
        catalog_events.append(event)

    outbox_repo = OutboxRepository(integration_db_session)
    for event in catalog_events:
        await outbox_repo.insert(event)
    await integration_db_session.commit()

    # Retrieve unpublished events for catalog service
    unpublished = await outbox_repo.get_unpublished(limit=10)

    # Should have our catalog events
    catalog_unpublished = [
        e for e in unpublished
        if e.service_name == "catalog" and e.event_type == "evt.catalog.resolved.v1"
    ]
    assert len(catalog_unpublished) >= 3

    # Verify all our events are there
    our_event_ids = {str(e.event_id) for e in catalog_events}
    found_event_ids = {str(e.event_id) for e in catalog_unpublished}
    assert our_event_ids.issubset(found_event_ids)
