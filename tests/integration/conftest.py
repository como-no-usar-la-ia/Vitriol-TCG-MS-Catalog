"""Pytest fixtures for Catalog Service integration tests.

These fixtures use a real PostgreSQL database for integration testing.
"""

import asyncio
import os
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime

import pytest
import pytest_asyncio
from nats.aio.client import Client as NATSClient
from nats.js import JetStreamContext
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from catalog_service.config import Settings
from catalog_service.db.models import Base


# Integration test database URL (can be overridden via env var)
TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql+asyncpg://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg"
)
TEST_NATS_URL = os.environ.get("TEST_NATS_URL", "__REDACTADO_NATS_USER_PASS__//mtcg:__REDACTADO_NATS_PASSWORD__@localhost:4222")


@pytest.fixture(scope="session")
def event_loop() -> asyncio.AbstractEventLoop:
    """Create event loop for async tests."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="session")
async def integration_engine():
    """Create database engine for integration tests.

    Uses real PostgreSQL database. Tests should be isolated by using
    different tenant_id/user_id combinations.
    """
    # Use postgresql+asyncpg driver directly instead of relying on URL prefix
    # This avoids the psycopg2 vs psycopg conflict in asyncpg 0.29.0
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.ext.asyncio import AsyncEngine
    import sqlalchemy
    from sqlalchemy.dialects.postgresql import asyncpg

    # Get the base URL without the driver prefix
    base_url = TEST_DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://")
    base_url = base_url.replace("postgresql://", "postgresql+asyncpg://")

    # Create async engine with explicit driver
    engine: AsyncEngine = create_async_engine(
        base_url,
        echo=False,
        poolclass=NullPool,  # Don't maintain connections between tests
    )

    # Ensure all tables exist
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    yield engine

    # Don't drop tables - this is shared with other tests
    await engine.dispose()


@pytest_asyncio.fixture()
async def integration_db_session(
    integration_engine,
) -> AsyncGenerator[AsyncSession, None]:
    """Create database session for integration tests.

    Note: This doesn't clean up data between tests. Integration tests
    should use unique identifiers (tenant_id, user_id) to isolate their data.
    """
    async_session = async_sessionmaker(
        integration_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async with async_session() as session:
        yield session
        # Rollback but don't delete - tests are responsible for cleanup
        await session.rollback()


@pytest.fixture
def integration_tenant_id() -> str:
    """Unique tenant ID for integration test isolation."""
    return str(uuid.uuid4())


@pytest.fixture
def integration_user_id() -> str:
    """Unique user ID for integration test isolation."""
    return f"integration-user-{uuid.uuid4()}"


@pytest.fixture
def integration_batch_id() -> uuid.UUID:
    """Unique batch ID for integration tests."""
    return uuid.uuid4()


@pytest.fixture
def sample_ingest_event_data(
    integration_tenant_id: str,
    integration_user_id: str,
    integration_batch_id: uuid.UUID,
) -> dict:
    """Sample ingest accepted event data for integration tests."""
    return {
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
            "batch_id": str(integration_batch_id),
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


@pytest_asyncio.fixture()
async def integration_cleanup_sample_data(
    integration_db_session: AsyncSession,
    integration_tenant_id: str,
    integration_user_id: str,
):
    """Cleanup any data created during integration test.

    This fixture runs BEFORE each test (setup) to clean up any leftover
    data from previous tests, ensuring proper isolation.
    """
    # Cleanup data from PREVIOUS tests (setup phase)
    # The outbox relay processes events and marks them as published,
    # so we need to clean ALL catalog service events before each test
    # to ensure tests start with a clean state
    # Delete in correct order (respecting FKs)
    # Clean poison table for catalog service
    await integration_db_session.execute(
        text("DELETE FROM outbox_poison_unified WHERE service_name = 'catalog'"),
    )
    # Clean processed events for catalog service
    await integration_db_session.execute(
        text("DELETE FROM processed_event_unified WHERE service_name = 'catalog'"),
    )
    # Clean outbox events by service_name (not just tenant_id)
    # The outbox relay processes events from all tenants and marks them as published,
    # so we need to clean ALL catalog service events between tests for proper isolation
    await integration_db_session.execute(
        text("DELETE FROM outbox_event_unified WHERE service_name = 'catalog'"),
    )
    # Clean catalog tables (respect FK order)
    # Delete ingestion items that reference our test catalog_item (any tenant)
    await integration_db_session.execute(
        text("""
            DELETE FROM ingestion_item
            WHERE catalog_item_id IN (
                SELECT id FROM catalog_item WHERE set_code = 'LEA' AND collector_number = '235'
            )
        """),
    )
    # Delete ingestion items by tenant_id (remaining)
    await integration_db_session.execute(
        text("DELETE FROM ingestion_item WHERE ingestion_id IN (SELECT id FROM ingestion WHERE tenant_id = :t)"),
        {"t": integration_tenant_id},
    )
    await integration_db_session.execute(
        text("DELETE FROM ingestion WHERE tenant_id = :t"),
        {"t": integration_tenant_id},
    )
    # Delete catalog items created for tests
    await integration_db_session.execute(
        text("DELETE FROM catalog_item WHERE set_code = 'LEA' AND collector_number = '235'"),
    )
    # Note: Do NOT delete the 'mtg' game - it's shared seed data referenced by
    # ingestion records from other tests/tenants via FK ingestion_game_id_fkey
    await integration_db_session.commit()

    yield
    # Note: Only clean unified tables (catalog uses outbox_event_unified, etc.)
    # Individual catalog tables (catalog_item, game, etc.) are cleaned by tests themselves

    # Delete in correct order (respecting FKs)
    # Clean poison table for catalog service
    await integration_db_session.execute(
        text("DELETE FROM outbox_poison_unified WHERE service_name = 'catalog'"),
    )
    # Clean processed events for catalog service
    await integration_db_session.execute(
        text("DELETE FROM processed_event_unified WHERE service_name = 'catalog'"),
    )
    # Clean catalog tables (respect FK order)
    # Delete ingestion items that reference our test catalog_item (any tenant)
    await integration_db_session.execute(
        text("""
            DELETE FROM ingestion_item
            WHERE catalog_item_id IN (
                SELECT id FROM catalog_item WHERE set_code = 'LEA' AND collector_number = '235'
            )
        """),
    )
    # Delete ingestion items by tenant_id (remaining)
    await integration_db_session.execute(
        text("DELETE FROM ingestion_item WHERE ingestion_id IN (SELECT id FROM ingestion WHERE tenant_id = :t)"),
        {"t": integration_tenant_id},
    )
    await integration_db_session.execute(
        text("DELETE FROM ingestion WHERE tenant_id = :t"),
        {"t": integration_tenant_id},
    )
    # Delete catalog items created for tests
    await integration_db_session.execute(
        text("DELETE FROM catalog_item WHERE set_code = 'LEA' AND collector_number = '235'"),
    )
    # Note: Do NOT delete the 'mtg' game - it's shared seed data referenced by
    # ingestion records from other tests/tenants via FK ingestion_game_id_fkey
    # Clean outbox events by service_name (not just tenant_id)
    # The outbox relay processes events from all tenants and marks them as published,
    # so we need to clean ALL catalog service events between tests for proper isolation
    await integration_db_session.execute(
        text("DELETE FROM outbox_event_unified WHERE service_name = 'catalog'"),
    )
    await integration_db_session.commit()


# ================================================================================
# NATS Integration Fixtures
# ================================================================================

@pytest_asyncio.fixture(scope="session")
async def verify_nats():
    """Verify NATS is running before starting integration tests."""
    try:
        nc = NATSClient()
        await nc.connect(servers=[TEST_NATS_URL], connect_timeout=2)
        await nc.close()
    except Exception as e:
        pytest.skip(f"NATS not available: {e}")


@pytest_asyncio.fixture(scope="session")
async def nats_streams(verify_nats):
    """Ensure NATS streams are created."""
    nc = NATSClient()
    await nc.connect(servers=[TEST_NATS_URL])
    js = nc.jetstream()

    # Create S_EVT stream if not exists
    try:
        await js.add_stream(name="S_EVT", subjects=["evt.>"], retention="limits")
    except Exception:
        pass

    # Create S_CMD stream if not exists
    try:
        await js.add_stream(name="S_CMD", subjects=["cmd.>"], retention="work")
    except Exception:
        pass

    # Create S_DLQ stream if not exists
    try:
        await js.add_stream(name="S_DLQ", subjects=["dlq.>"], retention="limits")
    except Exception:
        pass

    await nc.close()


@pytest_asyncio.fixture(scope="function")
async def nats_client(nats_streams):
    """Create NATS client for each test."""
    nc = NATSClient()
    await nc.connect(servers=[TEST_NATS_URL])
    yield nc
    await nc.close()


@pytest_asyncio.fixture(scope="function")
async def nats_js(nats_client):
    """Get JetStream context."""
    yield nats_client.jetstream()


@pytest_asyncio.fixture(scope="function")
async def clean_streams(nats_js, integration_tenant_id):
    """Clean up test data after each test."""
    from mtcg_common_tests import purge_stream

    yield

    # Purge test messages from streams
    try:
        await purge_stream(nats_js, "S_EVT")
        await purge_stream(nats_js, "S_CMD")
        await purge_stream(nats_js, "S_DLQ")
    except Exception:
        pass
