"""Pytest fixtures for Catalog Service tests."""

import asyncio
import os
import uuid
from collections.abc import AsyncGenerator, Generator
from datetime import date
from typing import AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from nats.aio.client import Client as NATSClient
from nats.js import JetStreamContext
from sqlalchemy.pool import NullPool
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker
from sqlalchemy import text

from catalog_service.adapters.base import CatalogCardData
from catalog_service.db.models import Base, Game, CatalogItem

# Test NATS URL (isolated test NATS on port 4223)
TEST_NATS_URL = os.environ.get("TEST_NATS_URL", "__REDACTADO_NATS_USER_PASS__//localhost:4223")


# Sample card data for testing
@pytest.fixture
def sample_scryfall_card() -> dict:
    """Sample Scryfall API response for a card."""
    return {
        "id": "f0e8a0d7-4c47-4c3e-8c1e-1c5a5a5a5a5a",
        "oracle_id": "0e8a0d7f-4c47-4c3e-8c1e-1c5a5a5a5a5a",
        "name": "Lightning Bolt",
        "set": "m10",
        "set_name": "Magic 2010",
        "collector_number": "146",
        "rarity": "common",
        "type_line": "Instant",
        "oracle_text": "Lightning Bolt deals 3 damage to any target.",
        "mana_cost": "{R}",
        "cmc": 1.0,
        "colors": ["R"],
        "color_identity": ["R"],
        "keywords": [],
        "layout": "normal",
        "released_at": "2009-07-17",
        "reprint": False,
        "digital": False,
        "image_uris": {
            "small": "https://example.com/small.jpg",
            "normal": "https://example.com/normal.jpg",
            "large": "https://example.com/large.jpg",
        },
        "prices": {"usd": "1.50"},
        "artist": "Christopher Moeller",
    }


@pytest.fixture
def sample_double_faced_card() -> dict:
    """Sample Scryfall API response for a double-faced card."""
    return {
        "id": "a1b2c3d4-5e6f-7890-abcd-ef1234567890",
        "oracle_id": "11111111-2222-3333-4444-555555555555",
        "name": "Delver of Secrets // Insectile Aberration",
        "set": "isd",
        "set_name": "Innistrad",
        "collector_number": "51",
        "rarity": "common",
        "layout": "transform",
        "cmc": 1.0,
        "colors": ["U"],
        "color_identity": ["U"],
        "keywords": ["Transform"],
        "released_at": "2011-09-30",
        "reprint": False,
        "digital": False,
        "card_faces": [
            {
                "name": "Delver of Secrets",
                "type_line": "Creature — Human Wizard",
                "oracle_text": "At the beginning of your upkeep, look at the top card of your library. You may reveal that card. If an instant or sorcery card is revealed this way, transform Delver of Secrets.",
                "mana_cost": "{U}",
                "oracle_id": "face-oracle-1",
                "image_uris": {
                    "small": "https://example.com/delver_small.jpg",
                    "normal": "https://example.com/delver_normal.jpg",
                    "large": "https://example.com/delver_large.jpg",
                },
            },
            {
                "name": "Insectile Aberration",
                "type_line": "Creature — Human Insect",
                "oracle_text": "Flying",
                "mana_cost": "",
                "oracle_id": "face-oracle-2",
                "image_uris": {
                    "small": "https://example.com/aberration_small.jpg",
                    "normal": "https://example.com/aberration_normal.jpg",
                    "large": "https://example.com/aberration_large.jpg",
                },
            },
        ],
    }


@pytest.fixture
def sample_catalog_card_data() -> CatalogCardData:
    """Sample normalized card data."""
    return CatalogCardData(
        game_id="mtg",
        canonical_name="Lightning Bolt",
        set_code="m10",
        collector_number="146",
        rarity="common",
        type_line="Instant",
        oracle_text="Lightning Bolt deals 3 damage to any target.",
        mana_cost="{R}",
        cmc=1.0,
        image_uri="https://example.com/large.jpg",
        image_uri_small="https://example.com/small.jpg",
        released_at="2009-07-17",
        is_reprint=False,
        is_digital=False,
        attributes={
            "colors": ["R"],
            "color_identity": ["R"],
            "layout": "normal",
        },
        external_ids={
            "scryfall": "f0e8a0d7-4c47-4c3e-8c1e-1c5a5a5a5a5a",
            "scryfall_oracle": "0e8a0d7f-4c47-4c3e-8c1e-1c5a5a5a5a5a",
        },
    )


@pytest.fixture
def mock_scryfall_client() -> MagicMock:
    """Mock ScryfallClient for unit tests."""
    client = MagicMock()
    client.get_bulk_data_types = AsyncMock(return_value={
        "data": [
            {
                "type": "default_cards",
                "download_uri": "https://example.com/bulk.json",
            }
        ]
    })
    client.download_bulk_data = AsyncMock(return_value=[])
    client.search_cards = AsyncMock(return_value=[])
    client.close = AsyncMock()
    return client


@pytest.fixture
def sample_game_id() -> uuid.UUID:
    """Sample game UUID for testing."""
    return uuid.UUID("12345678-1234-1234-1234-123456789012")


@pytest.fixture
def sample_tenant_id() -> uuid.UUID:
    """Sample tenant UUID for testing."""
    return uuid.UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")


@pytest.fixture
def mock_db_session() -> MagicMock:
    """Mock database session for unit tests."""
    session = MagicMock(spec=AsyncSession)
    session.execute = AsyncMock()
    session.add = MagicMock()
    session.flush = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    return session


@pytest.fixture(autouse=True)
async def cleanup_asyncio_tasks():
    """Ensure all async tasks and external resources are cleaned up after each test.

    This prevents memory leaks and hanging tasks from affecting subsequent tests.
    """
    # Get current task count before test
    before_tasks = set(asyncio.all_tasks())

    yield

    # Cleanup after test - cancel any lingering tasks
    current_task = asyncio.current_task()
    all_tasks = asyncio.all_tasks()

    # Find tasks that weren't present before the test (excluding current task)
    new_tasks = [t for t in all_tasks if t != current_task and t not in before_tasks]

    if new_tasks:
        # Cancel all new tasks
        for task in new_tasks:
            task.cancel()

        # Wait for all cancellations to process with timeout
        try:
            results = await asyncio.wait_for(
                asyncio.gather(*new_tasks, return_exceptions=True),
                timeout=5.0
            )
            # Check for unexpected exceptions (not CancelledError)
            for result in results:
                if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                    pytest.fail(f"Task raised exception during cleanup: {result}")
        except asyncio.TimeoutError:
            # If timeout, some tasks didn't cancel properly - report them
            task_info = []
            for t in new_tasks:
                if not t.done():
                    task_info.append(f"{t.get_name()} (done={t.done()}, cancelled={t.cancelled()})")
            pytest.fail(f"Timeout waiting for tasks to cancel: {task_info}")

    # Close NATS connections if they exist
    try:
        from catalog_service.nats.client import _nats_service, close_nats_service
        if _nats_service is not None:
            await close_nats_service()
    except ImportError:
        # NATS module not available in some test contexts
        pass
    except Exception as e:
        pytest.fail(f"Failed to close NATS service during cleanup: {e}")

    # Verify no tasks remain (except current)
    final_tasks = [t for t in asyncio.all_tasks() if t != asyncio.current_task()]
    if final_tasks:
        task_names = [getattr(t, "get_name", lambda: str(t))() for t in final_tasks]
        pytest.fail(f"Tasks remain after cleanup: {task_names}")


# ================================================================================
# Integration Test Fixtures
# ================================================================================

@pytest.fixture
def integration_tenant_id() -> str:
    """Generate a unique integration test tenant ID."""
    return str(uuid.uuid4())


@pytest.fixture
def integration_user_id() -> str:
    """Generate a unique integration test user ID."""
    return f"integration-user-{uuid.uuid4()}"


@pytest.fixture
def integration_batch_id() -> uuid.UUID:
    """Generate a unique integration test batch ID."""
    return uuid.uuid4()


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


# ================================================================================
# Shared Unit Test Fixtures
# ================================================================================

@pytest.fixture
def mock_session_factory():
    """Factory de sesión async context manager compartida.

    Reemplaza las definiciones locales idénticas en test_nats_handler.py
    y test_dlq_consumer.py.
    """

    class MockSessionContext:
        """Mock async context manager para sessions de DB."""

        def __init__(self):
            self.commit = AsyncMock()
            self.rollback = AsyncMock()
            self.flush = AsyncMock()
            self.add = MagicMock()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    def factory():
        return MockSessionContext()

    return factory


@pytest.fixture
def sample_ingestion_item():
    """IngestionItem de prueba con valores por defecto.

    Evita la construcción inline repetida en test_nats_handler.py.
    """
    from catalog_service.db.ingestion import IngestionItem

    return IngestionItem(
        id=uuid.uuid4(),
        ingestion_id=uuid.uuid4(),
        item_index=0,
        raw_text="Lightning Bolt",
        quantity=1,
        metadata={},
        status="pending",
        catalog_item_id=None,
        candidates=[],
        resolution_reason=None,
        created_at=None,
        resolved_at=None,
    )


@pytest.fixture
def sample_resolved_result():
    """ResolutionResult resuelto con ResolvedCardInfo completo.

    Evita la construcción inline repetida en test_nats_handler.py.
    """
    from catalog_service.services.resolution import ResolutionResult
    from mtcg_events.events.catalog import ResolvedCardInfo

    item_id = uuid.uuid4()
    return ResolutionResult(
        is_resolved=True,
        catalog_item_id=item_id,
        card_info=ResolvedCardInfo(
            catalog_item_id=str(item_id),
            catalog_card_id=str(uuid.uuid4()),
            name="Lightning Bolt",
            set_code="m10",
            set_name="Magic 2010",
            collector_number="146",
            tcg="mtg",
            rarity="common",
            image_uri="https://example.com/large.jpg",
        ),
        reason=None,
        candidates=None,
    )


@pytest.fixture
def sample_unresolved_result():
    """ResolutionResult ambiguo con candidatos.

    Para tests de resolución parcial/ambigua.
    """
    from catalog_service.services.resolution import ResolutionResult
    from mtcg_events.types import ResolutionReason
    from mtcg_events.events.catalog import CandidateCard

    return ResolutionResult(
        is_resolved=False,
        reason=ResolutionReason.AMBIGUOUS,
        candidates=[
            CandidateCard(
                catalog_card_id=str(uuid.uuid4()),
                name="Lightning Bolt",
                set_code="m10",
                confidence=0.95,
            ),
            CandidateCard(
                catalog_card_id=str(uuid.uuid4()),
                name="Lightning Bolt",
                set_code="mma",
                confidence=0.85,
            ),
        ],
    )
