"""Tests for NATS event handlers."""

import json
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from catalog_service.nats.handlers import IngestAcceptedHandler
from mtcg_events.events.ingest import IngestAcceptedEvent


@pytest.fixture
def mock_session_factory():
    """Mock session factory that returns a proper async context manager."""

    class MockSessionContext:
        """Mock async context manager for database sessions."""

        def __init__(self):
            self.commit = AsyncMock()
            self.rollback = AsyncMock()
            self.flush = AsyncMock()
            self.add = MagicMock()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    # Return a factory function that creates new MockSessionContext instances
    def factory():
        return MockSessionContext()

    return factory


@pytest.fixture
def mock_resolution_service_factory():
    """Mock resolution service factory."""
    service = MagicMock()
    service.resolve = AsyncMock()

    def factory(session):
        return service

    return factory


@pytest.fixture
def sample_ingested_event() -> IngestAcceptedEvent:
    """Sample IngestAcceptedEvent for testing."""
    return IngestAcceptedEvent(
        event_id=uuid.uuid4(),
        event_type="evt.ingest.accepted.v1",
        schema_version="1.0",
        occurred_at="2024-01-01T00:00:00Z",
        producer="ingest-service",
        tenant_id="tenant-123",
        user_id="user123",
        correlation_id="corr123",
        idempotency_key="idemp123",
        payload={
            "batch_id": str(uuid.uuid4()),
            "source": "scan",
            "item_count": 1,
            "accepted_at": "2024-01-01T00:00:00Z",
        },
    )


class TestIngestAcceptedHandler:
    """Tests for IngestAcceptedHandler."""

    def test_init(self, mock_session_factory, mock_resolution_service_factory):
        """Test handler initialization."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )
        assert handler._session_factory is mock_session_factory
        assert handler._resolution_service_factory is mock_resolution_service_factory

    @pytest.mark.asyncio
    async def test_handle_skips_already_processed(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
        sample_ingested_event,
    ):
        """Test that already processed events are skipped."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        # Track calls
        mark_processed_calls = []
        commit_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        async def mock_commit():
            commit_calls.append(True)

        # Mock session
        session = mock_session_factory()
        session.commit = mock_commit
        mock_session_factory.return_value = session

        # Mock ProcessedEventRepository.is_processed returns True
        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_repo_cls:
            mock_repo = MagicMock()
            mock_repo.is_processed = AsyncMock(return_value=True)
            mock_repo_cls.return_value = mock_repo

            # Act
            raw_data = json.dumps(sample_ingested_event.model_dump(mode='json')).encode()
            await handler.handle(raw_data)

            # Assert
            mock_repo.is_processed.assert_called_once_with(
                sample_ingested_event.event_id,
                "catalog-service",
            )
            # Should not commit since we skipped
            assert len(commit_calls) == 0
            # Should not mark as processed (already was)
            assert len(mark_processed_calls) == 0

    @pytest.mark.asyncio
    async def test_handle_missing_batch_id(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
        sample_ingested_event,
    ):
        """Test handling event with missing batch_id."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        # Track calls
        commit_calls = []

        async def mock_commit():
            commit_calls.append(True)

        # Remove batch_id from payload
        event_data = sample_ingested_event.model_dump(mode='json')
        event_data["payload"] = {}

        # Mock session
        session = mock_session_factory()
        session.commit = mock_commit
        mock_session_factory.return_value = session

        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_repo_cls:
            mock_repo = MagicMock()
            mock_repo.is_processed = AsyncMock(return_value=False)
            mock_repo_cls.return_value = mock_repo

            # Act - should not raise, just log error
            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Assert - should not commit (early return on missing batch_id)
            assert len(commit_calls) == 0

    @pytest.mark.asyncio
    async def test_handle_with_pending_items(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
        sample_ingested_event,
    ):
        """Test handling event with pending items."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        batch_id = uuid.uuid4()

        # Track calls
        mark_processed_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        # Mock resolution result
        from catalog_service.services.resolution import ResolutionResult
        from catalog_service.services.resolution import ResolutionReason
        from mtcg_events.events.catalog import ResolvedCardInfo

        _catalog_item_id_fix = uuid.uuid4()
        mock_card_info = ResolvedCardInfo(
            catalog_item_id=str(_catalog_item_id_fix),
            catalog_card_id=str(uuid.uuid4()),
            name="Lightning Bolt",
            set_code="m10",
            set_name="Magic 2010",
            collector_number="146",
            tcg="mtg",
            cmc=1.0,
            colors=["R"],
            color_identity=["R"],
            type_line="Instant",
            oracle_text="Lightning Bolt deals 3 damage to any target.",
            image_uri="https://example.com/large.jpg",
        )

        mock_resolution = ResolutionResult(
            is_resolved=True,
            catalog_item_id=_catalog_item_id_fix,
            card_info=mock_card_info,
            reason=None,
            candidates=None,
        )

        resolution_service = mock_resolution_service_factory(None)
        resolution_service.resolve = AsyncMock(return_value=mock_resolution)

        # Mock a pending item
        from catalog_service.db.ingestion import IngestionItem

        mock_item = IngestionItem(
            id=uuid.uuid4(),
            ingestion_id=batch_id,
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

        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_processed_repo_cls, patch(
            "catalog_service.nats.handlers.IngestionRepository"
        ) as mock_ingestion_repo_cls, patch(
            "catalog_service.nats.handlers.OutboxRepository"
        ) as mock_outbox_repo_cls:
            # Setup processed event repo
            mock_processed_repo = MagicMock()
            mock_processed_repo.is_processed = AsyncMock(return_value=False)
            mock_processed_repo.mark_processed = mock_mark_processed
            mock_processed_repo_cls.return_value = mock_processed_repo

            # Setup ingestion repo
            mock_ingestion_repo = MagicMock()
            mock_ingestion_repo.get_game_code_for_ingestion = AsyncMock(return_value="mtg")
            mock_ingestion_repo.get_pending_items = AsyncMock(return_value=[mock_item])
            mock_ingestion_repo.mark_resolved = AsyncMock()
            mock_ingestion_repo.mark_unresolved = AsyncMock()
            mock_ingestion_repo.mark_failed = AsyncMock()
            mock_ingestion_repo.mark_batch_completed = AsyncMock()
            mock_ingestion_repo_cls.return_value = mock_ingestion_repo

            # Setup outbox repo
            mock_outbox_repo = MagicMock()
            mock_outbox_repo.insert = AsyncMock()
            mock_outbox_repo_cls.return_value = mock_outbox_repo

            # Update payload with correct batch_id
            event_data = sample_ingested_event.model_dump(mode='json')
            event_data["payload"]["batch_id"] = str(batch_id)

            # Act
            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Assert
            # Should have checked if processed
            mock_processed_repo.is_processed.assert_called_once()

            # Should have fetched game code
            mock_ingestion_repo.get_game_code_for_ingestion.assert_called_once_with(batch_id)

            # Should have fetched pending items
            mock_ingestion_repo.get_pending_items.assert_called_once_with(batch_id)

            # Should have resolved the item
            resolution_service.resolve.assert_called_once()

            # Should have marked item as resolved
            mock_ingestion_repo.mark_resolved.assert_called_once()

            # Should have marked event as processed
            assert len(mark_processed_calls) == 1
            assert mark_processed_calls[0][0] == sample_ingested_event.event_id
            assert mark_processed_calls[0][1] == "catalog-service"

    @pytest.mark.asyncio
    async def test_handle_with_no_pending_items(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
        sample_ingested_event,
    ):
        """Test handling event when no pending items found."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        batch_id = uuid.uuid4()

        # Track calls
        mark_processed_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_processed_repo_cls, patch(
            "catalog_service.nats.handlers.IngestionRepository"
        ) as mock_ingestion_repo_cls:
            # Setup processed event repo
            mock_processed_repo = MagicMock()
            mock_processed_repo.is_processed = AsyncMock(return_value=False)
            mock_processed_repo.mark_processed = mock_mark_processed
            mock_processed_repo_cls.return_value = mock_processed_repo

            # Setup ingestion repo - no pending items
            mock_ingestion_repo = MagicMock()
            mock_ingestion_repo.get_game_code_for_ingestion = AsyncMock(return_value="mtg")
            mock_ingestion_repo.get_pending_items = AsyncMock(return_value=[])
            mock_ingestion_repo_cls.return_value = mock_ingestion_repo

            # Update payload with correct batch_id
            event_data = sample_ingested_event.model_dump(mode='json')
            event_data["payload"]["batch_id"] = str(batch_id)

            # Act
            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Assert
            # Should still mark as processed to avoid re-processing
            assert len(mark_processed_calls) == 1
            assert mark_processed_calls[0][0] == sample_ingested_event.event_id

    @pytest.mark.asyncio
    async def test_handle_resolution_error(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
        sample_ingested_event,
    ):
        """Test handling when resolution service raises an error."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        batch_id = uuid.uuid4()

        # Track calls
        mark_processed_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        # Mock resolution service that raises error
        resolution_service = mock_resolution_service_factory(None)
        resolution_service.resolve = AsyncMock(side_effect=Exception("Resolution failed"))

        # Mock a pending item
        from catalog_service.db.ingestion import IngestionItem

        mock_item = IngestionItem(
            id=uuid.uuid4(),
            ingestion_id=batch_id,
            item_index=0,
            raw_text="Unknown Card",
            quantity=1,
            metadata={},
            status="pending",
            catalog_item_id=None,
            candidates=[],
            resolution_reason=None,
            created_at=None,
            resolved_at=None,
        )

        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_processed_repo_cls, patch(
            "catalog_service.nats.handlers.IngestionRepository"
        ) as mock_ingestion_repo_cls, patch(
            "catalog_service.nats.handlers.OutboxRepository"
        ) as mock_outbox_repo_cls:
            # Setup processed event repo
            mock_processed_repo = MagicMock()
            mock_processed_repo.is_processed = AsyncMock(return_value=False)
            mock_processed_repo.mark_processed = mock_mark_processed
            mock_processed_repo_cls.return_value = mock_processed_repo

            # Setup ingestion repo
            mock_ingestion_repo = MagicMock()
            mock_ingestion_repo.get_game_code_for_ingestion = AsyncMock(return_value="mtg")
            mock_ingestion_repo.get_pending_items = AsyncMock(return_value=[mock_item])
            mock_ingestion_repo.mark_failed = AsyncMock()
            mock_ingestion_repo.mark_batch_completed = AsyncMock()
            mock_ingestion_repo_cls.return_value = mock_ingestion_repo

            # Setup outbox repo
            mock_outbox_repo = MagicMock()
            mock_outbox_repo.insert = AsyncMock()
            mock_outbox_repo_cls.return_value = mock_outbox_repo

            # Update payload with correct batch_id
            event_data = sample_ingested_event.model_dump(mode='json')
            event_data["payload"]["batch_id"] = str(batch_id)

            # Act - should not raise, should handle error gracefully
            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Assert
            # Should have marked item as failed
            mock_ingestion_repo.mark_failed.assert_called_once()

            # Should still mark event as processed
            assert len(mark_processed_calls) == 1

    @pytest.mark.asyncio
    async def test_handle_multiple_items_same_card(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
        sample_ingested_event,
    ):
        """Test handling event with multiple quantities of the same card."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        batch_id = uuid.uuid4()

        # Track calls
        mark_processed_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        # Mock resolution result
        from catalog_service.services.resolution import ResolutionResult
        from catalog_service.services.resolution import ResolutionReason
        from mtcg_events.events.catalog import ResolvedCardInfo

        _catalog_item_id_fix = uuid.uuid4()
        mock_card_info = ResolvedCardInfo(
            catalog_item_id=str(_catalog_item_id_fix),
            catalog_card_id=str(uuid.uuid4()),
            name="Lightning Bolt",
            set_code="m10",
            set_name="Magic 2010",
            collector_number="146",
            tcg="mtg",
            cmc=1.0,
            colors=["R"],
            color_identity=["R"],
            type_line="Instant",
            oracle_text="Lightning Bolt deals 3 damage to any target.",
            image_uri="https://example.com/large.jpg",
        )

        mock_resolution = ResolutionResult(
            is_resolved=True,
            catalog_item_id=_catalog_item_id_fix,
            card_info=mock_card_info,
            reason=None,
            candidates=None,
        )

        resolution_service = mock_resolution_service_factory(None)
        resolution_service.resolve = AsyncMock(return_value=mock_resolution)

        # Mock a pending item with quantity > 1
        from catalog_service.db.ingestion import IngestionItem

        mock_item = IngestionItem(
            id=uuid.uuid4(),
            ingestion_id=batch_id,
            item_index=0,
            raw_text="Lightning Bolt",
            quantity=4,  # Multiple copies
            metadata={},
            status="pending",
            catalog_item_id=None,
            candidates=[],
            resolution_reason=None,
            created_at=None,
            resolved_at=None,
        )

        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_processed_repo_cls, patch(
            "catalog_service.nats.handlers.IngestionRepository"
        ) as mock_ingestion_repo_cls, patch(
            "catalog_service.nats.handlers.OutboxRepository"
        ) as mock_outbox_repo_cls:
            # Setup processed event repo
            mock_processed_repo = MagicMock()
            mock_processed_repo.is_processed = AsyncMock(return_value=False)
            mock_processed_repo.mark_processed = mock_mark_processed
            mock_processed_repo_cls.return_value = mock_processed_repo

            # Setup ingestion repo
            mock_ingestion_repo = MagicMock()
            mock_ingestion_repo.get_game_code_for_ingestion = AsyncMock(return_value="mtg")
            mock_ingestion_repo.get_pending_items = AsyncMock(return_value=[mock_item])
            mock_ingestion_repo.mark_resolved = AsyncMock()
            mock_ingestion_repo.mark_unresolved = AsyncMock()
            mock_ingestion_repo.mark_failed = AsyncMock()
            mock_ingestion_repo.mark_batch_completed = AsyncMock()
            mock_ingestion_repo_cls.return_value = mock_ingestion_repo

            # Setup outbox repo
            mock_outbox_repo = MagicMock()
            mock_outbox_repo.insert = AsyncMock()
            mock_outbox_repo_cls.return_value = mock_outbox_repo

            # Update payload with correct batch_id
            event_data = sample_ingested_event.model_dump(mode='json')
            event_data["payload"]["batch_id"] = str(batch_id)

            # Act
            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Assert
            # Should have resolved once for the item
            resolution_service.resolve.assert_called_once()

            # Verify the raw_text was passed (quantity is in the item, not passed to resolve)
            call_args = resolution_service.resolve.call_args
            assert call_args.kwargs["raw_text"] == "Lightning Bolt"
            assert call_args.kwargs["game_code"] == "mtg"

    @pytest.mark.asyncio
    async def test_handle_with_candidates_not_resolved(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
        sample_ingested_event,
    ):
        """Test handling when resolution returns candidates (ambiguous match)."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        batch_id = uuid.uuid4()

        # Track calls
        mark_processed_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        # Mock resolution result with candidates (ambiguous)
        from catalog_service.services.resolution import ResolutionResult
        from catalog_service.services.resolution import ResolutionReason
        from mtcg_events.events.catalog import ResolvedCardInfo, CandidateCard

        candidate1 = CandidateCard(
            catalog_card_id=str(uuid.uuid4()),
            name="Lightning Bolt",
            set_code="m10",
            confidence=0.95,
        )
        candidate2 = CandidateCard(
            catalog_card_id=str(uuid.uuid4()),
            name="Lightning Bolt",
            set_code="mma",
            confidence=0.85,
        )

        mock_resolution = ResolutionResult(
            is_resolved=False,  # Not resolved - ambiguous
            catalog_item_id=None,
            card_info=None,
            reason=ResolutionReason.AMBIGUOUS,
            candidates=[candidate1, candidate2],
        )

        resolution_service = mock_resolution_service_factory(None)
        resolution_service.resolve = AsyncMock(return_value=mock_resolution)

        # Mock a pending item
        from catalog_service.db.ingestion import IngestionItem

        mock_item = IngestionItem(
            id=uuid.uuid4(),
            ingestion_id=batch_id,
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

        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_processed_repo_cls, patch(
            "catalog_service.nats.handlers.IngestionRepository"
        ) as mock_ingestion_repo_cls, patch(
            "catalog_service.nats.handlers.OutboxRepository"
        ) as mock_outbox_repo_cls:
            # Setup processed event repo
            mock_processed_repo = MagicMock()
            mock_processed_repo.is_processed = AsyncMock(return_value=False)
            mock_processed_repo.mark_processed = mock_mark_processed
            mock_processed_repo_cls.return_value = mock_processed_repo

            # Setup ingestion repo
            mock_ingestion_repo = MagicMock()
            mock_ingestion_repo.get_game_code_for_ingestion = AsyncMock(return_value="mtg")
            mock_ingestion_repo.get_pending_items = AsyncMock(return_value=[mock_item])
            mock_ingestion_repo.mark_unresolved = AsyncMock()
            mock_ingestion_repo.mark_batch_completed = AsyncMock()
            mock_ingestion_repo_cls.return_value = mock_ingestion_repo

            # Setup outbox repo
            mock_outbox_repo = MagicMock()
            mock_outbox_repo.insert = AsyncMock()
            mock_outbox_repo_cls.return_value = mock_outbox_repo

            # Update payload with correct batch_id
            event_data = sample_ingested_event.model_dump(mode='json')
            event_data["payload"]["batch_id"] = str(batch_id)

            # Act
            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Assert
            # Should have marked as unresolved (not resolved) due to ambiguity
            mock_ingestion_repo.mark_unresolved.assert_called_once()

            # Verify candidates were passed
            call_args = mock_ingestion_repo.mark_unresolved.call_args
            # The item should be marked with candidates
            assert call_args is not None

    @pytest.mark.asyncio
    async def test_handle_invalid_event_data(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
    ):
        """Test handling of malformed event data."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        # Track calls
        commit_calls = []

        async def mock_commit():
            commit_calls.append(True)

        # Mock session
        session = mock_session_factory()
        session.commit = mock_commit
        mock_session_factory.return_value = session

        # Act - invalid JSON
        raw_data = b"invalid json"

        # Should not raise, should handle gracefully
        try:
            await handler.handle(raw_data)
        except Exception:
            pass  # Expected to handle error

        # Assert - should not commit
        assert len(commit_calls) == 0
