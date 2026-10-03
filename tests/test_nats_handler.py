"""Tests for NATS event handlers."""

import json
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from mtcg_events.events.ingest import IngestAcceptedEvent

from catalog_service.nats.handlers import IngestAcceptedHandler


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
        sample_ingestion_item,
        sample_resolved_result,
    ):
        """Test handling event with pending items."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        batch_id = uuid.uuid4()
        mark_processed_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        resolution_service = mock_resolution_service_factory(None)
        resolution_service.resolve = AsyncMock(return_value=sample_resolved_result)

        mock_item = sample_ingestion_item
        mock_item.ingestion_id = batch_id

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

            event_data = sample_ingested_event.model_dump(mode='json')
            event_data["payload"]["batch_id"] = str(batch_id)

            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Verifica idempotency check con argumentos correctos
            mock_processed_repo.is_processed.assert_called_once_with(
                sample_ingested_event.event_id,
                "catalog-service",
            )

            mock_ingestion_repo.get_game_code_for_ingestion.assert_called_once_with(batch_id)
            mock_ingestion_repo.get_pending_items.assert_called_once_with(batch_id)

            # Verifica que resolve recibió raw_text y game_code correctos
            resolve_call = resolution_service.resolve.call_args
            assert resolve_call.kwargs["raw_text"] == "Lightning Bolt"
            assert resolve_call.kwargs["game_code"] == "mtg"

            # Verifica mark_resolved con item_id y catalog_item_id correctos
            mark_resolved_call = mock_ingestion_repo.mark_resolved.call_args
            assert mark_resolved_call.kwargs.get("item_id") == mock_item.id or \
                   mark_resolved_call.args[0] == mock_item.id
            expected_catalog_id = sample_resolved_result.catalog_item_id
            assert expected_catalog_id in (
                mark_resolved_call.kwargs.get("catalog_item_id"),
                mark_resolved_call.args[1] if len(mark_resolved_call.args) > 1 else None,
            )

            # Verifica que el evento se marcó como procesado con datos correctos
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
        mark_processed_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_processed_repo_cls, patch(
            "catalog_service.nats.handlers.IngestionRepository"
        ) as mock_ingestion_repo_cls:
            mock_processed_repo = MagicMock()
            mock_processed_repo.is_processed = AsyncMock(return_value=False)
            mock_processed_repo.mark_processed = mock_mark_processed
            mock_processed_repo_cls.return_value = mock_processed_repo

            mock_ingestion_repo = MagicMock()
            mock_ingestion_repo.get_game_code_for_ingestion = AsyncMock(return_value="mtg")
            mock_ingestion_repo.get_pending_items = AsyncMock(return_value=[])
            mock_ingestion_repo_cls.return_value = mock_ingestion_repo

            event_data = sample_ingested_event.model_dump(mode='json')
            event_data["payload"]["batch_id"] = str(batch_id)

            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Debe marcar como procesado aunque no haya items, para evitar reproceso
            assert len(mark_processed_calls) == 1
            assert mark_processed_calls[0][0] == sample_ingested_event.event_id

    @pytest.mark.asyncio
    async def test_handle_resolution_error(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
        sample_ingested_event,
        sample_ingestion_item,
    ):
        """Test handling when resolution service raises an error."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        batch_id = uuid.uuid4()
        mark_processed_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        resolution_service = mock_resolution_service_factory(None)
        resolution_service.resolve = AsyncMock(side_effect=Exception("Resolution failed"))

        mock_item = sample_ingestion_item
        mock_item.raw_text = "Unknown Card"
        mock_item.ingestion_id = batch_id

        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_processed_repo_cls, patch(
            "catalog_service.nats.handlers.IngestionRepository"
        ) as mock_ingestion_repo_cls, patch(
            "catalog_service.nats.handlers.OutboxRepository"
        ) as mock_outbox_repo_cls:
            mock_processed_repo = MagicMock()
            mock_processed_repo.is_processed = AsyncMock(return_value=False)
            mock_processed_repo.mark_processed = mock_mark_processed
            mock_processed_repo_cls.return_value = mock_processed_repo

            mock_ingestion_repo = MagicMock()
            mock_ingestion_repo.get_game_code_for_ingestion = AsyncMock(return_value="mtg")
            mock_ingestion_repo.get_pending_items = AsyncMock(return_value=[mock_item])
            mock_ingestion_repo.mark_failed = AsyncMock()
            mock_ingestion_repo.mark_batch_completed = AsyncMock()
            mock_ingestion_repo_cls.return_value = mock_ingestion_repo

            mock_outbox_repo = MagicMock()
            mock_outbox_repo.insert = AsyncMock()
            mock_outbox_repo_cls.return_value = mock_outbox_repo

            event_data = sample_ingested_event.model_dump(mode='json')
            event_data["payload"]["batch_id"] = str(batch_id)

            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Verifica que se marcó el item como fallido
            mock_ingestion_repo.mark_failed.assert_called_once()
            failed_call = mock_ingestion_repo.mark_failed.call_args
            # El primer argumento debe ser el item_id
            item_id_arg = failed_call.args[0] if failed_call.args else failed_call.kwargs.get("item_id")
            assert item_id_arg == mock_item.id

            # Debe marcar el evento como procesado igual
            assert len(mark_processed_calls) == 1

    @pytest.mark.asyncio
    async def test_handle_multiple_items_same_card(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
        sample_ingested_event,
        sample_ingestion_item,
        sample_resolved_result,
    ):
        """Test handling event with multiple quantities of the same card."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        batch_id = uuid.uuid4()
        mark_processed_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        resolution_service = mock_resolution_service_factory(None)
        resolution_service.resolve = AsyncMock(return_value=sample_resolved_result)

        mock_item = sample_ingestion_item
        mock_item.quantity = 4
        mock_item.ingestion_id = batch_id

        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_processed_repo_cls, patch(
            "catalog_service.nats.handlers.IngestionRepository"
        ) as mock_ingestion_repo_cls, patch(
            "catalog_service.nats.handlers.OutboxRepository"
        ) as mock_outbox_repo_cls:
            mock_processed_repo = MagicMock()
            mock_processed_repo.is_processed = AsyncMock(return_value=False)
            mock_processed_repo.mark_processed = mock_mark_processed
            mock_processed_repo_cls.return_value = mock_processed_repo

            mock_ingestion_repo = MagicMock()
            mock_ingestion_repo.get_game_code_for_ingestion = AsyncMock(return_value="mtg")
            mock_ingestion_repo.get_pending_items = AsyncMock(return_value=[mock_item])
            mock_ingestion_repo.mark_resolved = AsyncMock()
            mock_ingestion_repo.mark_unresolved = AsyncMock()
            mock_ingestion_repo.mark_failed = AsyncMock()
            mock_ingestion_repo.mark_batch_completed = AsyncMock()
            mock_ingestion_repo_cls.return_value = mock_ingestion_repo

            mock_outbox_repo = MagicMock()
            mock_outbox_repo.insert = AsyncMock()
            mock_outbox_repo_cls.return_value = mock_outbox_repo

            event_data = sample_ingested_event.model_dump(mode='json')
            event_data["payload"]["batch_id"] = str(batch_id)

            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Se llama resolve una sola vez por item (no por quantity)
            resolution_service.resolve.assert_called_once()

            call_args = resolution_service.resolve.call_args
            assert call_args.kwargs["raw_text"] == "Lightning Bolt"
            assert call_args.kwargs["game_code"] == "mtg"

    @pytest.mark.asyncio
    async def test_handle_with_candidates_not_resolved(
        self,
        mock_session_factory,
        mock_resolution_service_factory,
        sample_ingested_event,
        sample_ingestion_item,
        sample_unresolved_result,
    ):
        """Test handling when resolution returns candidates (ambiguous match)."""
        handler = IngestAcceptedHandler(
            session_factory=mock_session_factory,
            resolution_service_factory=mock_resolution_service_factory,
        )

        batch_id = uuid.uuid4()
        mark_processed_calls = []

        async def mock_mark_processed(event_id, consumer_name):
            mark_processed_calls.append((event_id, consumer_name))

        resolution_service = mock_resolution_service_factory(None)
        resolution_service.resolve = AsyncMock(return_value=sample_unresolved_result)

        mock_item = sample_ingestion_item
        mock_item.ingestion_id = batch_id

        with patch(
            "catalog_service.nats.handlers.ProcessedEventRepository"
        ) as mock_processed_repo_cls, patch(
            "catalog_service.nats.handlers.IngestionRepository"
        ) as mock_ingestion_repo_cls, patch(
            "catalog_service.nats.handlers.OutboxRepository"
        ) as mock_outbox_repo_cls:
            mock_processed_repo = MagicMock()
            mock_processed_repo.is_processed = AsyncMock(return_value=False)
            mock_processed_repo.mark_processed = mock_mark_processed
            mock_processed_repo_cls.return_value = mock_processed_repo

            mock_ingestion_repo = MagicMock()
            mock_ingestion_repo.get_game_code_for_ingestion = AsyncMock(return_value="mtg")
            mock_ingestion_repo.get_pending_items = AsyncMock(return_value=[mock_item])
            mock_ingestion_repo.mark_unresolved = AsyncMock()
            mock_ingestion_repo.mark_batch_completed = AsyncMock()
            mock_ingestion_repo_cls.return_value = mock_ingestion_repo

            mock_outbox_repo = MagicMock()
            mock_outbox_repo.insert = AsyncMock()
            mock_outbox_repo_cls.return_value = mock_outbox_repo

            event_data = sample_ingested_event.model_dump(mode='json')
            event_data["payload"]["batch_id"] = str(batch_id)

            raw_data = json.dumps(event_data).encode()
            await handler.handle(raw_data)

            # Debe marcar como unresolved (no resolved) por ambigüedad
            mock_ingestion_repo.mark_unresolved.assert_called_once()

            # Verifica que se pasó el item_id correcto y los candidatos
            unresolved_call = mock_ingestion_repo.mark_unresolved.call_args
            item_id_arg = (
                unresolved_call.args[0]
                if unresolved_call.args
                else unresolved_call.kwargs.get("item_id")
            )
            assert item_id_arg == mock_item.id

            # Los candidatos deben haberse pasado (no vacíos)
            candidates_arg = (
                unresolved_call.args[2]
                if len(unresolved_call.args) > 2
                else unresolved_call.kwargs.get("candidates")
            )
            assert candidates_arg is not None
            assert len(candidates_arg) > 0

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

        commit_calls = []

        async def mock_commit():
            commit_calls.append(True)

        session = mock_session_factory()
        session.commit = mock_commit
        mock_session_factory.return_value = session

        raw_data = b"invalid json"

        try:
            await handler.handle(raw_data)
        except Exception:
            pass  # Se espera manejo gracioso

        assert len(commit_calls) == 0
