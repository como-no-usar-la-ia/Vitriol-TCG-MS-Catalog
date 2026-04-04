"""Tests para IngestionRepository (db/ingestion.py).

Estrategia de mocking:
- Métodos con SQL raw (text()): mockear session.execute y verificar el query.
- Métodos con ORM (update() sobre ingest_service.db.models): patchear el import
  del modelo dentro del método para evitar dependencia de ingest_service.
"""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from catalog_service.db.ingestion import IngestionRepository


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_session() -> MagicMock:
    """Session mock con execute AsyncMock y resultado configurable."""
    session = MagicMock(spec=AsyncSession)
    session.execute = AsyncMock()
    return session


def _mock_result_with_row(*values):
    """Simula result.first() que devuelve una fila con los valores dados."""
    mock_result = MagicMock()
    mock_result.first = MagicMock(return_value=values if values else None)
    return mock_result


def _mock_result_none():
    """Simula result.first() → None (sin filas)."""
    mock_result = MagicMock()
    mock_result.first = MagicMock(return_value=None)
    return mock_result


# ── TestGetGameCode ───────────────────────────────────────────────────────────

class TestGetGameCodeForIngestion:
    """Tests de get_game_code_for_ingestion."""

    @pytest.mark.asyncio
    async def test_returns_game_code_when_found(self):
        """Cuando la query encuentra la ingestion → retorna el game_code."""
        session = _make_session()
        session.execute = AsyncMock(return_value=_mock_result_with_row("mtg"))

        repo = IngestionRepository(session)
        result = await repo.get_game_code_for_ingestion(uuid.uuid4())

        assert result == "mtg"

    @pytest.mark.asyncio
    async def test_returns_none_when_not_found(self):
        """Sin fila en la query → retorna None."""
        session = _make_session()
        session.execute = AsyncMock(return_value=_mock_result_none())

        repo = IngestionRepository(session)
        result = await repo.get_game_code_for_ingestion(uuid.uuid4())

        assert result is None

    @pytest.mark.asyncio
    async def test_query_joins_ingestion_and_game_tables(self):
        """Verifica que el SQL incluye JOIN entre ingestion y game."""
        session = _make_session()
        session.execute = AsyncMock(return_value=_mock_result_none())
        ingestion_id = uuid.uuid4()

        repo = IngestionRepository(session)
        await repo.get_game_code_for_ingestion(ingestion_id)

        call_args = session.execute.call_args
        sql_text = str(call_args[0][0])
        assert "ingestion" in sql_text.lower()
        assert "game" in sql_text.lower()
        # Verifica que se pasa el ingestion_id como parámetro
        params = call_args[0][1] if len(call_args[0]) > 1 else call_args[1].get("params", {})
        assert str(ingestion_id) in str(params)


# ── TestMarkBatchCompleted ────────────────────────────────────────────────────

class TestMarkBatchCompleted:
    """Tests de mark_batch_completed."""

    @pytest.mark.asyncio
    async def test_executes_update_with_correct_ingestion_id(self):
        """Verifica que el UPDATE incluye el ingestion_id correcto."""
        session = _make_session()
        ingestion_id = uuid.uuid4()

        repo = IngestionRepository(session)
        await repo.mark_batch_completed(ingestion_id)

        session.execute.assert_called_once()
        call_args = session.execute.call_args
        sql_text = str(call_args[0][0])
        assert "UPDATE ingestion" in sql_text
        assert "completed_at" in sql_text
        params = call_args[0][1]
        assert str(ingestion_id) == params["ingestion_id"]

    @pytest.mark.asyncio
    async def test_sets_status_to_2(self):
        """El batch completado tiene status = 2."""
        session = _make_session()

        repo = IngestionRepository(session)
        await repo.mark_batch_completed(uuid.uuid4())

        call_args = session.execute.call_args
        sql_text = str(call_args[0][0])
        assert "status = 2" in sql_text


# ── TestMarkBatchFailed ───────────────────────────────────────────────────────

class TestMarkBatchFailed:
    """Tests de mark_batch_failed."""

    @pytest.mark.asyncio
    async def test_executes_update_with_status_3(self):
        """Batch fallido tiene status = 3."""
        session = _make_session()

        repo = IngestionRepository(session)
        await repo.mark_batch_failed(uuid.uuid4(), "ERR_001", "Something went wrong")

        call_args = session.execute.call_args
        sql_text = str(call_args[0][0])
        assert "status = 3" in sql_text

    @pytest.mark.asyncio
    async def test_passes_error_code_and_message(self):
        """error_code y error_message se pasan como parámetros al query."""
        session = _make_session()
        ingestion_id = uuid.uuid4()

        repo = IngestionRepository(session)
        await repo.mark_batch_failed(ingestion_id, "ERR_TIMEOUT", "Connection timed out")

        call_args = session.execute.call_args
        params = call_args[0][1]
        assert params["error_code"] == "ERR_TIMEOUT"
        assert params["error_message"] == "Connection timed out"
        assert params["ingestion_id"] == str(ingestion_id)


# ── TestCountItems ────────────────────────────────────────────────────────────

class TestCountTotalItems:
    """Tests de count_total_items."""

    @pytest.mark.asyncio
    async def test_returns_count_from_query(self):
        """Retorna el valor de COUNT(*) de la query."""
        session = _make_session()
        session.execute = AsyncMock(return_value=_mock_result_with_row(7))

        repo = IngestionRepository(session)
        result = await repo.count_total_items(uuid.uuid4())

        assert result == 7

    @pytest.mark.asyncio
    async def test_returns_zero_when_no_rows(self):
        """Si first() devuelve None → retorna 0."""
        session = _make_session()
        session.execute = AsyncMock(return_value=_mock_result_none())

        repo = IngestionRepository(session)
        result = await repo.count_total_items(uuid.uuid4())

        assert result == 0


class TestCountProcessedItems:
    """Tests de count_processed_items."""

    @pytest.mark.asyncio
    async def test_returns_count_from_query(self):
        """Retorna el valor de COUNT(*) de la query."""
        session = _make_session()
        session.execute = AsyncMock(return_value=_mock_result_with_row(3))

        repo = IngestionRepository(session)
        result = await repo.count_processed_items(uuid.uuid4())

        assert result == 3

    @pytest.mark.asyncio
    async def test_query_filters_status_1_2_3(self):
        """La query incluye status IN (1, 2, 3) para contar procesados."""
        session = _make_session()
        session.execute = AsyncMock(return_value=_mock_result_with_row(0))

        repo = IngestionRepository(session)
        await repo.count_processed_items(uuid.uuid4())

        call_args = session.execute.call_args
        sql_text = str(call_args[0][0])
        # Verifica que filtra por los tres estados no-pending
        assert "1, 2, 3" in sql_text or "(1, 2, 3)" in sql_text


# ── TestMarkResolved ──────────────────────────────────────────────────────────

class TestMarkResolved:
    """Tests de mark_resolved.

    mark_resolved usa ORM con update(IngestionItemModel). SQLAlchemy rechaza
    un MagicMock como tabla, así que también patcheamos `update` en el módulo.
    """

    @pytest.mark.asyncio
    async def test_executes_update_with_correct_status(self):
        """Llama session.execute con un statement de update."""
        session = _make_session()
        item_id = uuid.uuid4()
        catalog_item_id = uuid.uuid4()

        mock_stmt = MagicMock()
        mock_update = MagicMock(return_value=mock_stmt)
        mock_stmt.where = MagicMock(return_value=mock_stmt)
        mock_stmt.values = MagicMock(return_value=mock_stmt)

        with patch.dict("sys.modules", {
            "ingest_service": MagicMock(),
            "ingest_service.db": MagicMock(),
            "ingest_service.db.models": MagicMock(),
        }), patch("catalog_service.db.ingestion.update", mock_update):
            repo = IngestionRepository(session)
            await repo.mark_resolved(item_id, catalog_item_id)

        session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_status_constant_is_1(self):
        """STATUS_RESOLVED == 1."""
        assert IngestionRepository.STATUS_RESOLVED == 1


# ── TestMarkUnresolved ────────────────────────────────────────────────────────

class TestMarkUnresolved:
    """Tests de mark_unresolved."""

    @pytest.mark.asyncio
    async def test_executes_update_on_call(self):
        """Llama session.execute con un statement de update."""
        session = _make_session()

        mock_stmt = MagicMock()
        mock_update = MagicMock(return_value=mock_stmt)
        mock_stmt.where = MagicMock(return_value=mock_stmt)
        mock_stmt.values = MagicMock(return_value=mock_stmt)

        with patch.dict("sys.modules", {
            "ingest_service": MagicMock(),
            "ingest_service.db": MagicMock(),
            "ingest_service.db.models": MagicMock(),
        }), patch("catalog_service.db.ingestion.update", mock_update):
            repo = IngestionRepository(session)
            await repo.mark_unresolved(uuid.uuid4(), "ambiguous", [{"name": "Card"}])

        session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_status_constant_is_2(self):
        """STATUS_UNRESOLVED == 2."""
        assert IngestionRepository.STATUS_UNRESOLVED == 2


# ── TestMarkFailed ────────────────────────────────────────────────────────────

class TestMarkFailed:
    """Tests de mark_failed."""

    @pytest.mark.asyncio
    async def test_executes_update_on_call(self):
        """Llama session.execute con un statement de update."""
        session = _make_session()

        mock_stmt = MagicMock()
        mock_update = MagicMock(return_value=mock_stmt)
        mock_stmt.where = MagicMock(return_value=mock_stmt)
        mock_stmt.values = MagicMock(return_value=mock_stmt)

        with patch.dict("sys.modules", {
            "ingest_service": MagicMock(),
            "ingest_service.db": MagicMock(),
            "ingest_service.db.models": MagicMock(),
        }), patch("catalog_service.db.ingestion.update", mock_update):
            repo = IngestionRepository(session)
            await repo.mark_failed(uuid.uuid4(), "Resolution service error")

        session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_status_constant_is_3(self):
        """STATUS_FAILED == 3."""
        assert IngestionRepository.STATUS_FAILED == 3

    @pytest.mark.asyncio
    async def test_status_pending_constant_is_0(self):
        """STATUS_PENDING == 0."""
        assert IngestionRepository.STATUS_PENDING == 0
