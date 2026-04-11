"""Tests for CatalogRepository."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from catalog_service.adapters.base import CatalogCardData
from catalog_service.db.models import CatalogItem, CatalogItemExternalId
from catalog_service.db.repository import CatalogRepository


class TestCatalogRepository:
    """Tests for CatalogRepository."""

    @pytest.mark.asyncio
    async def test_get_by_id_found(self, mock_db_session: MagicMock):
        """Test getting a catalog item by ID when found."""
        item_id = uuid.uuid4()
        mock_item = MagicMock(spec=CatalogItem)
        mock_item.id = item_id
        mock_item.canonical_name = "Test Card"

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_item
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        repo = CatalogRepository(mock_db_session)
        result = await repo.get_by_id(item_id)

        assert result is mock_item
        mock_db_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_by_id_not_found(self, mock_db_session: MagicMock):
        """Test getting a catalog item by ID when not found."""
        item_id = uuid.uuid4()

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        repo = CatalogRepository(mock_db_session)
        result = await repo.get_by_id(item_id)

        assert result is None

    @pytest.mark.asyncio
    async def test_get_by_external_id(self, mock_db_session: MagicMock):
        """Test getting a catalog item by external ID."""
        mock_item = MagicMock(spec=CatalogItem)
        mock_item.canonical_name = "Lightning Bolt"

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_item
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        repo = CatalogRepository(mock_db_session)
        result = await repo.get_by_external_id("scryfall", "test-scryfall-id")

        assert result is mock_item
        mock_db_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_find_by_set_collector(self, mock_db_session: MagicMock, sample_game_id: uuid.UUID):
        """Test finding a catalog item by set and collector number."""
        mock_item = MagicMock(spec=CatalogItem)
        mock_item.set_code = "m10"
        mock_item.collector_number = "146"

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_item
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        repo = CatalogRepository(mock_db_session)
        result = await repo.find_by_set_collector(sample_game_id, "M10", "146")

        assert result is mock_item

    @pytest.mark.asyncio
    async def test_search_by_name(self, mock_db_session: MagicMock, sample_game_id: uuid.UUID):
        """Test searching catalog items by name."""
        mock_items = [MagicMock(spec=CatalogItem), MagicMock(spec=CatalogItem)]

        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = mock_items
        mock_result.scalars.return_value = mock_scalars
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        repo = CatalogRepository(mock_db_session)
        result = await repo.search_by_name(sample_game_id, "Lightning", limit=10)

        assert len(result) == 2
        mock_db_session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_upsert_card_create_new(
        self,
        mock_db_session: MagicMock,
        sample_game_id: uuid.UUID,
        sample_catalog_card_data: CatalogCardData,
    ):
        """Test upserting a card que no existe — verifica que _create_item corre end-to-end."""
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        repo = CatalogRepository(mock_db_session)
        result, created = await repo.upsert_card(sample_game_id, sample_catalog_card_data)

        assert isinstance(result, CatalogItem)
        assert result.canonical_name == sample_catalog_card_data.canonical_name
        assert result.set_code == sample_catalog_card_data.set_code.lower()
        assert created is True
        # session.add fue invocado (al menos una vez para el item)
        mock_db_session.add.assert_called()
        mock_db_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_upsert_card_update_existing(
        self,
        mock_db_session: MagicMock,
        sample_game_id: uuid.UUID,
        sample_catalog_card_data: CatalogCardData,
    ):
        """Test upserting una carta existente — verifica que _update_item corre end-to-end."""
        mock_existing = MagicMock(spec=CatalogItem)
        mock_existing.id = uuid.uuid4()
        mock_existing.external_ids = []

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_existing
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        repo = CatalogRepository(mock_db_session)
        result, created = await repo.upsert_card(sample_game_id, sample_catalog_card_data)

        assert result is mock_existing
        assert created is False
        # _update_item actualiza los campos directamente en el item
        assert mock_existing.canonical_name == sample_catalog_card_data.canonical_name
        assert mock_existing.set_code == sample_catalog_card_data.set_code.lower()

    @pytest.mark.asyncio
    async def test_bulk_upsert_batching(
        self,
        mock_db_session: MagicMock,
        sample_game_id: uuid.UUID,
        sample_catalog_card_data: CatalogCardData,
    ):
        """Test that bulk_upsert commits in batches."""
        # Create multiple cards
        cards = [sample_catalog_card_data for _ in range(5)]

        # Mock to always create new
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        mock_new_item = MagicMock(spec=CatalogItem)
        mock_new_item.id = uuid.uuid4()

        repo = CatalogRepository(mock_db_session)

        with patch.object(repo, "_create_item", new=AsyncMock(return_value=mock_new_item)):
            stats = await repo.bulk_upsert(sample_game_id, cards, batch_size=2)

        assert stats["created"] == 5
        assert stats["updated"] == 0
        assert stats["errors"] == 0
        # Should have committed multiple times (2 batch commits + 1 final)
        assert mock_db_session.commit.call_count >= 2

    @pytest.mark.asyncio
    async def test_bulk_upsert_error_handling(
        self,
        mock_db_session: MagicMock,
        sample_game_id: uuid.UUID,
        sample_catalog_card_data: CatalogCardData,
    ):
        """Test that bulk_upsert handles individual card errors."""
        cards = [sample_catalog_card_data, sample_catalog_card_data]

        repo = CatalogRepository(mock_db_session)

        # First card succeeds, second fails
        call_count = 0

        async def mock_upsert(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 2:
                raise ValueError("Test error")
            mock_item = MagicMock(spec=CatalogItem)
            return mock_item, True

        with patch.object(repo, "upsert_card", new=mock_upsert):
            stats = await repo.bulk_upsert(sample_game_id, cards, batch_size=10)

        assert stats["created"] == 1
        assert stats["errors"] == 1

    @pytest.mark.asyncio
    async def test_delete_by_game(self, mock_db_session: MagicMock, sample_game_id: uuid.UUID):
        """Test deleting all catalog items for a game."""
        mock_result = MagicMock()
        mock_result.rowcount = 100
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        repo = CatalogRepository(mock_db_session)
        count = await repo.delete_by_game(sample_game_id)

        assert count == 100
        mock_db_session.execute.assert_called_once()


class TestSearchByFilters:
    """Tests para search_by_filters con filtros combinados."""

    def _mock_items(self, count: int) -> list[MagicMock]:
        """Crear N mock CatalogItems."""
        return [MagicMock(spec=CatalogItem) for _ in range(count)]

    def _setup_execute(self, mock_db_session: MagicMock, items: list[MagicMock]) -> None:
        """Configurar mock para execute → scalars → all."""
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = items
        mock_result.scalars.return_value = mock_scalars
        mock_db_session.execute = AsyncMock(return_value=mock_result)

    @pytest.mark.asyncio
    async def test_name_only_uses_fuzzy(
        self, mock_db_session: MagicMock, sample_game_id: uuid.UUID,
    ):
        """Con solo name, debe usar pg_trgm fuzzy operator."""
        self._setup_execute(mock_db_session, self._mock_items(2))

        repo = CatalogRepository(mock_db_session)
        result = await repo.search_by_filters(sample_game_id, name="Lightning")

        assert len(result) == 2
        call_args = mock_db_session.execute.call_args[0][0]
        # El query debe contener el operador pg_trgm (%>)
        assert "%>" in str(call_args)

    @pytest.mark.asyncio
    async def test_set_code_only_returns_items(
        self, mock_db_session: MagicMock, sample_game_id: uuid.UUID,
    ):
        """Con solo set_code, debe filtrar por set_code sin fuzzy."""
        self._setup_execute(mock_db_session, self._mock_items(3))

        repo = CatalogRepository(mock_db_session)
        result = await repo.search_by_filters(sample_game_id, set_code="M10")

        assert len(result) == 3
        call_args = mock_db_session.execute.call_args[0][0]
        # No debe tener operador pg_trgm porque no hay name
        assert "%>" not in str(call_args)

    @pytest.mark.asyncio
    async def test_name_and_set_code_combined(
        self, mock_db_session: MagicMock, sample_game_id: uuid.UUID,
    ):
        """Con name + set_code, ambos filtros se aplican."""
        self._setup_execute(mock_db_session, self._mock_items(1))

        repo = CatalogRepository(mock_db_session)
        result = await repo.search_by_filters(
            sample_game_id, name="Bolt", set_code="M10",
        )

        assert len(result) == 1
        call_args = mock_db_session.execute.call_args[0][0]
        # Debe tener fuzzy para name
        assert "%>" in str(call_args)

    @pytest.mark.asyncio
    async def test_no_filters_returns_all(
        self, mock_db_session: MagicMock, sample_game_id: uuid.UUID,
    ):
        """Sin filtros, retorna todos los items del juego (paginado)."""
        self._setup_execute(mock_db_session, self._mock_items(5))

        repo = CatalogRepository(mock_db_session)
        result = await repo.search_by_filters(sample_game_id)

        assert len(result) == 5

    @pytest.mark.asyncio
    async def test_limit_and_offset_applied(
        self, mock_db_session: MagicMock, sample_game_id: uuid.UUID,
    ):
        """Limit y offset se pasan correctamente al query."""
        self._setup_execute(mock_db_session, self._mock_items(1))

        repo = CatalogRepository(mock_db_session)
        await repo.search_by_filters(
            sample_game_id, set_code="m10", limit=20, offset=10,
        )

        call_args = mock_db_session.execute.call_args[0][0]
        query_str = str(call_args)
        # El query debe contener LIMIT y OFFSET
        assert "LIMIT" in query_str
        assert "OFFSET" in query_str
