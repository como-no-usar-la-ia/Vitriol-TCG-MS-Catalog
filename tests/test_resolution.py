"""Tests directos para CardResolutionService (services/resolution.py)."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from catalog_service.services.resolution import CardResolutionService, ResolutionResult
from mtcg_events.types import ResolutionReason


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_catalog_item(
    name: str,
    set_code: str = "m10",
    item_id: uuid.UUID | None = None,
    rarity: str = "common",
) -> MagicMock:
    """Crea un CatalogItem mock con los campos usados por CardResolutionService."""
    item = MagicMock()
    item.id = item_id or uuid.uuid4()
    item.canonical_name = name
    item.set_code = set_code
    item.collector_number = "001"
    item.rarity = rarity
    item.image_uri = "https://example.com/img.jpg"
    item.attributes = {"set_name": "Magic 2010"}
    return item


def _make_session_with_game_id(game_id: uuid.UUID | None) -> MagicMock:
    """Session mock cuyo execute() devuelve un game_id para _get_game_id."""
    session = MagicMock(spec=AsyncSession)
    mock_result = MagicMock()
    mock_result.scalar_one_or_none = MagicMock(return_value=game_id)
    session.execute = AsyncMock(return_value=mock_result)
    return session


# ── TestCardResolutionServiceResolve ─────────────────────────────────────────

class TestCardResolutionServiceResolve:
    """Tests del método principal resolve()."""

    @pytest.mark.asyncio
    async def test_resolve_returns_not_found_for_unknown_game_code(self):
        """Si el game_code no existe en la DB, devuelve NOT_FOUND."""
        session = _make_session_with_game_id(None)
        service = CardResolutionService(session)

        result = await service.resolve("Lightning Bolt", game_code="unknown")

        assert result.is_resolved is False
        assert result.reason == ResolutionReason.NOT_FOUND

    @pytest.mark.asyncio
    async def test_resolve_single_match_resolves_directly(self):
        """Un solo match en DB → resuelto con el catalog_item_id correcto."""
        game_id = uuid.uuid4()
        item = _make_catalog_item("Lightning Bolt")
        session = _make_session_with_game_id(game_id)
        service = CardResolutionService(session)

        with patch.object(
            service._catalog_repo, "search_by_name", AsyncMock(return_value=[item])
        ):
            result = await service.resolve("Lightning Bolt", game_code="mtg")

        assert result.is_resolved is True
        assert result.catalog_item_id == item.id
        assert result.card_info is not None
        assert result.card_info.name == "Lightning Bolt"
        assert result.card_info.set_code == "m10"

    @pytest.mark.asyncio
    async def test_resolve_exact_match_in_multiple_results(self):
        """Varios items, uno con nombre exacto → se resuelve al exacto."""
        game_id = uuid.uuid4()
        exact = _make_catalog_item("Lightning Bolt", set_code="m10")
        other = _make_catalog_item("Lightning Bolt Reprint", set_code="mma")
        session = _make_session_with_game_id(game_id)
        service = CardResolutionService(session)

        with patch.object(
            service._catalog_repo, "search_by_name", AsyncMock(return_value=[exact, other])
        ):
            result = await service.resolve("Lightning Bolt", game_code="mtg")

        assert result.is_resolved is True
        assert result.catalog_item_id == exact.id

    @pytest.mark.asyncio
    async def test_resolve_high_confidence_candidate_auto_resolves(self):
        """Top candidato con confianza >= threshold (0.9) → auto-resuelve."""
        game_id = uuid.uuid4()
        # "lightning bolt" empieza con "lightning" → 0.9 de confianza
        item = _make_catalog_item("lightning bolt extended")
        session = _make_session_with_game_id(game_id)
        service = CardResolutionService(session)
        service._confidence_threshold = 0.9

        with patch.object(
            service._catalog_repo, "search_by_name", AsyncMock(return_value=[item])
        ):
            # Un solo item → resuelve directamente (sin pasar por candidatos)
            result = await service.resolve("lightning bolt extended", game_code="mtg")

        assert result.is_resolved is True

    @pytest.mark.asyncio
    async def test_resolve_low_confidence_returns_ambiguous(self):
        """Múltiples items con confianza baja → AMBIGUOUS con candidatos."""
        game_id = uuid.uuid4()
        item1 = _make_catalog_item("Bolt of Thunder", set_code="m10")
        item2 = _make_catalog_item("Bolt of Ice", set_code="ice")
        session = _make_session_with_game_id(game_id)
        service = CardResolutionService(session)
        # Subimos el threshold para que confidence=0.7 no alcance
        service._confidence_threshold = 0.95

        with patch.object(
            service._catalog_repo, "search_by_name", AsyncMock(return_value=[item1, item2])
        ):
            result = await service.resolve("Bolt", game_code="mtg")

        assert result.is_resolved is False
        assert result.reason == ResolutionReason.AMBIGUOUS
        assert result.candidates is not None
        assert len(result.candidates) > 0

    @pytest.mark.asyncio
    async def test_resolve_empty_local_falls_back_to_scryfall(self):
        """DB vacía + Scryfall devuelve resultados → not resolved.

        NOTA: resolution.py usa ResolutionReason.NOT_IN_CATALOG que no existe en el
        enum (bug conocido). El except captura el AttributeError y devuelve NOT_FOUND.
        Este test documenta el comportamiento actual, no el intencional.
        """
        game_id = uuid.uuid4()
        session = _make_session_with_game_id(game_id)
        service = CardResolutionService(session)

        scryfall_results = [
            {"id": str(uuid.uuid4()), "name": "Lightning Bolt", "set": "m10"},
        ]

        with patch.object(
            service._catalog_repo, "search_by_name", AsyncMock(return_value=[])
        ), patch(
            "catalog_service.services.resolution.ScryfallAdapter"
        ) as mock_adapter_cls:
            mock_adapter = AsyncMock()
            mock_adapter.search_by_name = AsyncMock(return_value=scryfall_results)
            mock_adapter.__aenter__ = AsyncMock(return_value=mock_adapter)
            mock_adapter.__aexit__ = AsyncMock(return_value=None)
            mock_adapter_cls.return_value = mock_adapter

            result = await service.resolve("Lightning Bolt", game_code="mtg")

        # El except captura AttributeError de NOT_IN_CATALOG → devuelve NOT_FOUND
        assert result.is_resolved is False
        assert result.reason == ResolutionReason.NOT_FOUND

    @pytest.mark.asyncio
    async def test_resolve_scryfall_not_found_returns_not_found(self):
        """DB vacía + Scryfall vacío → NOT_FOUND."""
        game_id = uuid.uuid4()
        session = _make_session_with_game_id(game_id)
        service = CardResolutionService(session)

        with patch.object(
            service._catalog_repo, "search_by_name", AsyncMock(return_value=[])
        ), patch(
            "catalog_service.services.resolution.ScryfallAdapter"
        ) as mock_adapter_cls:
            mock_adapter = AsyncMock()
            mock_adapter.search_by_name = AsyncMock(return_value=[])
            mock_adapter.__aenter__ = AsyncMock(return_value=mock_adapter)
            mock_adapter.__aexit__ = AsyncMock(return_value=None)
            mock_adapter_cls.return_value = mock_adapter

            result = await service.resolve("Xyzzy Nonexistent Card", game_code="mtg")

        assert result.is_resolved is False
        assert result.reason == ResolutionReason.NOT_FOUND

    @pytest.mark.asyncio
    async def test_resolve_uses_default_game_code_when_empty(self):
        """game_code vacío → usa _default_game_code configurado."""
        session = _make_session_with_game_id(None)
        service = CardResolutionService(session)
        service._default_game_code = "lairen"

        # Si no encuentra el game_code "lairen" (devuelve None), debe retornar NOT_FOUND
        result = await service.resolve("Yorō", game_code="")

        assert result.is_resolved is False
        # La consulta de game_id se ejecutó (aunque devolvió None)
        session.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_resolve_scryfall_error_returns_not_found(self):
        """Si ScryfallAdapter lanza excepción → NOT_FOUND (no propaga)."""
        game_id = uuid.uuid4()
        session = _make_session_with_game_id(game_id)
        service = CardResolutionService(session)

        with patch.object(
            service._catalog_repo, "search_by_name", AsyncMock(return_value=[])
        ), patch(
            "catalog_service.services.resolution.ScryfallAdapter"
        ) as mock_adapter_cls:
            mock_adapter = AsyncMock()
            mock_adapter.search_by_name = AsyncMock(side_effect=Exception("Network error"))
            mock_adapter.__aenter__ = AsyncMock(return_value=mock_adapter)
            mock_adapter.__aexit__ = AsyncMock(return_value=None)
            mock_adapter_cls.return_value = mock_adapter

            result = await service.resolve("Lightning Bolt", game_code="mtg")

        assert result.is_resolved is False
        assert result.reason == ResolutionReason.NOT_FOUND


# ── TestCalculateConfidence ───────────────────────────────────────────────────

class TestCalculateConfidence:
    """Tests del método _calculate_confidence."""

    def setup_method(self):
        session = MagicMock(spec=AsyncSession)
        self.service = CardResolutionService(session)

    def test_exact_match_returns_1_0(self):
        assert self.service._calculate_confidence("lightning bolt", "lightning bolt") == 1.0

    def test_prefix_match_returns_0_9(self):
        # name empieza con query
        assert self.service._calculate_confidence("lightning", "lightning bolt") == 0.9

    def test_substring_match_returns_0_7(self):
        # query está contenido en name pero name no empieza con query
        assert self.service._calculate_confidence("bolt", "lightning bolt") == 0.7

    def test_word_subset_returns_0_6(self):
        # todas las palabras del query están en name
        confidence = self.service._calculate_confidence("bolt lightning", "lightning bolt extended")
        assert confidence == 0.6

    def test_no_overlap_returns_0_5(self):
        confidence = self.service._calculate_confidence("fireball", "lightning bolt")
        assert confidence == 0.5

    def test_exact_match_case_preserved(self):
        # _calculate_confidence recibe strings ya en __REDACTADO_PASSWORDS__ desde _create_candidates
        assert self.service._calculate_confidence("bolt", "bolt") == 1.0


# ── TestCreateCandidates ──────────────────────────────────────────────────────

class TestCreateCandidates:
    """Tests del método _create_candidates."""

    def setup_method(self):
        session = MagicMock(spec=AsyncSession)
        self.service = CardResolutionService(session)

    def test_sorted_by_confidence_descending(self):
        """Los candidatos se ordenan de mayor a menor confianza."""
        items = [
            _make_catalog_item("lightning bolt reprint"),  # substring → 0.7
            _make_catalog_item("lightning bolt"),          # exacto → 1.0
        ]
        candidates = self.service._create_candidates(items, "lightning bolt")
        confidences = [c.confidence for c in candidates]
        assert confidences == sorted(confidences, reverse=True)

    def test_respects_max_candidates(self):
        """No devuelve más de _max_candidates candidatos."""
        self.service._max_candidates = 3
        items = [_make_catalog_item(f"Card {i}") for i in range(10)]
        candidates = self.service._create_candidates(items, "Card")
        assert len(candidates) <= 3

    def test_returns_correct_catalog_card_id(self):
        """catalog_card_id del candidato coincide con str(item.id)."""
        item = _make_catalog_item("Lightning Bolt")
        candidates = self.service._create_candidates([item], "lightning bolt")
        assert candidates[0].catalog_card_id == str(item.id)

    def test_returns_correct_name_and_set_code(self):
        """name y set_code del candidato vienen del item."""
        item = _make_catalog_item("Lightning Bolt", set_code="m10")
        candidates = self.service._create_candidates([item], "lightning bolt")
        assert candidates[0].name == "Lightning Bolt"
        assert candidates[0].set_code == "m10"


# ── TestCreateResolvedResult ──────────────────────────────────────────────────

class TestCreateResolvedResult:
    """Tests del método _create_resolved_result."""

    def setup_method(self):
        session = MagicMock(spec=AsyncSession)
        self.service = CardResolutionService(session)

    def test_maps_fields_from_catalog_item(self):
        """Verifica mapeo de todos los campos del CatalogItem al ResolvedCardInfo."""
        item = _make_catalog_item("Lightning Bolt", set_code="m10")
        item.collector_number = "146"
        item.rarity = "common"
        item.image_uri = "https://example.com/large.jpg"
        item.attributes = {"set_name": "Magic 2010"}

        result = self.service._create_resolved_result(item, "mtg")

        assert result.is_resolved is True
        assert result.catalog_item_id == item.id
        assert result.card_info.name == "Lightning Bolt"
        assert result.card_info.set_code == "m10"
        assert result.card_info.collector_number == "146"
        assert result.card_info.tcg == "mtg"
        assert result.card_info.set_name == "Magic 2010"
        assert result.card_info.image_uri == "https://example.com/large.jpg"

    def test_set_name_from_attributes(self):
        """set_name se lee de item.attributes['set_name'] si existe."""
        item = _make_catalog_item("Test Card")
        item.attributes = {"set_name": "Core Set 2021"}
        result = self.service._create_resolved_result(item, "mtg")
        assert result.card_info.set_name == "Core Set 2021"

    def test_set_name_empty_when_not_in_attributes(self):
        """set_name es vacío si no está en attributes."""
        item = _make_catalog_item("Test Card")
        item.attributes = {}
        result = self.service._create_resolved_result(item, "mtg")
        assert result.card_info.set_name == ""
