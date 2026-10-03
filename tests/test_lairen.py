"""Tests para el adaptador LairenAdapter (adapters/lairen.py)."""

import json
from datetime import date

import pytest

from catalog_service.adapters.base import CatalogCardData
from catalog_service.adapters.lairen import (
    LAIREN_CARDS,
    LairenAdapter,
    _default_cards_json_path,
    get_lairen_adapter,
)

# ── Fixtures ─────────────────────────────────────────────────────────────────

@pytest.fixture
def sample_card_dict() -> dict:
    """Carta Lairen con todos los campos completos."""
    return {
        "name": "DAÑO ELÉCTRICO",
        "set_code": "BASE",
        "collector_number": "002",
        "rarity": "common",
        "type_line": "Hechizo",
        "oracle_text": "Inflige 2 puntos de daño a cualquier objetivo.",
        "mana_cost": "2",
        "cmc": 2.0,
        "attributes": {
            "element": "electricity",
            "damage": 2,
            "effect_type": "damage",
        },
        "image_uri": "https://metalairen.com.ar/images/dano-electrico.jpg",
    }


@pytest.fixture
def acented_card_dict() -> dict:
    """Carta con nombre acentuado para probar normalización de slug."""
    return {
        "name": "Yorō, leyenda del fin",
        "set_code": "BASE",
        "collector_number": "001",
        "rarity": "legendary",
        "type_line": "Criatura Legendaria",
        "oracle_text": "Texto de ejemplo.",
        "mana_cost": "5",
        "cmc": 5.0,
        "attributes": {},
        "image_uri": "https://metalairen.com.ar/images/yoro.jpg",
    }


@pytest.fixture
def json_cards_list(sample_card_dict) -> list[dict]:
    """Lista de cartas para JSON de prueba."""
    return [sample_card_dict]


# ── TestLairenAdapterInit ─────────────────────────────────────────────────────

class TestLairenAdapterInit:
    """Tests de inicialización del adaptador."""

    def test_default_uses_hardcoded_cards_when_no_json_file(self, monkeypatch):
        """Sin JSON en disco, usa LAIREN_CARDS hardcodeado."""
        monkeypatch.setattr(
            "catalog_service.adapters.lairen._default_cards_json_path", lambda: None
        )
        adapter = LairenAdapter()
        assert len(adapter._cards_data) == len(LAIREN_CARDS)

    def test_default_loads_json_from_cwd_when_exists(self, tmp_path, monkeypatch, json_cards_list):
        """Con data/lairen_cards.json en CWD (layout de la imagen), lo carga."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        (data_dir / "lairen_cards.json").write_text(
            json.dumps(json_cards_list), encoding="utf-8"
        )
        monkeypatch.chdir(tmp_path)

        adapter = LairenAdapter()

        assert len(adapter._cards_data) == len(json_cards_list)

    def test_loads_from_json_file_when_exists(self, tmp_path, json_cards_list):
        """Carga cartas de un archivo JSON explícito."""
        json_path = tmp_path / "lairen_cards.json"
        json_path.write_text(json.dumps(json_cards_list), encoding="utf-8")

        adapter = LairenAdapter.from_json_file(json_path)
        assert len(adapter._cards_data) == len(json_cards_list)

    def test_explicit_cards_data_overrides_default(self, sample_card_dict):
        """Si se pasa cards_data explícito, lo usa sin leer el disco."""
        custom_cards = [sample_card_dict, sample_card_dict]
        adapter = LairenAdapter(cards_data=custom_cards)
        assert len(adapter._cards_data) == 2


# ── TestDefaultCardsJsonPath ──────────────────────────────────────────────────

class TestDefaultCardsJsonPath:
    """Tests de resolución de la ruta por defecto de lairen_cards.json."""

    def test_prefiere_el_archivo_en_cwd(self, tmp_path, monkeypatch, json_cards_list):
        """Si CWD tiene data/lairen_cards.json (layout imagen), lo devuelve."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        json_file = data_dir / "lairen_cards.json"
        json_file.write_text(json.dumps(json_cards_list), encoding="utf-8")
        monkeypatch.chdir(tmp_path)

        assert _default_cards_json_path() == json_file

    def test_devuelve_none_si_ningun_candidato_existe(self, tmp_path, monkeypatch):
        """Sin JSON en CWD ni en el layout fuente, devuelve None."""
        monkeypatch.chdir(tmp_path)

        assert _default_cards_json_path() is None


# ── TestLoadFromJson ──────────────────────────────────────────────────────────

class TestLoadFromJson:
    """Tests de _load_from_json."""

    def test_list_format(self, tmp_path, json_cards_list):
        """Formato lista directa: [...] → retorna lista."""
        json_path = tmp_path / "cards.json"
        json_path.write_text(json.dumps(json_cards_list), encoding="utf-8")

        result = LairenAdapter._load_from_json(json_path)
        assert result == json_cards_list

    def test_wrapped_format(self, tmp_path, json_cards_list):
        """Formato envuelto: {"metadata": {...}, "cards": [...]} → retorna cards."""
        wrapped = {"metadata": {"version": "1.0", "count": 1}, "cards": json_cards_list}
        json_path = tmp_path / "cards.json"
        json_path.write_text(json.dumps(wrapped), encoding="utf-8")

        result = LairenAdapter._load_from_json(json_path)
        assert result == json_cards_list

    def test_invalid_format_raises_value_error(self, tmp_path):
        """Formato inválido → ValueError."""
        invalid = {"foo": "bar", "baz": 42}
        json_path = tmp_path / "cards.json"
        json_path.write_text(json.dumps(invalid), encoding="utf-8")

        with pytest.raises(ValueError, match="Invalid JSON format"):
            LairenAdapter._load_from_json(json_path)


# ── TestFromJsonFile ──────────────────────────────────────────────────────────

class TestFromJsonFile:
    """Tests del constructor alternativo from_json_file."""

    def test_creates_adapter_with_cards_from_file(self, tmp_path, json_cards_list):
        """from_json_file carga cartas del archivo y crea el adaptador."""
        json_path = tmp_path / "test_cards.json"
        json_path.write_text(json.dumps(json_cards_list), encoding="utf-8")

        adapter = LairenAdapter.from_json_file(json_path)
        assert isinstance(adapter, LairenAdapter)
        assert len(adapter._cards_data) == len(json_cards_list)
        assert adapter._cards_data[0]["name"] == json_cards_list[0]["name"]


# ── TestNormalizeCard ─────────────────────────────────────────────────────────

class TestNormalizeCard:
    """Tests de normalize_card."""

    def test_maps_all_fields_correctly(self, sample_card_dict):
        """Verifica mapeo completo de campos al modelo CatalogCardData."""
        adapter = LairenAdapter(cards_data=[sample_card_dict])
        result = adapter.normalize_card(sample_card_dict)

        assert isinstance(result, CatalogCardData)
        assert result.canonical_name == "DAÑO ELÉCTRICO"
        assert result.set_code == "BASE"
        assert result.collector_number == "002"
        assert result.rarity == "common"
        assert result.type_line == "Hechizo"
        assert result.oracle_text == "Inflige 2 puntos de daño a cualquier objetivo."
        assert result.mana_cost == "2"
        assert result.cmc == 2.0
        assert result.image_uri == "https://metalairen.com.ar/images/dano-electrico.jpg"
        assert result.image_uri_small == result.image_uri  # misma URL para Lairen
        assert result.is_reprint is False
        assert result.is_digital is False

    def test_game_id_is_lairen(self, sample_card_dict):
        """game_id siempre es 'lairen'."""
        adapter = LairenAdapter(cards_data=[sample_card_dict])
        result = adapter.normalize_card(sample_card_dict)
        assert result.game_id == "lairen"

    def test_released_at_is_date_2024_01_01(self, sample_card_dict):
        """released_at usa la fecha de lanzamiento por defecto de Lairen."""
        adapter = LairenAdapter(cards_data=[sample_card_dict])
        result = adapter.normalize_card(sample_card_dict)
        assert result.released_at == date(2024, 1, 1)

    def test_external_ids_contain_lairen_collector_number(self, sample_card_dict):
        """external_ids["lairen"] contiene el collector_number."""
        adapter = LairenAdapter(cards_data=[sample_card_dict])
        result = adapter.normalize_card(sample_card_dict)
        assert result.external_ids["lairen"] == "002"

    def test_external_ids_contain_slug(self, sample_card_dict):
        """external_ids["slug"] existe y contiene set_code y número."""
        adapter = LairenAdapter(cards_data=[sample_card_dict])
        result = adapter.normalize_card(sample_card_dict)
        assert "slug" in result.external_ids
        slug = result.external_ids["slug"]
        assert "base" in slug
        assert "002" in slug

    def test_slug_normalizes_accented_chars(self, acented_card_dict):
        """Los acentos se eliminan del slug (á→a, é→e, í→i, ó→o, ú→u)."""
        adapter = LairenAdapter(cards_data=[acented_card_dict])
        result = adapter.normalize_card(acented_card_dict)
        slug = result.external_ids["slug"]
        assert "á" not in slug
        assert "é" not in slug
        assert "ó" not in slug

    def test_slug_strips_comma_from_name(self, acented_card_dict):
        """Las comas del nombre de la carta no deben aparecer en el slug."""
        # acented_card_dict tiene name="Yorō, leyenda del fin" con coma
        adapter = LairenAdapter(cards_data=[acented_card_dict])
        result = adapter.normalize_card(acented_card_dict)
        slug = result.external_ids["slug"]
        assert "," not in slug

    def test_slug_no_spaces(self):
        """El slug no debe contener espacios, aunque set_code los tenga."""
        card = {
            "name": "EL GARRUANO, LEYENDA DE HAMRRA",
            "set_code": "TRONO COMPARTIDO",
            "collector_number": "173",
            "rarity": "legendary",
            "type_line": "Criatura Legendaria",
            "oracle_text": "Texto.",
            "mana_cost": "6",
            "cmc": 6.0,
            "attributes": {},
            "image_uri": "https://example.com/garruano.jpg",
        }
        adapter = LairenAdapter(cards_data=[card])
        result = adapter.normalize_card(card)
        slug = result.external_ids["slug"]
        assert " " not in slug
        assert "," not in slug
        assert "trono-compartido" in slug

    def test_attributes_passed_through(self, sample_card_dict):
        """Los atributos específicos de Lairen se preservan en attributes."""
        adapter = LairenAdapter(cards_data=[sample_card_dict])
        result = adapter.normalize_card(sample_card_dict)
        assert result.attributes["element"] == "electricity"
        assert result.attributes["damage"] == 2


# ── TestSearchByName ──────────────────────────────────────────────────────────

class TestSearchByName:
    """Tests de search_by_name."""

    @pytest.mark.asyncio
    async def test_case_insensitive_partial_match(self):
        """Búsqueda insensible a mayúsculas y match parcial."""
        adapter = LairenAdapter()
        results = await adapter.search_by_name("daño")
        assert any("DAÑO ELÉCTRICO" in r["name"] for r in results)

    @pytest.mark.asyncio
    async def test_uppercase_query_matches_uppercase_card(self):
        """Query en mayúsculas encuentra carta en mayúsculas."""
        adapter = LairenAdapter()
        results = await adapter.search_by_name("DAÑO")
        assert len(results) >= 1

    @pytest.mark.asyncio
    async def test_no_match_returns_empty_list(self):
        """Búsqueda sin match devuelve lista vacía."""
        adapter = LairenAdapter()
        results = await adapter.search_by_name("xxxxxxxx_no_existe")
        assert results == []

    @pytest.mark.asyncio
    async def test_filters_by_set_code(self, sample_card_dict):
        """set_code filter restringe resultados al set indicado."""
        other_card = {**sample_card_dict, "name": "Otra Carta", "set_code": "SET2"}
        adapter = LairenAdapter(cards_data=[sample_card_dict, other_card])

        results_base = await adapter.search_by_name("", set_code="BASE")
        results_set2 = await adapter.search_by_name("", set_code="SET2")

        assert all(r["set_code"] == "BASE" for r in results_base)
        assert all(r["set_code"] == "SET2" for r in results_set2)

    @pytest.mark.asyncio
    async def test_set_code_filter_case_insensitive(self, sample_card_dict):
        """set_code filter insensible a mayúsculas."""
        adapter = LairenAdapter(cards_data=[sample_card_dict])
        results = await adapter.search_by_name("daño", set_code="base")
        assert len(results) >= 1


# ── TestFetchBulkData ─────────────────────────────────────────────────────────

class TestFetchBulkData:
    """Tests de fetch_bulk_data."""

    @pytest.mark.asyncio
    async def test_returns_normalized_cards_for_all_hardcoded_data(self, monkeypatch):
        """Devuelve una carta normalizada por cada carta en LAIREN_CARDS."""
        monkeypatch.setattr(
            "catalog_service.adapters.lairen._default_cards_json_path", lambda: None
        )
        adapter = LairenAdapter()
        results = await adapter.fetch_bulk_data()
        assert len(results) == len(LAIREN_CARDS)
        for card in results:
            assert isinstance(card, CatalogCardData)

    @pytest.mark.asyncio
    async def test_skips_cards_that_fail_normalization(self):
        """Si normalize_card lanza excepción para una carta, la omite sin propagar."""
        valid_card = LAIREN_CARDS[0]
        # Carta inválida: name es None, forzará error en slug generation
        invalid_card = {"name": None, "set_code": "BASE", "collector_number": "999"}

        adapter = LairenAdapter(cards_data=[invalid_card, valid_card])
        results = await adapter.fetch_bulk_data()

        # Sólo la carta válida debe estar en el resultado
        assert len(results) == 1
        assert results[0].canonical_name == valid_card["name"]


# ── TestGameCode ──────────────────────────────────────────────────────────────

class TestGameCode:
    """Tests del game_code property."""

    def test_game_code_returns_lairen(self):
        """game_code es siempre 'lairen'."""
        adapter = LairenAdapter()
        assert adapter.game_code == "lairen"


# ── TestContextManager ────────────────────────────────────────────────────────

class TestContextManager:
    """Tests del async context manager."""

    @pytest.mark.asyncio
    async def test_async_context_manager_returns_self(self):
        """__aenter__ devuelve el adaptador."""
        adapter = LairenAdapter()
        async with adapter as ctx:
            assert ctx is adapter

    @pytest.mark.asyncio
    async def test_close_is_noop(self):
        """close() no lanza excepciones (no hay recursos externos)."""
        adapter = LairenAdapter()
        await adapter.close()  # no debe lanzar


# ── TestGetLairenAdapter ──────────────────────────────────────────────────────

class TestGetLairenAdapter:
    """Tests de la factory function."""

    def test_returns_lairen_adapter_instance(self):
        """get_lairen_adapter() devuelve una instancia de LairenAdapter."""
        adapter = get_lairen_adapter()
        assert isinstance(adapter, LairenAdapter)

    def test_adapter_has_cards(self):
        """El adaptador retornado tiene cartas cargadas."""
        adapter = get_lairen_adapter()
        assert len(adapter._cards_data) > 0
