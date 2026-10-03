"""Lairen TCG adapter for manual catalog import.

Lairen TCG is an Argentine trading card game (lairentcg.com.ar).
Since there is no public API, this adapter uses static card data
that can be manually curated from metalairen.com.ar and official sources.

Card data sourced from:
- https://metalairen.com.ar (community site with card images and names)
- https://lairentcg.com.ar (official site)

Usage:
    # Automatically loads from data/lairen_cards.json if available,
    # falls back to hardcoded cards if not
    adapter = get_lairen_adapter()

    # Or load from custom JSON file
    adapter = LairenAdapter.from_json_file(Path("custom_cards.json"))

    # Or use hardcoded cards only
    adapter = LairenAdapter(cards_data=LAIREN_CARDS)
"""

import json
import logging
from datetime import date
from pathlib import Path
from typing import Any

from catalog_service.adapters.base import CatalogCardData, GameAdapter

logger = logging.getLogger(__name__)

# Static card data for Lairen TCG
# This data can be expanded by scraping/extracting from metalairen.com.ar
# or manually curated from official sources
LAIREN_CARDS = [
    {
        "name": "Yorō, leyenda del fin",
        "set_code": "BASE",
        "collector_number": "001",
        "rarity": "legendary",
        "type_line": "Criatura Legendaria",
        "oracle_text": "Cuando Yorō entre al campo, destruye otra criatura objetivo.",
        "mana_cost": "5",
        "cmc": 5.0,
        "attributes": {
            "element": "darkness",
            "power": 5,
            "defense": 5,
            "effect_type": "destruction",
        },
        "image_uri": "https://metalairen.com.ar/images/yoro-leyenda-del-fin.jpg",
    },
    {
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
    },
    {
        "name": "ORÁCULO DEL DESTINO",
        "set_code": "BASE",
        "collector_number": "003",
        "rarity": "rare",
        "type_line": "Hechizo",
        "oracle_text": "Roba 3 cartas. Luego descarta 1 carta.",
        "mana_cost": "3",
        "cmc": 3.0,
        "attributes": {
            "element": "light",
            "cards_drawn": 3,
            "cards_discarded": 1,
            "effect_type": "card_advantage",
        },
        "image_uri": "https://metalairen.com.ar/images/oraculo-del-destino.jpg",
    },
    {
        "name": "RITUAL DE NEGACIÓN",
        "set_code": "BASE",
        "collector_number": "004",
        "rarity": "uncommon",
        "type_line": "Interrupción",
        "oracle_text": "Contrarresta el hechizo o habilidad objetivo.",
        "mana_cost": "2",
        "cmc": 2.0,
        "attributes": {
            "element": "arcane",
            "effect_type": "counter",
        },
        "image_uri": "https://metalairen.com.ar/images/ritual-de-negacion.jpg",
    },
    {
        "name": "AVANZADA CORAL LIGERO",
        "set_code": "BASE",
        "collector_number": "005",
        "rarity": "common",
        "type_line": "Criatura",
        "oracle_text": "Puede atacar en el turno en que es jugada.",
        "mana_cost": "2",
        "cmc": 2.0,
        "attributes": {
            "element": "light",
            "power": 2,
            "defense": 1,
            "keywords": ["haste"],
            "effect_type": "haste",
        },
        "image_uri": "https://metalairen.com.ar/images/avanzada-coral-ligero.jpg",
    },
    {
        "name": "ERUDITO CORAL",
        "set_code": "BASE",
        "collector_number": "006",
        "rarity": "uncommon",
        "type_line": "Criatura",
        "oracle_text": "Al comienzo de tu turno, roba una carta adicional.",
        "mana_cost": "3",
        "cmc": 3.0,
        "attributes": {
            "element": "light",
            "power": 1,
            "defense": 3,
            "effect_type": "card_draw",
        },
        "image_uri": "https://metalairen.com.ar/images/erudito-coral.jpg",
    },
    {
        "name": "INVESTIGANDO LA HISTORIA",
        "set_code": "BASE",
        "collector_number": "007",
        "rarity": "common",
        "type_line": "Hechizo",
        "oracle_text": "Mira las 3 cartas superiores de tu baraja. Pon una en tu mano y las demás en la parte superior en cualquier orden.",
        "mana_cost": "1",
        "cmc": 1.0,
        "attributes": {
            "element": "neutral",
            "cards_seen": 3,
            "cards_to_hand": 1,
            "effect_type": "selection",
        },
        "image_uri": "https://metalairen.com.ar/images/investigando-la-historia.jpg",
    },
    {
        "name": "INVOCAR LA SOLUCIÓN",
        "set_code": "BASE",
        "collector_number": "008",
        "rarity": "rare",
        "type_line": "Hechizo",
        "oracle_text": "Busca en tu baraja una carta de criatura y ponla en el campo.",
        "mana_cost": "4",
        "cmc": 4.0,
        "attributes": {
            "element": "arcane",
            "effect_type": "tutor",
            "target": "creature",
        },
        "image_uri": "https://metalairen.com.ar/images/invocar-la-solucion.jpg",
    },
    {
        "name": "TRIDENTE DE THALASSOR",
        "set_code": "BASE",
        "collector_number": "009",
        "rarity": "rare",
        "type_line": "Artefacto - Equipamiento",
        "oracle_text": "La criatura equipada gana +2/+0 y tiene la habilidad de atravesar.",
        "mana_cost": "2",
        "cmc": 2.0,
        "attributes": {
            "element": "water",
            "power_bonus": 2,
            "defense_bonus": 0,
            "keywords": ["equip"],
            "effect_type": "buff",
        },
        "image_uri": "https://metalairen.com.ar/images/tridente-de-thalassor.jpg",
    },
    {
        "name": "CONDENADO A OTRA DIMENSIÓN",
        "set_code": "BASE",
        "collector_number": "010",
        "rarity": "uncommon",
        "type_line": "Hechizo de Destierro",
        "oracle_text": "Destierra la criatura objetivo. No puede regresar del cementerio.",
        "mana_cost": "3",
        "cmc": 3.0,
        "attributes": {
            "element": "darkness",
            "effect_type": "exile",
        },
        "image_uri": "https://metalairen.com.ar/images/condenado-a-otra-dimension.jpg",
    },
    {
        "name": "FERVOR DE LA BATALLA",
        "set_code": "BASE",
        "collector_number": "011",
        "rarity": "common",
        "type_line": "Golpe de Batalla",
        "oracle_text": "Todas las criaturas que controles ganean +1/+1 hasta el final del turno.",
        "mana_cost": "2",
        "cmc": 2.0,
        "attributes": {
            "element": "fire",
            "power_bonus": 1,
            "defense_bonus": 1,
            "effect_type": "buff_all",
        },
        "image_uri": "https://metalairen.com.ar/images/fervor-de-la-batalla.jpg",
    },
    {
        "name": "FLOR DE HIEDRA",
        "set_code": "BASE",
        "collector_number": "012",
        "rarity": "uncommon",
        "type_line": "Criatura Vegetal",
        "oracle_text": "Defensa. Al ser destruida, puede generar dos tokens de Hiedra 1/1.",
        "mana_cost": "2",
        "cmc": 2.0,
        "attributes": {
            "element": "nature",
            "power": 0,
            "defense": 4,
            "keywords": ["defender"],
            "tokens": {"count": 2, "power": 1, "defense": 1},
            "effect_type": "token_generation",
        },
        "image_uri": "https://metalairen.com.ar/images/flor-de-hiedra.jpg",
    },
    {
        "name": "HUEVO DE DRAGÓN",
        "set_code": "BASE",
        "collector_number": "013",
        "rarity": "rare",
        "type_line": "Criatura - Huevo",
        "oracle_text": "Al comienzo de tu tercer turno después de jugar esta carta, se transforma en un Dragón de Fuego 4/4.",
        "mana_cost": "3",
        "cmc": 3.0,
        "attributes": {
            "element": "fire",
            "power": 0,
            "defense": 3,
            "transform_turn": 3,
            "transform_into": {"name": "Dragón de Fuego", "power": 4, "defense": 4},
            "effect_type": "transform",
        },
        "image_uri": "https://metalairen.com.ar/images/huevo-de-dragon.jpg",
    },
    {
        "name": "HUEVOS DE PANTANO",
        "set_code": "BASE",
        "collector_number": "014",
        "rarity": "common",
        "type_line": "Hechizo",
        "oracle_text": "Genera dos tokens de Criatura de Pantano 1/1.",
        "mana_cost": "2",
        "cmc": 2.0,
        "attributes": {
            "element": "water",
            "tokens": {"count": 2, "power": 1, "defense": 1},
            "effect_type": "token_generation",
        },
        "image_uri": "https://metalairen.com.ar/images/huevos-de-pantano.jpg",
    },
    {
        "name": "MALEFICIO DE LA MISERIA",
        "set_code": "BASE",
        "collector_number": "015",
        "rarity": "uncommon",
        "type_line": "Maldición",
        "oracle_text": "El jugador objetivo pierde 2 puntos de vida cada vez que juegue una carta.",
        "mana_cost": "3",
        "cmc": 3.0,
        "attributes": {
            "element": "darkness",
            "life_loss": 2,
            "trigger": "cast",
            "effect_type": "curse",
        },
        "image_uri": "https://metalairen.com.ar/images/maleficio-de-la-miseria.jpg",
    },
    {
        "name": "NUBE DE DESTRUCCIÓN",
        "set_code": "BASE",
        "collector_number": "016",
        "rarity": "rare",
        "type_line": "Hechizo de Área",
        "oracle_text": "Inflige 2 puntos de daño a todas las criaturas y jugadores.",
        "mana_cost": "4",
        "cmc": 4.0,
        "attributes": {
            "element": "storm",
            "damage": 2,
            "effect_type": "aoe_damage",
        },
        "image_uri": "https://metalairen.com.ar/images/nube-de-destruccion.jpg",
    },
    {
        "name": "VENDAJE DE GUERRA",
        "set_code": "BASE",
        "collector_number": "017",
        "rarity": "common",
        "type_line": "Hechizo Instantáneo",
        "oracle_text": "La criatura objetivo gana +3/+3 hasta el final del turno.",
        "mana_cost": "2",
        "cmc": 2.0,
        "attributes": {
            "element": "light",
            "power_bonus": 3,
            "defense_bonus": 3,
            "effect_type": "buff_instant",
        },
        "image_uri": "https://metalairen.com.ar/images/vendaje-de-guerra.jpg",
    },
]


def _default_cards_json_path() -> Path | None:
    """Primer lairen_cards.json existente entre CWD y el layout fuente."""
    candidates = [
        Path.cwd() / "data" / "lairen_cards.json",
        Path(__file__).parent.parent.parent / "data" / "lairen_cards.json",
    ]
    return next((path for path in candidates if path.exists()), None)


class LairenAdapter(GameAdapter):
    """Lairen TCG adapter using static/manual card data.

    Since Lairen TCG has no public API, card data is manually curated
    from metalairen.com.ar and official sources.

    To update the card catalog:
    1. Run the scraper: `python scripts/scrape_metalairen.py`
    2. The adapter will automatically load from data/lairen_cards.json
    3. Import into catalog: `catalog-service import-catalog --game lairen`

    Alternative methods:
    - Manually edit LAIREN_CARDS list in this file (for small updates)
    - Contact Lairen developers (correo-redactado@example.invalid) for official API access
    """

    GAME_ID = "lairen"  # Will be resolved to UUID from game table

    def __init__(self, cards_data: list[dict[str, Any]] | None = None) -> None:
        """Initialize the Lairen adapter.

        Args:
            cards_data: Optional custom card data. Uses LAIREN_CARDS by default.
                       If None, attempts to load from data/lairen_cards.json
        """
        if cards_data is None:
            # Try to load from JSON file first. Se sondea CWD primero para que
            # funcione igual desde el repo que con el paquete instalado en la
            # imagen (WORKDIR /app con data/ copiada ahí).
            json_path = _default_cards_json_path()
            if json_path is not None:
                logger.info(f"Loading Lairen cards from {json_path}")
                try:
                    cards_data = self._load_from_json(json_path)
                    logger.info(f"Loaded {len(cards_data)} cards from JSON file")
                except Exception as e:
                    logger.warning(f"Failed to load from JSON, using hardcoded cards: {e}")
                    cards_data = LAIREN_CARDS
            else:
                logger.info("No JSON file found, using hardcoded cards")
                cards_data = LAIREN_CARDS

        self._cards_data = cards_data

    @staticmethod
    def _load_from_json(json_path: Path) -> list[dict[str, Any]]:
        """Load cards from JSON file.

        Args:
            json_path: Path to JSON file (output of scrape_metalairen.py)

        Returns:
            List of card dictionaries

        Raises:
            ValueError: If JSON format is invalid
        """
        with json_path.open("r", encoding="utf-8") as f:
            data = json.load(f)

        # Handle both formats:
        # - Direct list of cards: [{"name": ...}, ...]
        # - Wrapped format: {"metadata": {...}, "cards": [...]}
        if isinstance(data, list):
            return data
        elif isinstance(data, dict) and "cards" in data:
            return data["cards"]
        else:
            raise ValueError("Invalid JSON format: expected list or object with 'cards' key")

    @classmethod
    def from_json_file(cls, json_path: Path) -> "LairenAdapter":
        """Create adapter from a JSON file.

        Args:
            json_path: Path to JSON file containing card data

        Returns:
            LairenAdapter instance with cards loaded from file
        """
        cards_data = cls._load_from_json(json_path)
        return cls(cards_data=cards_data)

    @property
    def game_code(self) -> str:
        return "lairen"

    async def fetch_bulk_data(self) -> list[CatalogCardData]:
        """Return all Lairen cards from static data.

        Since there's no API, this simply normalizes the static card list.
        """
        normalized = []
        for card in self._cards_data:
            try:
                normalized.append(self.normalize_card(card))
            except Exception as e:
                logger.warning(f"Failed to normalize Lairen card {card.get('name')}: {e}")

        logger.info(f"Normalized {len(normalized)} Lairen cards for catalog")
        return normalized

    async def search_by_name(
        self, query: str, set_code: str | None = None
    ) -> list[dict[str, Any]]:
        """Search for Lairen cards by name.

        Args:
            query: Card name or partial name (case-insensitive)
            set_code: Optional set code filter (Lairen currently uses 'BASE')

        Returns:
            List of matching card dictionaries
        """
        query_lower = query.lower()

        results = []
        for card in self._cards_data:
            # Filter by set_code if specified
            if set_code and card.get("set_code", "").lower() != set_code.lower():
                continue

            # Check if query matches card name
            if query_lower in card.get("name", "").lower():
                results.append(card)

        return results

    def normalize_card(self, raw_card: dict[str, Any]) -> CatalogCardData:
        """Convert a Lairen card dict to CatalogCardData.

        Lairen card fields:
        - name: Card name
        - set_code: Set identifier
        - collector_number: Card number in set
        - rarity: common, uncommon, rare, legendary
        - type_line: Card type (Criatura, Hechizo, etc.)
        - oracle_text: Card text/effect
        - mana_cost: Mana cost
        - cmc: Converted mana cost
        - attributes: Lairen-specific attributes (element, power, defense, etc.)
        - image_uri: Card image URL
        """
        # Build external IDs (Lairen doesn't have external IDs like Scryfall)
        external_ids: dict[str, str] = {
            "lairen": raw_card.get("collector_number", ""),
        }

        # Use the card name as a unique identifier (include set_code to avoid duplicates)
        card_name = raw_card.get("name", "")
        set_code = raw_card.get("set_code", "BASE")
        collector_number = raw_card.get("collector_number", "000")
        if card_name:
            # Create a unique slug: name-setcode-number
            # Limpiar comas y reemplazar espacios con guiones en nombre y set_code
            base_slug = (
                card_name.lower()
                .replace(",", "")
                .replace(" ", "-")
                .replace("á", "a").replace("é", "e").replace("í", "i")
                .replace("ó", "o").replace("ú", "u")
            )
            set_code_slug = set_code.lower().replace(" ", "-")
            external_ids["slug"] = f"{base_slug}-{set_code_slug}-{collector_number}"

        return CatalogCardData(
            game_id=self.GAME_ID,
            canonical_name=card_name,
            set_code=raw_card.get("set_code", "BASE"),
            collector_number=raw_card.get("collector_number", "000"),
            rarity=raw_card.get("rarity"),
            type_line=raw_card.get("type_line"),
            oracle_text=raw_card.get("oracle_text"),
            mana_cost=raw_card.get("mana_cost"),
            cmc=raw_card.get("cmc"),
            image_uri=raw_card.get("image_uri"),
            image_uri_small=raw_card.get("image_uri"),  # Lairen uses same URL for now
            released_at=date(2024, 1, 1),  # Default release date (Lairen launched ~2024)
            is_reprint=False,
            is_digital=False,
            attributes=raw_card.get("attributes", {}),
            external_ids=external_ids,
        )

    async def close(self) -> None:
        """No-op for Lairen adapter (no external resources)."""
        pass

    async def __aenter__(self) -> "LairenAdapter":
        return self

    async def __aexit__(self, *args: Any) -> None:
        pass


def get_lairen_adapter() -> LairenAdapter:
    """Factory function to get a Lairen adapter instance.

    Automatically loads from data/lairen_cards.json if available,
    falls back to hardcoded cards if not.

    Returns:
        LairenAdapter instance with card data loaded
    """
    return LairenAdapter()
