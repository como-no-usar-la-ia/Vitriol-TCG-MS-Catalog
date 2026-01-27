#!/usr/bin/env python3
"""Simple script to test Scryfall import functionality."""

import asyncio
import logging
from sqlalchemy import select

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def test_scryfall_fetch():
    """Test fetching cards from Scryfall."""
    import sys
    sys.path.insert(0, "/home/desarrollador/ProyectoMagicTCG/microservices/catalog/src")

    from catalog_service.adapters.scryfall import ScryfallAdapter

    adapter = ScryfallAdapter()

    try:
        logger.info("Testing Scryfall bulk data fetch...")

        # Just get the bulk info, not the full data
        bulk_info = await adapter._client.get_bulk_data_types()

        logger.info(f"Available bulk data types:")
        for item in bulk_info.get("data", []):
            logger.info(f"  - {item.get('type')}: {item.get('name')} ({item.get('object', 'N/A')})")

    finally:
        await adapter.close()


async def test_scryfall_search():
    """Test searching cards on Scryfall."""
    import sys
    sys.path.insert(0, "/home/desarrollador/ProyectoMagicTCG/microservices/catalog/src")

    from catalog_service.adapters.scryfall import ScryfallAdapter

    adapter = ScryfallAdapter()

    try:
        # Test with a common card that should exist
        logger.info("Testing Scryfall search for 'Lightning Bolt'...")
        results = await adapter.search_by_name("Lightning Bolt")

        logger.info(f"Found {len(results)} results:")
        for card in results[:3]:
            logger.info(f"  - {card.get('name')} ({card.get('set')}) - {card.get('rarity')}")

    finally:
        await adapter.close()


async def test_normalize_card():
    """Test normalizing a Scryfall card."""
    import sys
    sys.path.insert(0, "/home/desarrollador/ProyectoMagicTCG/microservices/catalog/src")

    from catalog_service.adapters.scryfall import ScryfallAdapter

    adapter = ScryfallAdapter()

    # Example Scryfall card data (simplified)
    test_card = {
        "id": "test-id-123",
        "oracle_id": "test-oracle-123",
        "name": "Black Lotus",
        "set": "LEA",
        "set_name": "Limited Edition Alpha",
        "collector_number": "232",
        "rarity": "rare",
        "type_line": "Artifact",
        "oracle_text": "{T}, Sacrifice Black Lotus: Add three mana of any one color.",
        "mana_cost": "{0}",
        "cmc": 0.0,
        "colors": [],
        "color_identity": [],
        "released_at": "1993-08-05",
        "reprint": False,
        "digital": False,
        "image_uris": {
            "small": "https://cards.scryfall.io/small/front/1/2/123.jpg",
            "normal": "https://cards.scryfall.io/normal/front/1/2/123.jpg",
            "large": "https://cards.scryfall.io/large/front/1/2/123.jpg",
        },
    }

    normalized = adapter.normalize_card(test_card)

    logger.info(f"Normalized card:")
    logger.info(f"  Name: {normalized.canonical_name}")
    logger.info(f"  Set: {normalized.set_code} #{normalized.collector_number}")
    logger.info(f"  Rarity: {normalized.rarity}")
    logger.info(f"  Type: {normalized.type_line}")
    logger.info(f"  External IDs: {normalized.external_ids}")
    logger.info(f"  Attributes: {list(normalized.attributes.keys())}")


if __name__ == "__main__":
    import sys

    if len(sys.argv) > 1:
        test = sys.argv[1]
        if test == "fetch":
            asyncio.run(test_scryfall_fetch())
        elif test == "search":
            asyncio.run(test_scryfall_search())
        elif test == "normalize":
            asyncio.run(test_normalize_card())
        else:
            print(f"Unknown test: {test}")
            print("Available: fetch, search, normalize")
    else:
        print("Usage: python test_import.py [fetch|search|normalize]")
        asyncio.run(test_normalize_card())  # Default test
