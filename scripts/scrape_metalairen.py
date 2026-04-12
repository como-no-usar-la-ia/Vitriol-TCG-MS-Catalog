#!/usr/bin/env python3
"""Script to scrape Lairen TCG cards from metalairen.com.ar.

This script extracts card data from the metalairen.com.ar website,
which embeds card data as JSON in the HTML via Next.js SSR.

Usage:
    python scripts/scrape_metalairen.py [--output FILE] [--verbose]

Output:
    JSON file with all Lairen cards in a format compatible with LairenAdapter
"""

import argparse
import json
import logging
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

from fix_lairen_accents import fix_text as _fix_accents

import requests
from bs4 import BeautifulSoup

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


# Mapeo de rareza MetaLairen -> formato normalizado
RARITY_MAP = {
    "BRONCE": "common",
    "PLATA": "uncommon",
    "ORO": "rare",
    "DIAMANTE": "mythic",
    "ESMERALDA": "legendary",
}

# Mapeo de tipos MetaLairen -> formato normalizado
TYPE_MAP = {
    "UNIDAD": "Criatura",
    "ACCION": "Hechizo",
    "TESORO": "Artefacto",
    "MONUMENTO": "Encantamiento",
}


def extract_next_data(html_content: str) -> dict[str, Any] | None:
    """Extract Next.js data from HTML.

    Supports both traditional __NEXT_DATA__ and newer self.__next_f format.

    Args:
        html_content: Raw HTML content from the page

    Returns:
        Parsed JSON data or None if not found
    """
    soup = BeautifulSoup(html_content, 'html.parser')

    # Try traditional __NEXT_DATA__ first
    next_data_script = soup.find('script', {'id': '__NEXT_DATA__'})
    if next_data_script:
        try:
            data = json.loads(next_data_script.string)
            logger.debug("Found data in __NEXT_DATA__")
            return data
        except json.JSONDecodeError as e:
            logger.warning(f"Failed to parse __NEXT_DATA__ JSON: {e}")

    # Try newer self.__next_f format (React Server Components)
    logger.debug("Trying self.__next_f format")
    all_scripts = soup.find_all('script')

    for script in all_scripts:
        if not script.string:
            continue

        # Look for self.__next_f.push patterns
        if 'self.__next_f.push' in script.string:
            try:
                # Extract all the pushed data
                data = extract_next_f_data(script.string)
                if data:
                    logger.debug("Found data in self.__next_f")
                    return data
            except Exception as e:
                logger.debug(f"Failed to parse self.__next_f: {e}")
                continue

    logger.error("Could not find Next.js data in HTML")
    return None


def extract_next_f_data(script_content: str) -> dict[str, Any] | None:
    """Extract data from self.__next_f.push() calls.

    The newer Next.js format uses self.__next_f.push([1, "encoded_data"])
    where encoded_data contains JSON strings.

    Args:
        script_content: Content of a script tag

    Returns:
        Extracted data or None
    """
    # Find all self.__next_f.push() calls
    push_pattern = r'self\.__next_f\.push\((\[.*?\])\)'
    matches = re.findall(push_pattern, script_content, re.DOTALL)

    if not matches:
        return None

    # Look for data chunks (typically [1, "..."])
    for match in matches:
        try:
            chunk = json.loads(match)
            if not isinstance(chunk, list) or len(chunk) < 2:
                continue

            # chunk[0] is the chunk type, chunk[1] is the data
            chunk_type, chunk_data = chunk[0], chunk[1]

            if chunk_type != 1:  # Type 1 is data chunks
                continue

            # The data is JSON-encoded within the string
            # Look for "cartas" array or similar
            if "cartas" in chunk_data or "cards" in chunk_data:
                # Extract JSON from the encoded string
                cards_data = extract_cards_from_encoded_string(chunk_data)
                if cards_data:
                    return {"cards": cards_data}

        except (json.JSONDecodeError, ValueError) as e:
            logger.debug(f"Failed to parse chunk: {e}")
            continue

    return None


def extract_cards_from_encoded_string(encoded_str: str) -> list[dict] | None:
    """Extract card array from an encoded string.

    The string may contain JSON with escaped quotes and newlines.
    If the full array can't be parsed, extract individual card objects.

    Args:
        encoded_str: Encoded string containing card data

    Returns:
        List of card dictionaries or None
    """
    # Try to find the cartas array
    # Pattern: "cartas":[{...},{...}]
    cartas_pattern = r'"cartas"\s*:\s*(\[.*?\])'

    # Try to extract with regex first
    match = re.search(cartas_pattern, encoded_str, re.DOTALL)
    if match:
        try:
            cards_json = match.group(1)
            # Replace escaped quotes
            cards_json = cards_json.replace('\\"', '"')
            # Remove extra escaping
            cards_json = cards_json.replace('\\\\', '\\')

            cards = json.loads(cards_json)
            if isinstance(cards, list):
                logger.info(f"Extracted {len(cards)} cards from encoded string")
                return cards
        except json.JSONDecodeError as e:
            logger.debug(f"Failed to parse full cartas array: {e}")
            # Try to extract individual cards instead
            logger.info("Attempting to extract individual card objects...")

    # Fallback: Extract individual card objects using balanced brace matching
    cartas_start = encoded_str.find('"cartas":[')
    if cartas_start == -1:
        logger.error("Could not find 'cartas' array start")
        return None

    # Start parsing from the opening bracket
    array_start = cartas_start + len('"cartas":')
    content = encoded_str[array_start:]

    cards = []
    pos = 0
    while pos < len(content):
        # Find the start of next object
        obj_start = content.find('{', pos)
        if obj_start == -1:
            break

        # Find the matching closing brace
        obj_end = find_matching_brace(content, obj_start)
        if obj_end == -1:
            break

        try:
            # Extract the object JSON
            card_json = content[obj_start:obj_end + 1]
            card = json.loads(card_json)

            # Verify it has the expected fields
            if isinstance(card, dict) and "nombre" in card and "tipo" in card:
                cards.append(card)

        except json.JSONDecodeError as e:
            logger.debug(f"Failed to parse card at position {obj_start}: {e}")

        # Move past this object
        pos = obj_end + 1

        # If we've extracted a reasonable number, stop (avoid infinite loops)
        if len(cards) > 10000:
            logger.warning("Stopping extraction after 10000 cards")
            break

    if cards:
        logger.info(f"Extracted {len(cards)} cards via balanced brace parsing")
        return cards

    return None


def find_matching_brace(text: str, start: int) -> int:
    """Find the index of the closing brace that matches the opening brace at start.

    Args:
        text: String containing braces
        start: Index of opening brace

    Returns:
        Index of matching closing brace, or -1 if not found
    """
    if start >= len(text) or text[start] != '{':
        return -1

    depth = 0
    in_string = False
    escape = False

    for i in range(start, len(text)):
        char = text[i]

        if escape:
            escape = False
            continue

        if char == '\\':
            escape = True
            continue

        if char == '"':
            in_string = not in_string
            continue

        if not in_string:
            if char == '{':
                depth += 1
            elif char == '}':
                depth -= 1
                if depth == 0:
                    return i

    return -1


def normalize_card(raw_card: dict[str, Any]) -> dict[str, Any]:
    """Convert MetaLairen card format to LairenAdapter format.

    MetaLairen card structure:
    {
      "id": 8,
      "nombre": "AGUA EN EL DESIERTO",
      "tipo": "ACCION",  # UNIDAD, ACCION, TESORO, MONUMENTO
      "subtipo1": null,
      "subtipo2": null,
      "subtipo3": "RAPIDA",
      "subtipo4": null,
      "supertipo": null,
      "rareza": "BRONCE",  # BRONCE, PLATA, ORO, DIAMANTE, ESMERALDA
      "coste": 1,
      "expansion": "PACTO SECRETO",
      "imagen": "https://...",
      "text": "El jugador objetivo gana 5 vidas.",
      "costeBoveda": null,
      "prohibida": true,
      "idLairen": 57
    }

    Args:
        raw_card: Raw card data from MetaLairen

    Returns:
        Normalized card dictionary
    """
    # Extract base fields (handle None values)
    name = _fix_accents((raw_card.get("nombre") or "").strip())
    card_type = raw_card.get("tipo") or "UNIDAD"
    rarity = raw_card.get("rareza") or "BRONCE"
    cost = raw_card.get("coste") or 0
    expansion = raw_card.get("expansion") or "BASE"
    text = _fix_accents(raw_card.get("text") or "")
    image_url = raw_card.get("imagen") or ""

    # Build subtypes list (subtipo1, subtipo2, subtipo3, subtipo4)
    subtypes = []
    for i in range(1, 5):
        subtype = raw_card.get(f"subtipo{i}")
        if subtype and str(subtype).strip():
            subtypes.append(str(subtype).strip())

    # Build type line
    type_line = TYPE_MAP.get(card_type, card_type)
    if subtypes:
        type_line += " - " + " ".join(subtypes)

    # Extract power/defense from text if it's a creature
    power = None
    defense = None
    if card_type == "UNIDAD":
        # Try to extract P/D from the card text (if present)
        # Format is usually at the end, like "2/3"
        pd_match = re.search(r'(\d+)/(\d+)', text)
        if pd_match:
            power = int(pd_match.group(1))
            defense = int(pd_match.group(2))

    # Build attributes dict
    attributes = {
        "original_type": card_type,
        "subtypes": subtypes,
        "expansion": expansion,
        "metalairen_id": raw_card.get("id"),
        "id_lairen": raw_card.get("idLairen"),
        "prohibited": raw_card.get("prohibida", False),
    }

    # Add power/defense if present
    if power is not None:
        attributes["power"] = power
    if defense is not None:
        attributes["defense"] = defense

    # Add vault cost if present (for treasures)
    vault_cost = raw_card.get("costeBoveda")
    if vault_cost is not None:
        attributes["vault_cost"] = vault_cost

    # Add supertype if present
    supertype = raw_card.get("supertipo")
    if supertype:
        attributes["supertype"] = supertype

    # Normalize collector number (pad to 3 digits)
    collector_num = raw_card.get("id", 0)
    collector_number = f"{collector_num:03d}"

    # Build external IDs
    external_ids = {}
    if raw_card.get("id"):
        external_ids["metalairen"] = str(raw_card["id"])
    if raw_card.get("idLairen"):
        external_ids["lairen"] = str(raw_card["idLairen"])

    # Create slug from name
    slug = name.lower()
    # Remove accents and special characters
    slug = slug.replace("á", "a").replace("é", "e").replace("í", "i")
    slug = slug.replace("ó", "o").replace("ú", "u").replace("ñ", "n")
    slug = re.sub(r'[^a-z0-9]+', '-', slug).strip('-')
    external_ids["slug"] = slug

    return {
        "name": name,
        "set_code": expansion,
        "collector_number": collector_number,
        "rarity": RARITY_MAP.get(rarity, "common"),
        "type_line": type_line,
        "oracle_text": text,
        "mana_cost": str(cost) if cost else None,
        "cmc": float(cost) if cost else 0.0,
        "attributes": attributes,
        "image_uri": image_url,
        "external_ids": external_ids,
    }


def scrape_metalairen(url: str = "https://metalairen.com.ar") -> list[dict[str, Any]]:
    """Scrape all cards from metalairen.com.ar.

    Args:
        url: Base URL of the MetaLairen site

    Returns:
        List of normalized card dictionaries
    """
    logger.info(f"Fetching cards from {url}")

    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
    except requests.RequestException as e:
        logger.error(f"Failed to fetch {url}: {e}")
        return []

    # Extract Next.js data
    next_data = extract_next_data(response.text)
    if not next_data:
        return []

    # Navigate the Next.js data structure to find cards
    try:
        # If data is already in the expected format (from self.__next_f)
        if "cards" in next_data:
            raw_cards = next_data["cards"]
            logger.info(f"Found cards directly in data")
        else:
            # Try traditional pageProps structure
            page_props = next_data.get("props", {}).get("pageProps", {})

            # Try different possible keys where cards might be stored
            raw_cards = None
            for key in ["cards", "cartas", "allCards", "initialCards", "data"]:
                if key in page_props:
                    raw_cards = page_props[key]
                    logger.info(f"Found cards in pageProps.{key}")
                    break

            if raw_cards is None:
                # Try to find cards in any nested structure
                logger.warning("Cards not found in expected location, searching deeper...")
                # Recursively search for arrays that look like card data
                raw_cards = find_cards_in_data(next_data)

        if not raw_cards:
            logger.error("Could not find card data in Next.js data")
            available_keys = list(next_data.keys()) if isinstance(next_data, dict) else []
            logger.debug(f"Available keys: {available_keys}")
            return []

        logger.info(f"Found {len(raw_cards)} raw cards")

        # Normalize all cards
        normalized_cards = []
        for raw_card in raw_cards:
            try:
                normalized = normalize_card(raw_card)
                normalized_cards.append(normalized)
            except Exception as e:
                logger.warning(f"Failed to normalize card {raw_card.get('nombre', 'unknown')}: {e}")

        logger.info(f"Successfully normalized {len(normalized_cards)} cards")
        return normalized_cards

    except Exception as e:
        logger.error(f"Error processing Next.js data: {e}")
        return []


def find_cards_in_data(data: Any, depth: int = 0, max_depth: int = 5) -> list[dict] | None:
    """Recursively search for card data in nested structures.

    Args:
        data: Data to search
        depth: Current recursion depth
        max_depth: Maximum recursion depth

    Returns:
        List of cards if found, None otherwise
    """
    if depth > max_depth:
        return None

    if isinstance(data, list) and len(data) > 0:
        # Check if this looks like a list of cards
        first_item = data[0]
        if isinstance(first_item, dict) and "nombre" in first_item:
            return data

    if isinstance(data, dict):
        for value in data.values():
            result = find_cards_in_data(value, depth + 1, max_depth)
            if result:
                return result

    return None


def save_cards(cards: list[dict[str, Any]], output_path: Path) -> None:
    """Save cards to JSON file.

    Args:
        cards: List of normalized cards
        output_path: Path to output JSON file
    """
    from datetime import datetime, timezone

    output_data = {
        "metadata": {
            "source": "metalairen.com.ar",
            "scraped_at": datetime.now(timezone.utc).isoformat(),
            "card_count": len(cards),
            "version": "1.0.0",
        },
        "cards": cards,
    }

    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", encoding="utf-8") as f:
        json.dump(output_data, f, indent=2, ensure_ascii=False)

    logger.info(f"Saved {len(cards)} cards to {output_path}")


def main() -> int:
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Scrape Lairen TCG cards from metalairen.com.ar"
    )
    parser.add_argument(
        "--output",
        "-o",
        type=Path,
        default=Path(__file__).parent.parent / "data" / "lairen_cards.json",
        help="Output JSON file path",
    )
    parser.add_argument(
        "--url",
        "-u",
        default="https://metalairen.com.ar",
        help="MetaLairen URL to scrape",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="Enable verbose logging",
    )

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # Scrape cards
    cards = scrape_metalairen(args.url)

    if not cards:
        logger.error("No cards were scraped")
        return 1

    # Save to file
    save_cards(cards, args.output)

    # Print summary
    print(f"\n{'='*60}")
    print(f"Scraped {len(cards)} cards from metalairen.com.ar")
    print(f"Output: {args.output}")
    print(f"{'='*60}\n")

    # Print some stats
    rarities = {}
    types = {}
    expansions = {}

    for card in cards:
        rarity = card.get("rarity", "unknown")
        rarities[rarity] = rarities.get(rarity, 0) + 1

        card_type = card.get("type_line", "Unknown").split(" - ")[0]
        types[card_type] = types.get(card_type, 0) + 1

        expansion = card.get("set_code", "unknown")
        expansions[expansion] = expansions.get(expansion, 0) + 1

    print("By Rarity:")
    for rarity, count in sorted(rarities.items()):
        print(f"  {rarity}: {count}")

    print("\nBy Type:")
    for card_type, count in sorted(types.items()):
        print(f"  {card_type}: {count}")

    print("\nBy Expansion:")
    for expansion, count in sorted(expansions.items()):
        print(f"  {expansion}: {count}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
