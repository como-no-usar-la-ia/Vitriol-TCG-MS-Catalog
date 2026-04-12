#!/usr/bin/env python3
"""Corrige acentos faltantes en los nombres y textos de cartas de Lairen.

MetaLairen tiene búsqueda que ignora acentos, por lo que muchas cartas
en su sitio aparecen sin tildes. Este script corrige el JSON existente.

Uso:
    python scripts/fix_lairen_accents.py [--dry-run]
"""

import argparse
import json
import re
import sys
from collections.abc import Callable
from pathlib import Path

# Diccionario de correcciones: palabra SIN tilde → palabra CON tilde
# Solo palabras que realmente aparecen en los datos de Lairen.
# No incluye nombres propios de personajes (ALDEBARAN, AUGUSTUS, etc.)
ACCENT_MAP: dict[str, str] = {
    # -CIÓN (terminadas en N agudas con diptongo -ión)
    "ABOMINACION": "ABOMINACIÓN",
    "ABSORCION": "ABSORCIÓN",
    "ADIVINACION": "ADIVINACIÓN",
    "APARICION": "APARICIÓN",
    "BENDICION": "BENDICIÓN",
    "CANCELACION": "CANCELACIÓN",
    "COMBUSTION": "COMBUSTIÓN",
    "CONCESION": "CONCESIÓN",
    "CONSTRUCCION": "CONSTRUCCIÓN",
    "CREACION": "CREACIÓN",
    "CURACION": "CURACIÓN",
    "DESTRUCCION": "DESTRUCCIÓN",
    "DIMENSION": "DIMENSIÓN",
    "DISCRECION": "DISCRECIÓN",
    "EJECUCION": "EJECUCIÓN",
    "ELECCION": "ELECCIÓN",
    "ENCARNACION": "ENCARNACIÓN",
    "EROSION": "EROSIÓN",
    "ERUPCION": "ERUPCIÓN",
    "EVOCACION": "EVOCACIÓN",
    "INFECCION": "INFECCIÓN",
    "INSPIRACION": "INSPIRACIÓN",
    "INTENCION": "INTENCIÓN",
    "INVESTIGACION": "INVESTIGACIÓN",
    "INVOCACION": "INVOCACIÓN",
    "LEVITACION": "LEVITACIÓN",
    "MANIPULACION": "MANIPULACIÓN",
    "MIGRACION": "MIGRACIÓN",
    "NEGACION": "NEGACIÓN",
    "PACIFICACION": "PACIFICACIÓN",
    "PLANIFICACION": "PLANIFICACIÓN",
    "PORTACION": "PORTACIÓN",
    "POSESION": "POSESIÓN",
    "PREPARACION": "PREPARACIÓN",
    "PROTECCION": "PROTECCIÓN",
    "RESURRECCION": "RESURRECCIÓN",
    "REVOLUCION": "REVOLUCIÓN",
    "SALVACION": "SALVACIÓN",
    "SOLUCION": "SOLUCIÓN",
    "TRADICION": "TRADICIÓN",
    "TRANSMUTACION": "TRANSMUTACIÓN",
    "TRIPULACION": "TRIPULACIÓN",
    "UNION": "UNIÓN",
    "VISION": "VISIÓN",
    # Agudas terminadas en N (distintas de -ión)
    "ARLEQUIN": "ARLEQUÍN",
    "ARPON": "ARPÓN",
    "CAMPEON": "CAMPEÓN",
    "CAPITAN": "CAPITÁN",
    "CICLON": "CICLÓN",
    "CORAZON": "CORAZÓN",
    "DRAGON": "DRAGÓN",
    "ESPADACHIN": "ESPADACHÍN",
    "GLOTON": "GLOTÓN",
    "GUARDIAN": "GUARDIÁN",
    "LADRON": "LADRÓN",
    "PALADIN": "PALADÍN",
    "TIBURON": "TIBURÓN",
    "TITAN": "TITÁN",
    # Agudas terminadas en vocal (stress en última, default es penúltima)
    "AQUI": "AQUÍ",
    "RUBI": "RUBÍ",
    # Llanas con tilde (terminan en consonante ≠ N/S, pero el stress NO es en la última)
    "ANGEL": "ÁNGEL",
    "ARBOL": "ÁRBOL",
    "ARBOLES": "ÁRBOLES",
    "CALIZ": "CÁLIZ",
    "LIDER": "LÍDER",
    # Esdrújulas (stress en antepenúltima — siempre llevan tilde)
    "ACUATICA": "ACUÁTICA",
    "ANEMONA": "ANÉMONA",
    "BRUJULA": "BRÚJULA",
    "CADAVERES": "CADÁVERES",
    "CATASTROFE": "CATÁSTROFE",
    "CORPOREA": "CORPÓREA",
    "CREPUSCULO": "CREPÚSCULO",
    "DIPLOMATICO": "DIPLOMÁTICO",
    "DISCIPULO": "DISCÍPULO",
    "ELECTRICO": "ELÉCTRICO",
    "ENERGETICO": "ENERGÉTICO",
    "ESPONTANEA": "ESPONTÁNEA",
    "ESPIRITU": "ESPÍRITU",
    "FANATICO": "FANÁTICO",
    "FRENETICO": "FRENÉTICO",
    "GENERICO": "GENÉRICO",
    "HEROE": "HÉROE",
    "HEROES": "HÉROES",
    "MAGICA": "MÁGICA",
    "MAGICO": "MÁGICO",
    "NECROPOLIS": "NECRÓPOLIS",
    "ORACULO": "ORÁCULO",
    "PETALOS": "PÉTALOS",
    "SATIRA": "SÁTIRA",
    "TACTICAS": "TÁCTICAS",
    "TACTICO": "TÁCTICO",
    "VORTICE": "VÓRTICE",
    # Hiatos (ÍA, ÍE — vocal átona + vocal tónica, no diptongo)
    "CAIDA": "CAÍDA",
    "CACERIA": "CACERÍA",
    "ENERGIA": "ENERGÍA",
    "HEREJIA": "HEREJÍA",
    "HEROINA": "HEROÍNA",
    "MELODIA": "MELODÍA",
    "PROFECIA": "PROFECÍA",
    "PROFECIAS": "PROFECÍAS",
    "SABIDURIA": "SABIDURÍA",
    "VALENTIA": "VALENTÍA",
    "VIGIA": "VIGÍA",
}

# Precalcular versiones en minúsculas y title-case para oracle_text
_LOWER_MAP = {k.lower(): v.lower() for k, v in ACCENT_MAP.items()}
_TITLE_MAP = {k.title(): v.title() for k, v in ACCENT_MAP.items()}


def _make_replacer(mapping: dict[str, str]) -> "Callable[[str], str]":
    """Devuelve una función de reemplazo por palabra completa para un mapping dado."""
    # Ordenar por longitud descendente para evitar reemplazos parciales
    sorted_keys = sorted(mapping.keys(), key=len, reverse=True)
    pattern = re.compile(
        r'\b(' + '|'.join(re.escape(k) for k in sorted_keys) + r')\b'
    )

    def replace(text: str) -> str:
        return pattern.sub(lambda m: mapping[m.group(0)], text)

    return replace


_fix_upper = _make_replacer(ACCENT_MAP)
_fix_lower = _make_replacer(_LOWER_MAP)
_fix_title = _make_replacer(_TITLE_MAP)


def fix_text(text: str) -> str:
    """Corrige acentos en un texto, respetando mayúsculas/minúsculas/title."""
    if not text:
        return text
    # Aplicar los tres mappings en orden (upper primero para los nombres en CAPS)
    text = _fix_upper(text)
    text = _fix_lower(text)
    text = _fix_title(text)
    return text


def fix_cards(cards: list[dict]) -> tuple[list[dict], int]:
    """Aplica correcciones de acentos a la lista de cartas.

    Returns:
        (cartas corregidas, cantidad de cambios aplicados)
    """
    total_changes = 0
    fixed = []

    for card in cards:
        original_name = card.get("name", "")
        original_text = card.get("oracle_text", "") or ""

        new_name = fix_text(original_name)
        new_text = fix_text(original_text)

        if new_name != original_name or new_text != original_text:
            total_changes += 1

        fixed.append({**card, "name": new_name, "oracle_text": new_text or None})

    return fixed, total_changes


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Corrige acentos faltantes en lairen_cards.json"
    )
    parser.add_argument(
        "--input",
        "-i",
        type=Path,
        default=Path(__file__).parent.parent / "data" / "lairen_cards.json",
    )
    parser.add_argument(
        "--output",
        "-o",
        type=Path,
        default=None,
        help="Archivo de salida (default: sobreescribe el input)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Muestra los cambios sin escribir el archivo",
    )
    args = parser.parse_args()

    output_path = args.output or args.input

    with args.input.open(encoding="utf-8") as f:
        data = json.load(f)

    cards = data["cards"]
    fixed_cards, total_changes = fix_cards(cards)

    if args.dry_run:
        print("=== DRY RUN — cambios que se aplicarían ===\n")
        for orig, fixed in zip(cards, fixed_cards):
            if orig["name"] != fixed["name"]:
                print(f'  nombre: "{orig["name"]}" → "{fixed["name"]}"')
            if (orig.get("oracle_text") or "") != (fixed.get("oracle_text") or ""):
                print(f'  texto:  "{orig["oracle_text"]}" → "{fixed["oracle_text"]}"')
        print(f"\nTotal cartas modificadas: {total_changes} / {len(cards)}")
        return 0

    data["cards"] = fixed_cards
    with output_path.open("w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)

    print(f"✓ {total_changes} cartas actualizadas en {output_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
