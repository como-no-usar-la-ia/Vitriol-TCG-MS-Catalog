# Scryfall Adapter - Integración con Scryfall API

## Overview

El `ScryfallAdapter` es la implementación de `GameAdapter` para Magic: The Gathering, utilizando Scryfall como fuente de datos.

## Scryfall API

### Endpoints Utilizados

| Endpoint | Propósito | Rate Limit |
|----------|-----------|------------|
| `/bulk-data` | Obtener URIs de descarga bulk | ~75ms delay |
| `/cards/search` | Búsqueda de cartas | ~75ms delay |
| `/cards/{id}` | Obtener carta específica | ~75ms delay |

### Bulk Data Types

Scryfall ofrece varios tipos de bulk data:

| Tipo | Contenido | Tamaño aprox. |
|------|-----------|---------------|
| `default_cards` | Todas las cartas (incluye reprints) | ~500MB JSON |
| `unique_artwork` | Una por arte único | ~400MB JSON |
| `oracle_cards` | Una por oracle_id | ~200MB JSON |
| `all_cards` | Todos los prints de cada carta | >1GB JSON |

**Usamos:** `default_cards` (más completo)

## ScryfallClient

```python
from catalog_service.adapters.scryfall import ScryfallClient

client = ScryfallClient(
    base_url="https://api.scryfall.com",
    request_delay_ms=75,  # Scryfall recomienda 50-75ms
    timeout=30.0,
)

# Obtener tipos de bulk data
bulk_info = await client.get_bulk_data_types()

# Descargar cartas bulk
cards = await client.download_bulk_data(uri)

# Buscar cartas
results = await client.search_cards("Lightning Bolt", set_code="LEA")

# Cerrar cliente
await client.close()
```

### Rate Limiting

Scryfall solicita 50-75ms de delay entre requests. El cliente implementa:

```python
async def _request(self, method: str, path: str, **kwargs):
    # Rate limiting automático
    now = asyncio.get_event_loop().time()
    time_since_last = now - self._last_request_time
    if time_since_last < self._request_delay:
        await asyncio.sleep(self._request_delay - time_since_last)
    ...
```

## ScryfallAdapter

### Normalización de Cartas

El adaptador convierte el formato de Scryfall a nuestro esquema unificado:

```python
# Input (Scryfall format)
{
    "id": "uuid",
    "oracle_id": "uuid",
    "name": "Lightning Bolt",
    "set": "LEA",
    "collector_number": "235",
    "rarity": "common",
    "type_line": "Instant",
    "oracle_text": "Lightning Bolt deals 3 damage...",
    "mana_cost": "{R}",
    "cmc": 1.0,
    "colors": ["R"],
    "color_identity": ["R"],
    "image_uris": {...},
    ...
}

# Output (CatalogCardData)
CatalogCardData(
    game_id="mtg",
    canonical_name="Lightning Bolt",
    set_code="lea",
    collector_number="235",
    rarity="common",
    type_line="Instant",
    oracle_text="Lightning Bolt deals 3 damage...",
    mana_cost="{R}",
    cmc=1.0,
    attributes={
        "colors": ["R"],
        "color_identity": ["R"],
        "set_name": "Limited Edition Alpha",
        ...
    },
    external_ids={
        "scryfall": "uuid",
        "scryfall_oracle": "uuid",
    }
)
```

### Manejo de Cartas Especiales

#### Cartas de Doble Faz (Transform, Modal DFC)

```python
if card_faces and layout in ["transform", "modal_dfc"]:
    face = card_faces[0]  # Usar frente principal
    name = face["name"]
    oracle_text = face["oracle_text"]
    # ...
```

#### Imágenes

```python
# Prioridad: card_faces → image_uris
if card_faces:
    images = card_faces[0].get("image_uris", {})
else:
    images = card.get("image_uris", {})

image_uri = images.get("large") or images.get("normal")
image_uri_small = images.get("small")
```

## Uso

### Importación Completa

```python
from catalog_service.adapters.scryfall import ScryfallAdapter

async with ScryfallAdapter() as adapter:
    cards = await adapter.fetch_bulk_data()
    # cards: list[CatalogCardData]
```

### Búsqueda

```python
adapter = ScryfallAdapter()

# Búsqueda exacta (con fallback a fuzzy)
results = await adapter.search_by_name("Lightning Bolt")

# Con filtro de set
results = await adapter.search_by_name("Lightning Bolt", set_code="LEA")

await adapter.close()
```

## Referencias

- [Scryfall API Documentation](https://scryfall.com/docs/api)
- [Scryfall Bulk Data](https://scryfall.com/docs/api/bulk-data)
- [Scryfall Search Syntax](https://scryfall.com/docs/reference/search)
