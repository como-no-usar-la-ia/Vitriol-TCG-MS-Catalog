# HTTP API - Endpoints del Catalog Service

## Base URL

```
http://localhost:8001
```

## Health Check

### GET /

Respuesta básica de servicio.

```bash
curl http://localhost:8001/
```

**Response:**

```json
{
  "service": "catalog-service",
  "version": "0.1.0",
  "status": "running"
}
```

---

### GET /health

Health check para orquestadores (Kubernetes, etc.).

```bash
curl http://localhost:8001/catalog/health
```

**Response:**

```json
{
  "status": "healthy",
  "service": "catalog-service"
}
```

---

## Importación de Catálogo

### POST /catalog/import

Importa el catálogo completo desde la fuente externa (Scryfall).

```bash
curl -X POST http://localhost:8001/catalog/import \
  -H "Content-Type: application/json" \
  -d '{
    "game_code": "mtg",
    "full_import": true
  }'
```

**Request Body:**

| Campo | Tipo | Required | Descripción |
|-------|------|----------|-------------|
| `game_code` | string | Sí | Código del juego ('mtg') |
| `full_import` | boolean | No | Importación completa (default: true) |

**Response (200 OK):**

```json
{
  "status": "completed",
  "created": 18500,
  "updated": 0,
  "errors": 0,
  "total_processed": 18500,
  "message": "Import completed: 18500 new, 0 updated, 0 errors"
}
```

**Response (400 Bad Request):**

```json
{
  "detail": "Only 'mtg' is currently supported"
}
```

**Response (500 Internal Server Error):**

```json
{
  "detail": "Import failed: Scryfall API timeout"
}
```

**Proceso:**

1. Busca `game_id` en tabla `game` por código
2. Inicializa `ScryfallAdapter`
3. Descarga bulk data desde Scryfall
4. Normaliza cada carta a `CatalogCardData`
5. Ejecuta `bulk_upsert` en base de datos
6. Retorna estadísticas

**Tiempo estimado:** 5-10 minutos para ~20k cartas (depende de red y Scryfall)

---

## Búsqueda de Cartas

### GET /catalog/items

Busca cartas en el catálogo usando búsqueda fuzzy con pg_trgm.

```bash
curl "http://localhost:8001/catalog/items?game_code=mtg&name=Lightning+Bolt&limit=10"
```

**Query Parameters:**

| Parámetro | Tipo | Required | Descripción |
|-----------|------|----------|-------------|
| `game_code` | string | Sí | Código del juego ('mtg') |
| `name` | string | No | Nombre o parte del nombre (búsqueda fuzzy) |
| `set_code` | string | No | Filtrar por código de set |
| `limit` | integer | No | Máximos resultados (1-100, default: 10) |

**Response (200 OK):**

```json
[
  {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "canonical_name": "Lightning Bolt",
    "set_code": "lea",
    "collector_number": "235",
    "rarity": "common",
    "type_line": "Instant",
    "image_uri": "https://cards.scryfall.io/large/..."
  }
]
```

**Búsqueda fuzzy:**

Usa operadores pg_trgm:
- `%>` → similarity (coincidencia aproximada)
- `<->` → distance (orden por distancia)

Ejemplo de búsqueda:

```sql
-- Búsqueda "Lightning Bolt" encuentra:
-- "Lightning Bolt" (distancia 0)
-- "Lightning Helix" (distancia pequeña)
-- "Chain Lightning" (distancia mayor)
```

---

## Resolución Manual de Cartas

### POST /catalog/resolve

Resuelve una carta desde texto crudo (útil para testing y re-procesamiento).

```bash
curl -X POST http://localhost:8001/catalog/resolve \
  -H "Content-Type: application/json" \
  -d '{
    "raw_text": "Lightning Bolt",
    "set_code": null
  }'
```

**Request Body:**

| Campo | Tipo | Required | Descripción |
|-------|------|----------|-------------|
| `raw_text` | string | Sí | Texto crudo de la carta |
| `set_code` | string | No | Opcional filtro de set |

**Response - Found (200 OK):**

```json
{
  "found": true,
  "candidates": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440000",
      "canonical_name": "Lightning Bolt",
      "set_code": "clu",
      "collector_number": "141",
      "rarity": "uncommon",
      "type_line": "Instant",
      "image_uri": "https://cards.scryfall.io/large/..."
    }
  ],
  "message": "Found 1 candidate(s)"
}
```

**Response - Not Found (200 OK):**

```json
{
  "found": false,
  "candidates": [],
  "message": "No matches found"
}
```

**Proceso:**

1. Busca en Scryfall API usando búsqueda exacta + fuzzy
2. Para cada resultado de Scryfall:
   - Busca `catalog_item` por `scryfall_id` en `external_ids`
   - Si existe, agrega a candidatos
3. Retorna hasta 10 candidatos ordenados por relevancia

---

## Errores Comunes

### 404 Not Found

```json
{
  "detail": "Game 'pokemon' not found"
}
```

**Solución:** Asegurar que el juego existe en tabla `game`.

### 500 Internal Server Error

```json
{
  "detail": "Scryfall API error: 429 Too Many Requests"
}
```

**Causa:** Rate limit de Scryfall excedido (raro con nuestro delay).

### Database Connection Error

```json
{
  "detail": "Import failed: connection refused"
}
```

**Solución:** Verificar que PostgreSQL está corriendo y `DATABASE_URL` es correcto.

---

## Rate Limiting (Cliente)

El cliente httpx tiene timeout configurado:

```python
# En ScryfallClient
timeout=30.0  # segundos
```

Para importaciones largas, considerar:
- Aumentar timeout
- Implementar reintentos con backoff
- Usar background jobs

---

## Ejemplos de Uso

### Python (requests)

```python
import requests

# Importar catálogo
response = requests.post(
    "http://localhost:8001/catalog/import",
    json={"game_code": "mtg", "full_import": True}
)
print(response.json())

# Buscar cartas
response = requests.get(
    "http://localhost:8001/catalog/items",
    params={"game_code": "mtg", "name": "Lightning Bolt", "limit": 5}
)
cards = response.json()
```

### JavaScript (fetch)

```javascript
// Importar catálogo
const response = await fetch('http://localhost:8001/catalog/import', {
  method: 'POST',
  headers: {'Content-Type': 'application/json'},
  body: JSON.stringify({game_code: 'mtg', full_import: true})
});
const result = await response.json();

// Buscar cartas
const response = await fetch(
  'http://localhost:8001/catalog/items?game_code=mtg&name=Lightning+Bolt'
);
const cards = await response.json();
```
