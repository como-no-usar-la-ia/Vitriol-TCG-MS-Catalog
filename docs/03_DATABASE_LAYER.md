# Database Layer - SQLAlchemy Models & Repository

## Modelos SQLAlchemy

### Game

Representa un TCG (MTG, Pokémon, Yu-Gi-Oh!).

```python
class Game(Base):
    __tablename__ = "game"

    id: UUID
    code: str              # 'mtg', 'pokemon', 'yugioh'
    name: str              # 'Magic: The Gathering'
    is_active: bool
    created_at: datetime
    updated_at: datetime
```

### CatalogItem

Carta individual en el catálogo global.

```python
class CatalogItem(Base):
    __tablename__ = "catalog_item"

    # Primary
    id: UUID
    game_id: UUID

    # Identificación
    canonical_name: str           # Nombre normalizado
    set_code: str                # Código de set (minúsculas)
    collector_number: str        # Número de coleccionista

    # Detalles
    rarity: str | None           # 'common', 'uncommon', 'rare', 'mythic'
    type_line: str | None        # 'Creature — Human Wizard', etc.
    oracle_text: str | None      # Texto de la carta
    mana_cost: str | None        # '{2}{U}{B}'
    cmc: float | None            # Converted mana cost (4.0)

    # Atributos flexibles (JSONB)
    attributes: dict             # {colors, power, toughness, ...}

    # Imágenes
    image_uri: str | None
    image_uri_small: str | None

    # Metadata
    released_at: date | None
    is_reprint: bool
    is_digital: bool

    # Timestamps
    created_at: datetime
    updated_at: datetime

    # Unique constraint
    # UNIQUE(game_id, set_code, collector_number)
```

**Índices:**
- `idx_catalog_item_game` → `game_id`
- `idx_catalog_item_name` → `canonical_name`
- `idx_catalog_item_set` → `set_code`
- `idx_catalog_item_name_trgm` → GIN index para búsqueda fuzzy

### CatalogItemExternalId

IDs externos (Scryfall, TCGPlayer, Gatherer).

```python
class CatalogItemExternalId(Base):
    __tablename__ = "catalog_item_external_id"

    id: UUID
    catalog_item_id: UUID    # FK → catalog_item ON DELETE CASCADE
    source: str              # 'scryfall', 'tcgplayer', 'gatherer'
    external_id: str         # ID en el sistema externo
    external_uri: str | None
    created_at: datetime

    # Unique constraints
    # UNIQUE(catalog_item_id, source)
    # UNIQUE(source, external_id)
```

### CatalogEmbedding

Embeddings vectoriales para búsqueda semántica.

```python
class CatalogEmbedding(Base):
    __tablename__ = "catalog_embedding"

    id: UUID
    catalog_item_id: UUID    # FK → catalog_item ON DELETE CASCADE
    embedding: vector(1536)  # pgvector type (OpenAI dimensions)
    embedding_model: str     # 'text-embedding-3-small', etc.
    embedding_version: int
    filters: dict            # JSONB pre-computed filters
    doc_text: str | None     # Texto original usado

    # HNSW index para búsqueda aproximada
    # USING hnsw (embedding vector_cosine_ops)
```

## CatalogRepository

### Operaciones CRUD

```python
from catalog_service.db.repository import CatalogRepository

repo = CatalogRepository(session)
```

#### Por ID

```python
item = await repo.get_by_id(item_id)
```

#### Por External ID

```python
item = await repo.get_by_external_id("scryfall", "uuid-here")
```

#### Por Set + Collector Number

```python
item = await repo.find_by_set_collector(
    game_id=game_uuid,
    set_code="LEA",
    collector_number="235"
)
```

#### Búsqueda Fuzzy por Nombre

```python
# Usa pg_trgm para búsqueda aproximada
items = await repo.search_by_name(
    game_id=game_uuid,
    name="Lightning Bolt",
    limit=10
)
```

### Upsert (Create or Update)

```python
item, created = await repo.upsert_card(
    game_id=game_uuid,
    card_data=CatalogCardData(...)
)

# created = True si es nuevo
# created = False si se actualizó existente
```

**Lógica de upsert:**
1. Busca por `external_id` (scryfall) si existe
2. Si no, busca por `(game_id, set_code, collector_number)`
3. Si existe → actualiza
4. Si no existe → crea nuevo

### Bulk Upsert

```python
stats = await repo.bulk_upsert(
    game_id=game_uuid,
    cards=list_of_catalog_card_data,
    batch_size=1000
)

# stats = {"created": 5000, "updated": 1200, "errors": 3}
```

**Commit cada `batch_size` registros:**
- Permite importar grandes volúmenes sin memoria excesiva
- Permite reanudar importaciones interrumpidas

### Delete por Juego

```python
deleted_count = await repo.delete_by_game(game_id=game_uuid)
```

## Sesiones de Base de Datos

### Con FastAPI Dependency Injection

```python
from catalog_service.database import async_session_maker

async def get_db() -> AsyncSession:
    async with async_session_maker() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
```

**Uso en rutas:**

```python
@router.get("/items")
async def search_items(
    db: AsyncSession = Depends(get_db)
):
    repo = CatalogRepository(db)
    return await repo.search_by_name(...)
```

### Sin FastAPI (CLI/Scripts)

```python
from catalog_service.database import get_db_session

async with get_db_session() as db:
    repo = CatalogRepository(db)
    results = await repo.search_by_name(...)
    # Commit automático al salir del context manager
```

## Consideraciones

### Multi-tenancy

Aunque `CatalogItem` no tiene `tenant_id` (es global), todas las operaciones de usuario deben filtrar por tenant en servicios que consumen el catálogo.

### Concurrent Updates

SQLAlchemy maneja actualizaciones concurrentes. Para `upsert_card`:

1. Dos procesos importando el mismo set
2. Ambos intentan crear la misma carta
3. El segundo fallará por `UNIQUE constraint`
4. Debe reintentar con búsqueda + update

### pg_trgm Setup

Asegurar que la extensión está instalada:

```sql
CREATE EXTENSION IF NOT EXISTS pg_trgm;
```

Los índices ya están creados en `03_schema_catalog.sql`.
