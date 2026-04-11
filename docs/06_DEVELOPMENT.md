# Development Guide - Guía de Desarrollo

## Setup de Desarrollo

### 1. Clonar y Preparar Entorno

```bash
# Ir al proyecto
cd /home/desarrollador/ProyectoMagicTCG

# Levantar infraestructura
cd infra
docker compose up -d

# Verificar que todo está corriendo
docker ps
# Deberías ver mtcg-postgres y mtcg-nats
```

### 2. Instalar Dependencias

```bash
# Paquete de eventos (compartido)
cd packages/events
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# Servicio de catálogo
cd ../../microservices/catalog
python3 -m venv .venv
source .venv/bin/activate
pip install -e /home/desarrollador/ProyectoMagicTCG/packages/events
pip install -e ".[dev]"
```

### 3. Configurar Variables de Entorno

```bash
# Copiar template
cp .env.example .env

# Editar si es necesario (defaults suelen funcionar)
nano .env
```

---

## Estructura del Código

### adapters/ - Game Adapters

```python
# base.py - Interface abstracta
class GameAdapter(ABC):
    @abstractmethod
    async def fetch_bulk_data(self) -> list[CatalogCardData]: ...

    @abstractmethod
    async def search_by_name(self, query: str) -> list[dict]: ...

    @abstractmethod
    def normalize_card(self, raw_card: dict) -> CatalogCardData: ...

# scryfall.py - Implementación MTG
class ScryfallAdapter(GameAdapter):
    # Implementación específica para MTG/Scryfall
```

**Añadir nuevo TCG (ej: Pokémon):**

```python
# adapters/pokemon.py
class PokemonAdapter(GameAdapter):
    @property
    def game_code(self) -> str:
        return "pokemon"

    async def fetch_bulk_data(self):
        # Llamar API de Pokémon TCG
        ...

    async def search_by_name(self, query: str):
        # Buscar en su API
        ...

    def normalize_card(self, raw_card: dict):
        # Mapear campos a CatalogCardData
        return CatalogCardData(...)
```

### db/ - Database Layer

```python
# models.py - Modelos SQLAlchemy
class CatalogItem(Base): ...

# repository.py - CRUD operations
class CatalogRepository:
    async def upsert_card(...) -> CatalogItem: ...
    async def search_by_name(...) -> list[CatalogItem]: ...
```

**Añadir nuevo método de búsqueda:**

```python
class CatalogRepository:
    async def search_by_type(self, game_id: UUID, type_pattern: str) -> list[CatalogItem]:
        """Buscar por tipo (Creature, Instant, etc.)"""
        stmt = select(CatalogItem).where(
            CatalogItem.game_id == game_id,
            CatalogItem.type_line.ilike(f"%{type_pattern}%")
        )
        result = await self._session.execute(stmt)
        return list(result.scalars().all())
```

### api/ - HTTP Endpoints

```python
# routes.py - FastAPI routes
@router.post("/catalog/import")
async def import_catalog(
    request: ImportRequest,
    ctx: RequestContext = Depends(get_request_context),
    db: AsyncSession = Depends(get_db_session),
) -> ImportResponse:
    ...
```

**Añadir nuevo endpoint:**

```python
@router.get("/catalog/sets")
async def list_sets(
    game_code: str | None = Query(None),
    ctx: RequestContext = Depends(get_request_context),
    db: AsyncSession = Depends(get_db_session),
) -> list[dict]:
    """Listar todos los sets de un juego."""
    stmt = (
        select(CatalogItem.set_code, CatalogItem.attributes["set_name"])
        .distinct()
        .where(CatalogItem.game_id == ...)
    )
    ...
```

---

## Testing

### Tests Unitarios

```python
# tests/test_adapters.py
import pytest
from catalog_service.adapters.scryfall import ScryfallAdapter

@pytest.mark.asyncio
async def test_scryfall_normalize():
    adapter = ScryfallAdapter()
    raw_card = {
        "id": "test-id",
        "name": "Test Card",
        "set": "LEA",
        "collector_number": "1",
        ...
    }
    normalized = adapter.normalize_card(raw_card)
    assert normalized.canonical_name == "Test Card"
    assert normalized.set_code == "lea"

# tests/test_repository.py
@pytest.mark.asyncio
async def test_upsert_card(db_session):
    repo = CatalogRepository(db_session)
    card_data = CatalogCardData(...)
    item, created = await repo.upsert_card(game_id, card_data)
    assert created is True
    assert item.id is not None
```

**Ejecutar tests:**

```bash
pytest tests/ -v
pytest tests/ -v --cov=catalog_service
```

### Tests de Integración

```python
# tests/integration/test_scryfall_import.py
@pytest.mark.asyncio
async def test_full_import():
    """Test real de importación desde Scryfall."""
    adapter = ScryfallAdapter()
    cards = await adapter.fetch_bulk_data()
    assert len(cards) > 20000
    # Verificar que Lightning Bolt existe
    lightning = next((c for c in cards if "Lightning Bolt" in c.canonical_name), None)
    assert lightning is not None
```

---

## Debugging

### Ver Logs Detallados

```bash
# Nivel DEBUG
LOG_LEVEL=DEBUG catalog-service serve

# O con uvicorn
uvicorn catalog_service.main:app --log-level debug
```

### Inspeccionar Queries SQL

```python
# En database.py
engine = create_async_engine(
    ...,
    echo=True,  # Imprime todas las queries
)
```

### Probar en Python REPL

```python
import asyncio
from sqlalchemy import select
from catalog_service.database import get_db_session
from catalog_service.db.models import Game, CatalogItem
from catalog_service.adapters.scryfall import ScryfallAdapter

async def main():
    # Test de búsqueda
    async with get_db_session() as db:
        result = await db.execute(select(Game).where(Game.code == "mtg"))
        game = result.scalar_one()
        print(f"MTG game_id: {game.id}")

    # Test de Scryfall
    adapter = ScryfallAdapter()
    cards = await adapter.search_by_name("Lightning Bolt")
    print(f"Found {len(cards)} cards")
    await adapter.close()

asyncio.run(main())
```

---

## Code Style

### Formateo

```bash
# Con ruff (más rápido que black)
ruff format src/ tests/

# Check linting
ruff check src/ tests/

# Autocorregir
ruff check --fix src/ tests/
```

### Type Checking

```bash
# Con mypy
mypy src/catalog_service

# Configuración en pyproject.toml
[tool.mypy]
python_version = "3.11"
disallow_untyped_defs = true
```

---

## Common Patterns

### Patrón Repository

```python
# Siempre trabajar a través del repository
async def some_service_function(db: AsyncSession):
    repo = CatalogRepository(db)

    # Crear o actualizar
    item, created = await repo.upsert_card(game_id, card_data)

    # Buscar
    items = await repo.search_by_name(game_id, "Lightning Bolt")
```

### Manejo de Sesiones

```python
# ❌ MAL - sesión explícita sin cleanup
async def bad_function():
    session = async_session_maker()
    repo = CatalogRepository(session)
    # Fuga de conexión

# ✅ BIEN - con cleanup automático
async def good_function():
    async with get_db_session() as session:
        repo = CatalogRepository(session)
        # Cierre automático
```

### Async Context Managers

```python
# Para recursos que necesitan cleanup
async with ScryfallAdapter() as adapter:
    cards = await adapter.fetch_bulk_data()
# Cierre automático del HTTP client

async with get_db_session() as db:
    repo = CatalogRepository(db)
    # Commit/rollback automático
```

---

## Performance Tips

### Bulk Operations

```python
# ❌ MAL - un request por carta
for card_data in cards:
    item = await repo.upsert_card(game_id, card_data)
    await db.commit()

# ✅ BIEN - bulk upsert con commits periódicos
stats = await repo.bulk_upsert(game_id, cards, batch_size=1000)
```

### Queries Eficientes

```python
# ❌ MAL - N+1 queries
items = await db.execute(select(CatalogItem))
for item in items.scalars():
    # Esto hace un query extra por item
    print(item.external_ids)

# ✅ BIEN - eager loading
stmt = select(CatalogItem).options(selectinload(CatalogItem.external_ids))
items = await db.execute(stmt)
for item in items.scalars():
    print(item.external_ids)  # Ya cargado
```

### Paginación

```python
# Para resultados grandes
stmt = (
    select(CatalogItem)
    .where(CatalogItem.game_id == game_id)
    .limit(100)
    .offset(page * 100)
)
```

---

## Recursos Útiles

- [FastAPI Docs](https://fastapi.tiangolo.com/)
- [SQLAlchemy 2.0 Docs](https://docs.sqlalchemy.org/en/20/)
- [asyncpg Docs](https://magicstack.github.io/asyncpg/)
- [Scryfall API](https://scryfall.com/docs/api)
- [PostgreSQL pgvector](https://github.com/pgvector/pgvector)
