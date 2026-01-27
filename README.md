# Catalog Service

Microservicio para gestión del catálogo global de cartas en el sistema Multi-TCG.

## 🎯 Propósito

- **Importación:** Obtener cartas desde fuentes externas (Scryfall) y normalizarlas
- **Resolución:** Matchear cartas ingresadas por usuarios contra el catálogo
- **Búsqueda:** Permitir búsqueda de cartas por nombre, set, etc.
- **Eventos:** Emitir eventos de resolución para otros servicios

## 📋 Tabla de Contenidos

- [Instalación](#instalación)
- [Uso Rápido](#uso-rápido)
- [Documentación](#documentación)
- [Arquitectura](#arquitectura)
- [API HTTP](#api-http)
- [CLI](#cli)

## 🚀 Instalación

```bash
# Crear venv
python3 -m venv .venv
source .venv/bin/activate

# Instalar dependencias
pip install -e /path/to/packages/events
pip install -e ".[dev]"

# Configurar variables de entorno (opcional, hay defaults)
cp .env.example .env
```

## ⚡ Uso Rápido

### Iniciar Servidor HTTP

```bash
catalog-service serve
# http://localhost:8001
```

### Importar Catálogo desde Scryfall

```bash
catalog-service import-catalog
```

### Buscar Cartas

```bash
catalog-service search "Lightning Bolt"
catalog-service search "Ancestral Recall" --set-code LEA
```

## 📚 Documentación

| Documento | Descripción |
|-----------|-------------|
| [01_OVERVIEW.md](docs/01_OVERVIEW.md) | Visión general, arquitectura y stack |
| [02_SCRYFALL_ADAPTER.md](docs/02_SCRYFALL_ADAPTER.md) | Integración con Scryfall API |
| [03_DATABASE_LAYER.md](docs/03_DATABASE_LAYER.md) | Modelos SQLAlchemy y Repository |
| [04_HTTP_API.md](docs/04_HTTP_API.md) | Endpoints HTTP completos |
| [05_CLI.md](docs/05_CLI.md) | Command Line Interface |
| [06_DEVELOPMENT.md](docs/06_DEVELOPMENT.md) | Guía de desarrollo |
| [07_NATS_IMPLEMENTATION.md](docs/07_NATS_IMPLEMENTATION.md) | **Diseño NATS (próxima implementación)** |

## 🏗️ Arquitectura

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│   Scryfall API  │────▶│ Catalog Service  │────▶│   PostgreSQL    │
│                 │     │  (FastAPI +      │     │   (catalog_*)   │
│                 │     │   SQLAlchemy)    │     │                 │
└─────────────────┘     └──────────────────┘     └─────────────────┘
                               │
                               ▼
                        ┌──────────────┐
                        │     NATS     │
                        │  (events)    │
                        └──────────────┘
```

### Estructura del Código

```
src/catalog_service/
├── __init__.py
├── config.py              # Configuración (pydantic-settings)
├── database.py            # Async SQLAlchemy setup
├── main.py                # Entry point (CLI + FastAPI)
│
├── adapters/              # Game adapters para diferentes TCGs
│   ├── base.py            # GameAdapter interface + CatalogCardData
│   └── scryfall.py        # Scryfall client + MTG adapter
│
├── db/                    # Database layer
│   ├── models.py          # SQLAlchemy models (Game, CatalogItem, etc.)
│   └── repository.py      # CRUD operations
│
├── api/                   # HTTP API layer
│   ├── __init__.py
│   ├── dependencies.py    # RequestContext, tenant_id handling
│   └── routes.py          # FastAPI routes
│
├── nats/                  # NATS JetStream (PENDIENTE)
│   ├── client.py          # Conexión NATS
│   ├── consumer.py        # Consumer evt.ingest.accepted.v1
│   ├── publisher.py       # Outbox relay
│   └── handlers.py        # Event handlers
│
└── services/              # Business logic (PENDIENTE)
    └── resolution.py      # Card resolution service
```

## 🌐 API HTTP

### Health Check

```bash
curl http://localhost:8001/health
```

### Importar Catálogo

```bash
curl -X POST http://localhost:8001/catalog/import \
  -H "Content-Type: application/json" \
  -d '{"game_code": "mtg", "full_import": true}'
```

### Buscar Cartas

```bash
curl "http://localhost:8001/catalog/items?game_code=mtg&name=Lightning+Bolt&limit=10"
```

### Resolver Carta (Manual)

```bash
curl -X POST http://localhost:8001/catalog/resolve \
  -H "Content-Type: application/json" \
  -d '{"raw_text": "Lightning Bolt", "set_code": null}'
```

[Ver documentación completa de la API](docs/04_HTTP_API.md)

## 💻 CLI

### Comandos Disponibles

| Comando | Descripción |
|---------|-------------|
| `serve` | Iniciar servidor HTTP |
| `import-catalog` | Importar catálogo desde Scryfall |
| `search "QUERY"` | Buscar cartas por nombre |

[Ver documentación completa de CLI](docs/05_CLI.md)

## 🔧 Variables de Entorno

```bash
# Database
DATABASE_URL=postgresql://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg

# NATS
NATS_URL=__REDACTADO_NATS_USER_PASS__//localhost:4222

# Scryfall API
SCRYFALL_BASE_URL=https://api.scryfall.com

# HTTP API
API_HOST=0.0.0.0
API_PORT=8001

# Logging
LOG_LEVEL=INFO

# Import settings
IMPORT_BATCH_SIZE=1000
IMPORT_REQUEST_TIMEOUT_MS=30000
```

[Ver .env.example](.env.example)

## 🧪 Testing

```bash
# Ejecutar tests
pytest tests/ -v

# Con cobertura
pytest tests/ --cov=catalog_service

# Tests específicos
pytest tests/test_adapters.py -v
```

## 📊 Stack Tecnológico

| Componente | Tecnología |
|------------|------------|
| Lenguaje | Python 3.11+ |
| Framework Web | FastAPI |
| ORM | SQLAlchemy 2.0 (async) |
| Database | PostgreSQL + pgvector |
| Message Broker | NATS JetStream |
| HTTP Client | httpx (async) |

## 🔄 Flujos Principales

### 1. Importación de Catálogo

```
CLI/HTTP Request → ScryfallAdapter → Bulk Data Download → Normalization → DB Upsert
```

### 2. Resolución de Cartas (Futuro)

```
evt.ingest.accepted → Catalog Service → Scryfall Search → pg_trgm Match → evt.catalog.resolved
```

### 3. Búsqueda

```
HTTP GET /items → Repository → pg_trgm fuzzy search → Results
```

## 🚧 Estado Actual

| Funcionalidad | Estado |
|---------------|--------|
| Cliente Scryfall API | ✅ Completo |
| Importación bulk | ✅ Completo |
| Normalización de cartas | ✅ Completo |
| Repositorio CRUD | ✅ Completo |
| Búsqueda fuzzy (pg_trgm) | ✅ Completo |
| APIs HTTP con tenant_id | ✅ Completo |
| CLI commands | ✅ Completo |
| Tests unitarios (39 tests) | ✅ Completo |
| Modelos pgvector | ✅ Completo |
| Consumer NATS (ingest.accepted) | ⏳ Diseño listo, pendiente implementar |
| Outbox pattern | ⏳ Diseño listo, pendiente implementar |
| Vector embeddings | ⏳ Pendiente |

## 📝 Próximos Pasos

### Inmediato: Implementar NATS Consumer

Ver **[07_NATS_IMPLEMENTATION.md](docs/07_NATS_IMPLEMENTATION.md)** para el diseño completo.

Orden de implementación:
1. `db/outbox.py` - Repositories para outbox y processed_event
2. `db/ingestion.py` - Repository para leer ingestion_item
3. `nats/client.py` - Cliente NATS con reconexión
4. `services/resolution.py` - Lógica de resolución de cartas
5. `nats/handlers.py` - Handler del evento
6. `nats/consumer.py` - Consumer JetStream
7. `nats/publisher.py` - Outbox relay
8. CLI commands - `consumer` y `outbox-relay`
9. Tests

### Posterior
- Vector Indexer - Generar embeddings para búsqueda semántica
- Soporte multi-TCG (Pokémon, Yu-Gi-Oh!)

## 🤝 Contribución

Ver [Development Guide](docs/06_DEVELOPMENT.md) para detalles sobre desarrollo, testing y debugging.

## 📄 Licencia

MIT
