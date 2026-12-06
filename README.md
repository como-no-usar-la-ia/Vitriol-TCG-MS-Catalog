# ⚠️ Archivo educativo — no usar en producción

Este repositorio se publica **tal como quedó**, como parte de la colección
[«Cómo NO usar la IA»](https://github.com/como-no-usar-la-ia): un museo de
anti-patrones sobre lo que ocurre cuando un sistema grande queda en manos de
agentes de IA sin los controles adecuados.

- **No lo uses en producción.** Credenciales, hosts y datos personales fueron
  reemplazados por placeholders, así que lo más probable es que no funcione.
- **Sin soporte ni mantenimiento.** Las ramas y el historial se conservan a propósito.
- Licencia: [AGPL-3.0](LICENSE). Las marcas y los materiales de terceros
  pertenecen a sus dueños.

---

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

### NATS Consumer (Event-Driven)

```bash
# Terminal 1: Iniciar consumer de eventos
catalog-service consumer

# Terminal 2: Iniciar outbox relay
catalog-service outbox-relay
```

El consumer procesa eventos `evt.ingest.accepted.v1` del Ingest Service y emite:
- `evt.catalog.resolved.v1` - Carta resuelta exitosamente
- `evt.catalog.unresolved.v1` - Carta ambigua o no encontrada
- `evt.catalog.failed.v1` - Error del sistema

[Ver documentación NATS](docs/08_NATS.md)

## 📚 Documentación

| Documento | Descripción |
|-----------|-------------|
| [01_OVERVIEW.md](docs/01_OVERVIEW.md) | Visión general, arquitectura y stack |
| [02_SCRYFALL_ADAPTER.md](docs/02_SCRYFALL_ADAPTER.md) | Integración con Scryfall API |
| [03_DATABASE_LAYER.md](docs/03_DATABASE_LAYER.md) | Modelos SQLAlchemy y Repository |
| [04_HTTP_API.md](docs/04_HTTP_API.md) | Endpoints HTTP completos |
| [05_CLI.md](docs/05_CLI.md) | Command Line Interface |
| [06_DEVELOPMENT.md](docs/06_DEVELOPMENT.md) | Guía de desarrollo |
| [08_NATS.md](docs/08_NATS.md) | **Documentación de integración NATS** |
| [IMPORTACION_LAIREN.md](IMPORTACION_LAIREN.md) | **Lairen TCG import guide** |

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
├── nats/                  # NATS JetStream ✅
│   ├── __init__.py        # Exports públicos
│   ├── client.py          # NatsService (conexión, reconexión)
│   ├── consumer.py        # IngestAcceptedConsumer (pull-based)
│   ├── publisher.py       # OutboxRelay (publica eventos + poison cleanup)
│   ├── handlers.py        # IngestAcceptedHandler (procesamiento con cola)
│   └── dlq_consumer.py    # DLQ Consumer (monitoreo de mensajes fallidos)
│
├── services/              # Business logic ✅
│   ├── __init__.py        # Exports públicos
│   └── resolution.py      # CardResolutionService (lógica de resolución)
│
└── db/
    ├── models.py          # Modelos SQLAlchemy (IngestionItem agregado)
    ├── repository.py      # CRUD operations
    ├── outbox.py          # OutboxRepository, ProcessedEventRepository ✅
    └── ingestion.py       # IngestionRepository (lectura) ✅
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
| `import-catalog` | Importar catálogo desde Scryfall/Lairen |
| `import-translations` | Importar nombres traducidos desde Scryfall |
| `search "QUERY"` | Buscar cartas por nombre |
| `consumer` | Ejecutar NATS consumer (evt.ingest.accepted.v1) |
| `outbox-relay` | Ejecutar outbox relay para publicar eventos |
| `dlq-consumer` | Ejecutar DLQ consumer para monitoreo de fallidos |

[Ver documentación completa de CLI](docs/05_CLI.md)

## 🔧 Variables de Entorno

```bash
# Database
CATALOG_DATABASE_URL=postgresql://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg

# NATS
CATALOG_NATS_URL=__REDACTADO_NATS_USER_PASS__//localhost:4222
CATALOG_NATS_CLIENT_ID=catalog-service

# Outbox Relay Settings
CATALOG_OUTBOX_RELAY_BATCH_SIZE=100
CATALOG_OUTBOX_RELAY_POLL_INTERVAL=1.0
CATALOG_OUTBOX_RELAY_POISON_INTERVAL=60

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

### 2. Resolución de Cartas (NATS) ✅

```
evt.ingest.accepted → Consumer → Handler → ResolutionService → DB Update
                                                       ↓
                                              Outbox → OutboxRelay → NATS
                                                       ↓
                                    evt.catalog.resolved/unresolved/failed
```

### 3. Búsqueda

```
HTTP GET /items → Repository → pg_trgm fuzzy search + set_code filter → Results
```

## 🚧 Estado Actual

**Last Updated:** 2026-04-10
**Tests:** 147/147 ✅

| Funcionalidad | Estado |
|---------------|--------|
| Cliente Scryfall API | ✅ Completo |
| Importación bulk | ✅ Completo |
| Normalización de cartas | ✅ Completo |
| Repositorio CRUD | ✅ Completo |
| Búsqueda fuzzy (pg_trgm) | ✅ Completo |
| APIs HTTP con tenant_id | ✅ Completo |
| CLI commands | ✅ Completo |
| Tests unitarios + integración | ✅ 147/147 |
| Modelos pgvector | ✅ Completo |
| **NATS Consumer** | ✅ **Completo** |
| **Outbox pattern** | ✅ **Completo** |
| **Resolution service** | ✅ **Completo** |
| **DLQ Consumer** | ✅ **Completo** |
| **Poison message cleanup** | ✅ **Completo** |
| **Memory & concurrency fixes** | ✅ **Completo** |
| **Lairen TCG support** | ✅ **Completo** |
| **Adapter registry** | ✅ **Completo** (mtg, lairen) |
| **Multi-game HTTP endpoints** | ✅ **Completo** (POST /import, POST /resolve) |
| **Combined filtering (name + set)** | ✅ **Completo** (`search_by_filters`) |
| Vector embeddings | ⏳ Pendiente |

## 📝 Próximos Pasos

### Completados ✅

- **NATS Integration** - Implementada y completamente testeada. Ver **[08_NATS.md](docs/08_NATS.md)**
- **Lairen TCG Support** - Web scraper + importación. Ver **[IMPORTACION_LAIREN.md](IMPORTACION_LAIREN.md)**

**Tests de integración NATS completados:**
- `tests/test_nats_consumer.py` - Tests del consumer
- `tests/test_nats_publisher.py` - Tests del outbox relay
- `tests/test_nats_handler.py` - Tests del handler
- `tests/test_dlq_consumer.py` - Tests del DLQ consumer
- `tests/test_resolution.py` - Tests del resolution service (22 tests)

### Pendiente
- Vector Indexer - Generar embeddings para búsqueda semántica
- Soporte multi-TCG adicional (Pokémon, Yu-Gi-Oh!)

## 🤝 Contribución

Ver [Development Guide](docs/06_DEVELOPMENT.md) para detalles sobre desarrollo, testing y debugging.

## 📄 Licencia

MIT
