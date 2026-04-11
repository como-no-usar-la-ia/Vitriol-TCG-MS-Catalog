# Catalog Service - Documentación General

## Propósito

El **Catalog Service** es el microservicio responsable de gestionar el catálogo global de cartas. Sus funciones principales son:

1. **Importación:** Obtener cartas desde fuentes externas (Scryfall, etc.) y normalizarlas
2. **Resolución:** Matchear cartas ingresadas por usuarios contra el catálogo
3. **Búsqueda:** Permitir búsqueda de cartas por nombre, set, etc.

## Arquitectura

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│   Scryfall API  │────▶│ Catalog Service  │────▶│   PostgreSQL    │
│                 │     │                  │     │   (catalog_*)   │
└─────────────────┘     └──────────────────┘     └─────────────────┘
                               │
                               ▼
                        ┌──────────────┐
                        │     NATS     │
                        │  (events)    │
                        └──────────────┘
```

## Stack Tecnológico

| Componente | Tecnología |
|------------|------------|
| Lenguaje | Python 3.11+ |
| Framework Web | FastAPI |
| ORM | SQLAlchemy (async) |
| Database | PostgreSQL + pgvector |
| Message Broker | NATS JetStream |
| HTTP Client | httpx (async) |

## Estructura del Proyecto

```
microservices/catalog/
├── src/catalog_service/
│   ├── __init__.py
│   ├── config.py              # Configuración (pydantic-settings, BaseServiceSettings)
│   ├── database.py            # Async SQLAlchemy setup
│   ├── main.py                # Entry point (CLI + FastAPI)
│   │
│   ├── adapters/              # Game adapters for different TCGs
│   │   ├── __init__.py        # ADAPTER_REGISTRY + get_adapter()
│   │   ├── base.py            # GameAdapter interface (ABC)
│   │   ├── scryfall.py        # Scryfall client + MTG adapter
│   │   └── lairen.py          # Lairen TCG adapter
│   │
│   ├── db/                    # Database layer
│   │   ├── __init__.py
│   │   ├── models.py          # SQLAlchemy models (Game, CatalogItem, CatalogEmbedding)
│   │   ├── repository.py      # CRUD operations
│   │   ├── ingestion.py       # Ingestion batch tracking
│   │   └── outbox.py          # Outbox + ProcessedEvent repositories
│   │
│   ├── api/                   # HTTP API layer
│   │   ├── __init__.py
│   │   ├── dependencies.py    # DI: get_db_session, RequestContext, get_game_by_code
│   │   └── routes.py          # FastAPI routes
│   │
│   ├── nats/                  # NATS JetStream integration
│   │   ├── client.py          # NatsService wrapper
│   │   ├── consumer.py        # IngestAcceptedConsumer
│   │   ├── handlers.py        # Event processing + backpressure
│   │   ├── publisher.py       # OutboxRelay
│   │   └── dlq_consumer.py    # Dead letter queue monitor
│   │
│   └── services/
│       └── resolution.py      # CardResolutionService
│
├── tests/                     # Tests (147 unit + integration)
├── docs/                      # Documentación
├── data/                      # Static data (lairen_cards.json)
├── scripts/                   # Utility scripts (scrape_metalairen.py)
├── pyproject.toml             # Project config
├── README.md
└── .env.example               # Environment variables template
```

## Flujos Principales

### 1. Importación de Catálogo

```
CLI/HTTP Request → ScryfallAdapter → Bulk Data Download → Normalization → DB Upsert
```

### 2. Resolución de Cartas

```
evt.ingest.accepted → Catalog Service → Scryfall Search → pg_trgm Match → evt.catalog.resolved
```

### 3. Búsqueda

```
HTTP GET /items → Repository → pg_trgm fuzzy search → Results
```

## Dependencias

```
catalog-service
├── mtcg-events (paquete compartido)
├── fastapi (HTTP API)
├── sqlalchemy + asyncpg (DB)
├── httpx (HTTP client async)
└── nats-py (NATS client)
```

## Configuración

Variables de entorno (ver `.env.example`):

```bash
DATABASE_URL=postgresql://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg
NATS_URL=__REDACTADO_NATS_USER_PASS__//localhost:4222
SCRYFALL_BASE_URL=https://api.scryfall.com
API_HOST=0.0.0.0
API_PORT=8001
LOG_LEVEL=INFO
```
