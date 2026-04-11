# Implementación NATS - Catalog Service

## Overview

El Catalog Service ahora se integra en la arquitectura event-driven mediante NATS JetStream. Esta implementación permite:

- **Consumir** eventos de ingesta desde el Ingest Service
- **Producir** eventos de resolución hacia Library Service y Vector Indexer
- **Garantizar** entrega confiable mediante el patrón Outbox
- **Mantener** idempotencia para evitar procesamiento duplicado

## Arquitectura

```
┌─────────────────┐     evt.ingest.accepted.v1     ┌─────────────────┐
│  Ingest Service │ ──────────────────────────────▶│ Catalog Service │
└─────────────────┘                                 └────────┬────────┘
                                                             │
                          ┌──────────────────────────────────┼──────────────────────────────────┐
                          │                                  │                                  │
                          ▼                                  ▼                                  ▼
              evt.catalog.resolved.v1          evt.catalog.unresolved.v1          evt.catalog.failed.v1
                          │                                  │                                  │
                          ▼                                  ▼                                  ▼
              ┌───────────────────┐              ┌───────────────────┐              ┌───────────────────┐
              │  Library Service  │              │   BFF (notifica   │              │   BFF (error)     │
              │  Vector Indexer   │              │   al usuario)     │              │                   │
              └───────────────────┘              └───────────────────┘              └───────────────────┘
```

## Eventos

### Evento Consumido

**`evt.ingest.accepted.v1`**

Emitido por: Ingest Service
Procesa: Batches de cartas aceptadas para resolución

```python
{
  "event_id": "uuid",
  "event_type": "evt.ingest.accepted.v1",
  "tenant_id": "tenant-uuid",
  "user_id": "user-id",
  "correlation_id": "correlation-uuid",
  "idempotency_key": "key",
  "payload": {
    "batch_id": "uuid",
    "source": "scan|csv|import|paste",
    "item_count": 10,
    "accepted_at": "2024-01-01T00:00:00Z"
  }
}
```

### Eventos Producidos

**`evt.catalog.resolved.v1`** - Carta resuelta exitosamente

```python
{
  "event_id": "uuid",
  "event_type": "evt.catalog.resolved.v1",
  "payload": {
    "batch_id": "uuid",
    "item_index": 0,
    "raw_text": "Lightning Bolt",
    "quantity": 4,
    "card": {
      "catalog_card_id": "uuid",
      "name": "Lightning Bolt",
      "set_code": "m10",
      "set_name": "Magic 2010",
      "collector_number": "146",
      "tcg": "mtg",
      "rarity": "common"
    },
    "resolved_at": "2024-01-01T00:00:00Z"
  }
}
```

**`evt.catalog.unresolved.v1`** - Carta ambigua o no encontrada

```python
{
  "event_id": "uuid",
  "event_type": "evt.catalog.unresolved.v1",
  "payload": {
    "batch_id": "uuid",
    "item_index": 0,
    "raw_text": "Lightning",
    "reason": "ambiguous|not_found|__REDACTADO_AUTHORIZATION__",
    "candidates": [
      {"catalog_card_id": "uuid", "name": "Lightning Bolt", "set_code": "m10", "confidence": 0.85}
    ]
  }
}
```

**`evt.catalog.failed.v1`** - Error del sistema

```python
{
  "event_id": "uuid",
  "event_type": "evt.catalog.failed.v1",
  "payload": {
    "batch_id": "uuid",
    "item_index": 0,
    "error_code": "DATABASE_ERROR",
    "error_message": "Connection timeout"
  }
}
```

## Componentes

### 1. NATS Client (`nats/client.py`)

```python
from catalog_service.nats import NatsServiceManager, NatsService

manager = NatsServiceManager(service_factory=NatsService)
nats_service = await manager.get_service()
js = nats_service.jetstream
```

Características:
- Conexión con reconexión automática
- Contexto JetStream para streaming
- Ciclo de vida explícito vía `NatsServiceManager`

### 2. Consumer (`nats/consumer.py`)

```python
from catalog_service.nats.consumer import IngestAcceptedConsumer

consumer = IngestAcceptedConsumer(js, handler)
await consumer.start()
```

Configuración:
- Pull-based consumer (fetch explícito)
- Batch size: 10 mensajes
- Timeout: 5 segundos
- Max deliveries: 5 (antes de DLQ)
- Ack wait: 30 segundos

### 3. Outbox Relay (`nats/publisher.py`)

```python
from catalog_service.nats.publisher import OutboxRelay

relay = OutboxRelay(js, session_factory)
await relay.start()
```

Características:
- Polling configurable (default: 1s)
- Batch size: 100 eventos
- FOR UPDATE SKIP LOCKED para concurrencia
- Reintento automático con contador

### 4. DLQ Consumer (`nats/dlq_consumer.py`)

```python
from catalog_service.nats.dlq_consumer import DLQConsumer

dlq_consumer = DLQConsumer(js, session_factory)
await dlq_consumer.start()
```

Configuración:
- Subject: `dlq.evt.ingest.accepted.v1`
- Stream: `S_DLQ`
- Max deliveries: 1 (solo procesar una vez desde DLQ)
- Ack wait: 30 segundos

Funciones:
- Monitorea mensajes que fallaron después de max_deliver=5 intentos
- Registra errores detallados en logs
- Almacena registros de fallos en `processed_event`
- Emite ACK para limpiar mensajes de la DLQ

### 5. Handler (`nats/handlers.py`)

```python
from catalog_service.nats.handlers import IngestAcceptedHandler

handler = IngestAcceptedHandler(
    session_factory=get_db_session,
    resolution_service_factory=lambda s: CardResolutionService(s)
)
```

Flujo de procesamiento:
1. Deserializar evento
2. Verificar idempotencia
3. Obtener items pendientes
4. Resolver cada item
5. Insertar eventos en outbox
6. Marcar evento como procesado
7. Commit transacción atómica

### 6. Resolution Service (`services/resolution.py`)

```python
from catalog_service.services import CardResolutionService

service = CardResolutionService(session)
result = await service.resolve("Lightning Bolt", "mtg")
```

Lógica de resolución:
1. Buscar en catálogo local por nombre (pg_trgm)
2. Si hay coincidencia única → resolver
3. Si hay múltiples → buscar coincidencia exacta
4. Si es ambiguo → retornar candidatos con confidence
5. Si no hay resultados → fallback a Scryfall

## Patrón Outbox

### Por qué es necesario

Sin Outbox, existen dos escenarios problemáticos:

**Escenario A: Commit BD → Publish NATS falla**
- La BD tiene el cambio
- El evento nunca se envió
- Inconsistencia: otros servicios no saben del cambio

**Escenario B: Publish NATS → Commit BD falla**
- El evento se envió
- La BD hizo rollback
- Inconsistencia: servicios recibieron datos que no existen

### Solución con Outbox

```
┌─────────────────────────────────────────────────────────────┐
│                    TRANSACCIÓN ÚNICA                        │
│                                                             │
│  1. UPDATE ingestion_item SET status='resolved'             │
│  2. INSERT INTO outbox_event (topic, payload)               │
│  3. INSERT INTO processed_event (event_id, consumer_name)   │
│                                                             │
│  COMMIT ◄───────────────────────────────────────────────────│
└─────────────────────────────────────────────────────────────┘
                          │
                          ▼ (proceso async separado)
              ┌───────────────────────────┐
              │     Outbox Relay          │
              │  while True:              │
              │    events = SELECT FROM   │
              │      outbox_event         │
              │      WHERE published_at   │
              │        IS NULL            │
              │    for event in events:   │
              │      nats.publish(event)  │
              │      UPDATE published_at  │
              └───────────────────────────┘
```

## Uso

### Ejecutar el Consumer

```bash
cd /home/desarrollador/ProyectoMagicTCG/microservices/catalog
catalog-service consumer
```

### Ejecutar el Outbox Relay

```bash
catalog-service outbox-relay
```

### Ejecutar el DLQ Consumer

```bash
catalog-service dlq-consumer
```

Monitorea mensajes que fallaron después de 5 reintentos y registra errores para investigación.

### Ejecutar todos los servicios (producción)

```bash
# Terminal 1 - Consumer principal
catalog-service consumer

# Terminal 2 - Outbox relay
catalog-service outbox-relay

# Terminal 3 - DLQ consumer (monitoreo de errores)
catalog-service dlq-consumer
```

O usando docker-compose (ver sección Deployment arriba).

## Configuración

Variables de entorno (`.env`):

```bash
# NATS (__REDACTADO_AUTH__)
CATALOG_NATS_URL=__REDACTADO_NATS_USER_PASS__//localhost:4222

# Outbox Relay (opcional, con valores por defecto)
CATALOG_OUTBOX_RELAY_BATCH_SIZE=100
CATALOG_OUTBOX_RELAY_POLL_INTERVAL=1.0
```

## Base de Datos

### Tablas Utilizadas

**`outbox_event`** - Eventos pendientes de publicación
```sql
CREATE TABLE outbox_event (
    id              UUID PRIMARY KEY,
    topic           VARCHAR(200) NOT NULL,
    partition_key   VARCHAR(200),
    event_id        UUID NOT NULL,
    event_type      VARCHAR(200) NOT NULL,
    payload         JSONB NOT NULL,
    published_at    TIMESTAMPTZ,
    retry_count     INTEGER DEFAULT 0,
    last_error      TEXT,
    occurred_at     TIMESTAMPTZ NOT NULL
);
```

**`processed_event`** - Idempotencia del consumer
```sql
CREATE TABLE processed_event (
    event_id        UUID NOT NULL,
    consumer_name   VARCHAR(100) NOT NULL,
    processed_at    TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (event_id, consumer_name)
);
```

**`ingestion_item`** - Items de ingesta (lectura)
```sql
CREATE TABLE ingestion_item (
    id              UUID PRIMARY KEY,
    ingestion_id    UUID NOT NULL,
    item_index      INTEGER NOT NULL,
    raw_text        TEXT NOT NULL,
    quantity        INTEGER DEFAULT 1,
    metadata        JSONB DEFAULT '{}',
    status          VARCHAR(20) DEFAULT 'pending',
    catalog_item_id UUID,
    candidates      JSONB DEFAULT '[]',
    resolution_reason VARCHAR(50),
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    resolved_at     TIMESTAMPTZ
);
```

## Estructura de Archivos

```
src/catalog_service/
├── nats/
│   ├── __init__.py       # Exports: NatsService, NatsServiceManager, IngestAcceptedConsumer, DLQConsumer, OutboxRelay
│   ├── client.py         # NatsService (conexión, reconexión)
│   ├── consumer.py       # IngestAcceptedConsumer (pull-based)
│   ├── dlq_consumer.py   # DLQConsumer (monitorea mensajes fallidos)
│   ├── publisher.py      # OutboxRelay (publica eventos)
│   └── handlers.py       # IngestAcceptedHandler (procesamiento)
├── services/
│   ├── __init__.py       # Exports: CardResolutionService, ResolutionResult
│   └── resolution.py     # CardResolutionService (lógica de resolución)
└── db/
    ├── outbox.py         # OutboxRepository, ProcessedEventRepository
    ├── ingestion.py      # IngestionRepository (lectura)
    └── models.py         # Modelo IngestionItem (solo lectura)
```

## Tests

Para ejecutar los tests:

```bash
cd /home/desarrollador/ProyectoMagicTCG/microservices/catalog
pytest tests/ -v
```

Tests actuales: **86/86 pasando** ✓ (23 tests NATS específicos)

## Deployment

### Docker Compose

Para desplegar los servicios de NATS en contenedores:

```yaml
# Agregar a infra/docker-compose.yml
services:
  catalog-consumer:
    build: ../microservices/catalog
    command: catalog-service consumer
    environment:
      - CATALOG_DATABASE_URL=postgresql://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@postgres:5432/mtcg
      - CATALOG_NATS_URL=__REDACTADO_NATS_USER_PASS__//nats:4222
    depends_on:
      - postgres
      - nats
    restart: unless-stopped

  catalog-outbox:
    build: ../microservices/catalog
    command: catalog-service outbox-relay
    environment:
      - CATALOG_DATABASE_URL=postgresql://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@postgres:5432/mtcg
      - CATALOG_NATS_URL=__REDACTADO_NATS_USER_PASS__//nats:4222
    depends_on:
      - postgres
      - nats
    restart: unless-stopped

  catalog-dlq:
    build: ../microservices/catalog
    command: catalog-service dlq-consumer
    environment:
      - CATALOG_DATABASE_URL=postgresql://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@postgres:5432/mtcg
      - CATALOG_NATS_URL=__REDACTADO_NATS_USER_PASS__//nats:4222
    depends_on:
      - postgres
      - nats
    restart: unless-stopped
```

### Escalado

- **Consumer (`catalog-service consumer`)**: Puede escalar horizontalmente. NATS distribuye mensajes entre todos los consumidores usando `max_deliver=5` antes de enviar a DLQ.
- **Outbox Relay (`catalog-service outbox-relay`)**: Solo 1 instancia activa. Usa `FOR UPDATE SKIP LOCKED` para evitar conflictos si múltiples instancias corren accidentalmente.
- **DLQ Consumer (`catalog-service dlq-consumer`)**: Solo 1 instancia activa recomendada. Múltiples instancias pueden procesar el mismo mensaje (idempotencia implementada).

## Notas de Implementación

### batch_id vs ingestion_id

El `batch_id` del evento `evt.ingest.accepted.v1` corresponde al `id` de la tabla `ingestion` (también conocido como `ingestion_id` en la tabla `ingestion_item`).

**Relación:**
```
ingestion.id → batch_id (en evento)
              ↓
ingestion_item.ingestion_id (FK → ingestion.id)
```

**En el handler:**
```python
# El evento contiene batch_id
batch_id_str = event.payload.get("batch_id")
batch_id = UUID(batch_id_str)

# Se usa para consultar ingestion_item
items = await ingestion_repo.get_pending_items(batch_id)
# WHERE ingestion_id = batch_id
```

### game_code Multi-TCG

El código de juego se obtiene dinámicamente desde la tabla `ingestion`:

```python
# Consultar game_code para el batch
game_code = await ingestion_repo.get_game_code_for_ingestion(batch_id)
# JOIN: ingestion → game (code)

# Fallback a MTG si no se encuentra
if not game_code:
    game_code = "mtg"
```

Esto permite que el servicio soporte múltiples TCGs (MTG, Pokémon, Yu-Gi-Oh!) sin hardcoding.

### Dead Letter Queue (DLQ)

Mensajes que fallan después de `max_deliver=5` intentos se mueven automáticamente a:

- **Stream:** `S_DLQ`
- **Subject:** `dlq.evt.ingest.accepted.v1`

El DLQ Consumer monitorea estos mensajes y:
- Registra el error en logs con detalles completos
- Almacena un registro en `processed_event` para evitar re-procesamiento
- Emite un ACK para limpiar el mensaje de la DLQ

**Ejecutar DLQ Consumer:**
```bash
catalog-service dlq-consumer
```

## Próximos Pasos

1. **Métricas**: Exponer métricas de consumer lag y outbox size
2. **Alertas**: Configurar alertas cuando DLQ tenga mensajes
3. **Rate limiting**: Limitar procesamiento concurrente por tenant
4. **Batch resolution**: Resolver múltiples cartas en una sola consulta

## Troubleshooting

### El consumer no recibe mensajes

Verificar que el stream y el consumer estén creados en NATS:

```bash
# Verificar streams
nats stream ls

# Verificar consumidores
nats consumer info S_EVT catalog-service

# Verificar mensajes en el stream
nats stream msgs S_EVT
```

### Eventos quedan en outbox sin publicarse

Verificar que el outbox relay esté corriendo:

```bash
# Consultar eventos pendientes
psql -c "SELECT COUNT(*) FROM outbox_event WHERE published_at IS NULL;"

# Ver errores de publicación
psql -c "SELECT * FROM outbox_event WHERE retry_count > 0 LIMIT 10;"
```

### Eventos duplicados procesados

Verificar la tabla `processed_event`:

```bash
psql -c "SELECT * FROM processed_event WHERE consumer_name = 'catalog-service' ORDER BY processed_at DESC LIMIT 10;"
```

### El consumer consume 100% de CPU

**Síntoma:** El proceso del consumer consume el 100% de CPU incluso en idle.

**Causa:** Tight loop en el bucle de procesamiento de mensajes (corregido en v1.0).

**Verificación:**
```bash
# Revisar el código del consumer
grep -A 5 "for msg in messages" src/catalog_service/nats/consumer.py
grep -A 5 "for msg in messages" src/catalog_service/nats/dlq_consumer.py
```

**Solución aplicada (v1.0):** Pausas estratégicas después de procesar mensajes:
```python
# Consumer principal
for msg in messages:
    if not self._running:
        break
    await self._process_message(msg)
if messages:
    await asyncio.sleep(0.05)  # <- Evita tight loop
```

## Optimizaciones de CPU y Memoria

### Consumer y DLQ Consumer

Para evitar "tight loops" que consumen el 100% de CPU, los consumidores implementan pausas estratégicas:

**Configuración (desde v1.0):**
- Pausa de 0.05s después de procesar mensajes
- Pausa de 0.1s cuando no hay mensajes (timeout)
- Verificación de `_running` antes de procesar cada mensaje
- Verificación de `_running` en el handler del DLQ consumer

### Outbox Relay

El outbox relay implementa:
- **Commits por chunk:** Commits periódicos cada 50 items para evitar pérdida de progreso
- **Pausas estratégicas:** 0.01s entre batches, 5s cuando no hay eventos
- **move_to_poison con LIMIT:** Respeta el parámetro limit para evitar locks largos

### Handler con Backpressure

El handler de ingesta implementa:
- **Bounded queue:** Máximo 100 items en memoria
- **Workers con timeout:** 5 segundos de timeout en queue.get()
- **Shutdown event:** Señal explícita para cancelación
- **Chunk-based commits:** Commits cada 50 items + commit final

**Ver más:** [Plan de correcciones](10_PLAN_CORRECCIONES.md)

## Tests

### Ejecutar tests NATS

```bash
cd microservices/catalog
pytest tests/test_nats*.py -v
```

**Resultado esperado:** 23/23 tests pasando ✅

```
tests/test_nats_consumer.py::test_consumer_stops_immediately - PASSED
tests/test_nats_consumer.py::test_consumer_fetch_empty_batch - PASSED
tests/test_nats_dlq.py::test_dlq_consumer_stops_respectfully - PASSED
tests/test_nats_handler.py::test_handler_is_idempotent - PASSED
tests/test_nats_publisher.py::test_outbox_relay_stops - PASSED
... (23 total)
```

### Tests de integración (requieren NATS corriendo)

```bash
# Iniciar NATS
cd infra && docker compose up -d nats

# Ejecutar tests de integración
pytest tests/test_nats*.py -v
```

## Referencias

- [Documentación de implementación](07_NATS_IMPLEMENTATION.md)
- [Esquema de eventos](../../../docs/03_EVENTOS.md)
- [Arquitectura](../../../docs/01_ARQUITECTURA.md)
- [NATS JetStream docs](https://docs.nats.io/nats-concepts/jetstream)
