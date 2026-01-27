# Implementación NATS para Catalog Service

Este documento describe el diseño e implementación del consumer/publisher NATS para integrar el Catalog Service en la arquitectura event-driven.

## 1. Resumen

El Catalog Service debe:
- **Consumir**: `evt.ingest.accepted.v1` (desde Ingest Service)
- **Producir**: `evt.catalog.resolved.v1`, `evt.catalog.unresolved.v1`, `evt.catalog.failed.v1`

## 2. Flujo de Eventos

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

## 3. Esquemas de Eventos

### 3.1 Evento Consumido: `evt.ingest.accepted.v1`

```python
# Ubicación: packages/events/src/mtcg_events/events/ingest.py

class IngestAcceptedEvent(BusinessEventEnvelope):
    """
    Payload:
    - batch_id: UUID del batch de ingesta
    - source: "scan" | "csv" | "import" | "paste"
    - item_count: Cantidad de items en el batch
    - accepted_at: Timestamp ISO8601

    Headers del envelope:
    - event_id: UUID único del evento
    - tenant_id: ID del tenant
    - user_id: ID del usuario
    - correlation_id: ID para trazabilidad
    - idempotency_key: Clave para deduplicación
    """
```

### 3.2 Eventos Producidos

```python
# Ubicación: packages/events/src/mtcg_events/events/catalog.py

# 1. Carta resuelta exitosamente
CatalogResolvedEvent.create(
    event_id=uuid4(),
    occurred_at=datetime.now(UTC),
    tenant_id="...",
    user_id="...",
    correlation_id="...",       # Mismo del evento original
    idempotency_key="...",      # batch_id:item_index
    batch_id=batch_id,
    item_index=0,
    raw_text="Lightning Bolt",
    quantity=4,
    card_info=ResolvedCardInfo(
        catalog_card_id="scryfall-id",
        name="Lightning Bolt",
        set_code="m10",
        set_name="Magic 2010",
        collector_number="146",
        tcg="mtg",
        rarity="common",
        image_uri="https://..."
    )
)

# 2. Carta no resuelta (ambigua o no encontrada)
CatalogUnresolvedEvent.create(
    ...,
    reason=ResolutionReason.AMBIGUOUS,  # o NOT_FOUND, INVALID_FORMAT
    candidates=[
        CandidateCard(catalog_card_id="...", name="...", set_code="...", confidence=0.85),
        CandidateCard(catalog_card_id="...", name="...", set_code="...", confidence=0.75),
    ]
)

# 3. Error de sistema
CatalogFailedEvent.create(
    ...,
    error_code="DATABASE_ERROR",
    error_message="Connection timeout"
)
```

## 4. Estructura de Archivos a Crear

```
src/catalog_service/
├── nats/
│   ├── __init__.py           # Exports públicos
│   ├── client.py             # NatsClient: conexión, reconexión, health
│   ├── consumer.py           # IngestAcceptedConsumer
│   ├── publisher.py          # OutboxPublisher (relay)
│   └── handlers.py           # IngestAcceptedHandler
├── services/
│   └── resolution.py         # CardResolutionService
└── db/
    ├── outbox.py             # OutboxRepository
    └── ingestion.py          # IngestionRepository (read-only)
```

## 5. Patrón Outbox

### 5.1 Por qué es necesario

Sin Outbox, hay dos escenarios problemáticos:

```
Escenario A: Commit BD → Publish NATS falla
- La BD tiene el cambio
- El evento nunca se envió
- Inconsistencia: Library Service no sabe del cambio

Escenario B: Publish NATS → Commit BD falla
- El evento se envió
- La BD hizo rollback
- Inconsistencia: Library Service recibió datos que no existen
```

### 5.2 Solución con Outbox

```
┌─────────────────────────────────────────────────────────────┐
│                    TRANSACCIÓN ÚNICA                        │
│                                                             │
│  1. UPDATE ingestion_item SET status='resolved', ...        │
│  2. INSERT INTO outbox_event (topic, event_id, payload)     │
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
              │      UPDATE outbox_event  │
              │        SET published_at   │
              └───────────────────────────┘
```

### 5.3 Tablas Utilizadas (ya existen en el esquema)

```sql
-- infra/postgres/init/06_schema_outbox.sql

-- Para publicar eventos
CREATE TABLE outbox_event (
    id              UUID PRIMARY KEY,
    topic           VARCHAR(200) NOT NULL,     -- "evt.catalog.resolved.v1"
    partition_key   VARCHAR(200),              -- "tenant_id:user_id"
    event_id        UUID NOT NULL,
    event_type      VARCHAR(200) NOT NULL,
    payload         JSONB NOT NULL,
    published_at    TIMESTAMPTZ,               -- NULL = pendiente
    retry_count     INTEGER DEFAULT 0,
    last_error      TEXT,
    occurred_at     TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- Para idempotencia del consumer
CREATE TABLE processed_event (
    event_id        UUID PRIMARY KEY,
    consumer_name   VARCHAR(100) NOT NULL,
    processed_at    TIMESTAMPTZ DEFAULT NOW()
);
```

## 6. Implementación Detallada

### 6.1 Cliente NATS (`nats/client.py`)

```python
"""Cliente NATS con manejo de conexión y JetStream."""

import asyncio
import logging
from typing import Callable

import nats
from nats.js import JetStreamContext
from nats.aio.client import Client as NatsClient

from catalog_service.config import get_settings

logger = logging.getLogger(__name__)


class NatsService:
    """Servicio NATS con JetStream para el Catalog Service."""

    def __init__(self):
        self._nc: NatsClient | None = None
        self._js: JetStreamContext | None = None
        self._settings = get_settings()

    async def connect(self) -> None:
        """Conectar a NATS con reconexión automática."""
        self._nc = await nats.connect(
            servers=[self._settings.nats_url],
            reconnect_time_wait=2,
            max_reconnect_attempts=-1,  # Infinito
            error_cb=self._error_callback,
            disconnected_cb=self._disconnected_callback,
            reconnected_cb=self._reconnected_callback,
        )
        self._js = self._nc.jetstream()
        logger.info(f"Connected to NATS at {self._settings.nats_url}")

    async def close(self) -> None:
        """Cerrar conexión."""
        if self._nc:
            await self._nc.drain()
            await self._nc.close()
            logger.info("NATS connection closed")

    @property
    def jetstream(self) -> JetStreamContext:
        """Obtener contexto JetStream."""
        if not self._js:
            raise RuntimeError("NATS not connected")
        return self._js

    @property
    def is_connected(self) -> bool:
        return self._nc is not None and self._nc.is_connected

    async def _error_callback(self, e: Exception) -> None:
        logger.error(f"NATS error: {e}")

    async def _disconnected_callback(self) -> None:
        logger.warning("NATS disconnected")

    async def _reconnected_callback(self) -> None:
        logger.info("NATS reconnected")


# Singleton
_nats_service: NatsService | None = None

async def get_nats_service() -> NatsService:
    global _nats_service
    if _nats_service is None:
        _nats_service = NatsService()
        await _nats_service.connect()
    return _nats_service
```

### 6.2 Consumer (`nats/consumer.py`)

```python
"""Consumer para evt.ingest.accepted.v1."""

import asyncio
import logging
from uuid import UUID

from nats.js import JetStreamContext
from nats.js.api import ConsumerConfig, AckPolicy, DeliverPolicy

from catalog_service.nats.handlers import IngestAcceptedHandler

logger = logging.getLogger(__name__)

CONSUMER_NAME = "catalog-service"
SUBJECT = "evt.ingest.accepted.v1"
STREAM = "S_EVT"


class IngestAcceptedConsumer:
    """Consumer de eventos de ingesta aceptada."""

    def __init__(
        self,
        js: JetStreamContext,
        handler: IngestAcceptedHandler,
    ):
        self._js = js
        self._handler = handler
        self._subscription = None
        self._running = False

    async def start(self) -> None:
        """Iniciar el consumer."""
        # Crear/obtener el consumer durable
        config = ConsumerConfig(
            durable_name=CONSUMER_NAME,
            filter_subject=SUBJECT,
            ack_policy=AckPolicy.EXPLICIT,
            max_deliver=5,                    # Reintentos antes de DLQ
            ack_wait=30,                      # 30 segundos para procesar
            deliver_policy=DeliverPolicy.ALL,
        )

        # Suscribirse con pull-based consumer
        self._subscription = await self._js.pull_subscribe(
            subject=SUBJECT,
            durable=CONSUMER_NAME,
            stream=STREAM,
            config=config,
        )

        self._running = True
        logger.info(f"Consumer started for {SUBJECT}")

        # Loop de procesamiento
        while self._running:
            try:
                messages = await self._subscription.fetch(batch=10, timeout=5)
                for msg in messages:
                    await self._process_message(msg)
            except asyncio.TimeoutError:
                continue  # Sin mensajes, continuar
            except Exception as e:
                logger.exception(f"Error fetching messages: {e}")
                await asyncio.sleep(1)

    async def stop(self) -> None:
        """Detener el consumer."""
        self._running = False
        if self._subscription:
            await self._subscription.unsubscribe()
        logger.info("Consumer stopped")

    async def _process_message(self, msg) -> None:
        """Procesar un mensaje individual."""
        try:
            await self._handler.handle(msg.data)
            await msg.ack()
            logger.debug(f"Message processed and acked")
        except Exception as e:
            logger.exception(f"Error processing message: {e}")
            # No hacer ack - NATS reintentará
            await msg.nak(delay=5)  # Retraso de 5 segundos
```

### 6.3 Handler (`nats/handlers.py`)

```python
"""Handlers para eventos NATS."""

import json
import logging
from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from mtcg_events import (
    IngestAcceptedEvent,
    CatalogResolvedEvent,
    CatalogUnresolvedEvent,
    CatalogFailedEvent,
    ResolvedCardInfo,
    CandidateCard,
    ResolutionReason,
)

from catalog_service.db.outbox import OutboxRepository, ProcessedEventRepository
from catalog_service.db.ingestion import IngestionRepository
from catalog_service.services.resolution import CardResolutionService

logger = logging.getLogger(__name__)


class IngestAcceptedHandler:
    """Handler para evt.ingest.accepted.v1."""

    def __init__(
        self,
        session_factory,
        resolution_service: CardResolutionService,
    ):
        self._session_factory = session_factory
        self._resolution_service = resolution_service

    async def handle(self, raw_data: bytes) -> None:
        """Procesar evento de ingesta aceptada."""
        # 1. Deserializar evento
        data = json.loads(raw_data)
        event = IngestAcceptedEvent(**data)

        logger.info(
            f"Processing ingest accepted event",
            extra={
                "event_id": str(event.event_id),
                "batch_id": event.payload["batch_id"],
                "correlation_id": event.correlation_id,
            }
        )

        async with self._session_factory() as session:
            # 2. Verificar idempotencia
            processed_repo = ProcessedEventRepository(session)
            if await processed_repo.is_processed(event.event_id, "catalog-service"):
                logger.info(f"Event {event.event_id} already processed, skipping")
                return

            # 3. Obtener items de la ingesta
            ingestion_repo = IngestionRepository(session)
            batch_id = UUID(event.payload["batch_id"])
            items = await ingestion_repo.get_pending_items(batch_id)

            if not items:
                logger.warning(f"No pending items found for batch {batch_id}")
                return

            # 4. Procesar cada item
            outbox_repo = OutboxRepository(session)

            for item in items:
                try:
                    result = await self._resolution_service.resolve(
                        raw_text=item.raw_text,
                        game_code="mtg",
                    )

                    if result.is_resolved:
                        # Crear evento resolved
                        resolved_event = CatalogResolvedEvent.create(
                            event_id=uuid4(),
                            occurred_at=datetime.now(UTC),
                            tenant_id=event.tenant_id,
                            user_id=event.user_id,
                            correlation_id=event.correlation_id,
                            idempotency_key=f"{batch_id}:{item.item_index}",
                            batch_id=batch_id,
                            item_index=item.item_index,
                            raw_text=item.raw_text,
                            quantity=item.quantity,
                            card_info=result.card_info,
                        )
                        await outbox_repo.insert(resolved_event)

                        # Actualizar estado del item
                        await ingestion_repo.mark_resolved(
                            item.id,
                            result.catalog_item_id,
                        )
                    else:
                        # Crear evento unresolved
                        unresolved_event = CatalogUnresolvedEvent.create(
                            event_id=uuid4(),
                            occurred_at=datetime.now(UTC),
                            tenant_id=event.tenant_id,
                            user_id=event.user_id,
                            correlation_id=event.correlation_id,
                            idempotency_key=f"{batch_id}:{item.item_index}",
                            batch_id=batch_id,
                            item_index=item.item_index,
                            raw_text=item.raw_text,
                            reason=result.reason,
                            candidates=result.candidates,
                        )
                        await outbox_repo.insert(unresolved_event)

                        await ingestion_repo.mark_unresolved(
                            item.id,
                            result.reason.value,
                            result.candidates,
                        )

                except Exception as e:
                    logger.exception(f"Error resolving item {item.id}")

                    # Crear evento failed
                    failed_event = CatalogFailedEvent.create(
                        event_id=uuid4(),
                        occurred_at=datetime.now(UTC),
                        tenant_id=event.tenant_id,
                        user_id=event.user_id,
                        correlation_id=event.correlation_id,
                        idempotency_key=f"{batch_id}:{item.item_index}",
                        batch_id=batch_id,
                        item_index=item.item_index,
                        error_code="RESOLUTION_ERROR",
                        error_message=str(e),
                    )
                    await outbox_repo.insert(failed_event)

                    await ingestion_repo.mark_failed(item.id, str(e))

            # 5. Marcar evento como procesado
            await processed_repo.mark_processed(event.event_id, "catalog-service")

            # 6. Commit transacción
            await session.commit()

        logger.info(f"Finished processing batch {batch_id}")
```

### 6.4 Publisher/Relay (`nats/publisher.py`)

```python
"""Outbox relay para publicar eventos a NATS."""

import asyncio
import json
import logging

from nats.js import JetStreamContext
from sqlalchemy.ext.asyncio import AsyncSession

from catalog_service.db.outbox import OutboxRepository

logger = logging.getLogger(__name__)


class OutboxRelay:
    """Relay que lee outbox y publica a NATS."""

    def __init__(
        self,
        js: JetStreamContext,
        session_factory,
        batch_size: int = 100,
        poll_interval: float = 1.0,
    ):
        self._js = js
        self._session_factory = session_factory
        self._batch_size = batch_size
        self._poll_interval = poll_interval
        self._running = False

    async def start(self) -> None:
        """Iniciar el relay."""
        self._running = True
        logger.info("Outbox relay started")

        while self._running:
            try:
                published = await self._publish_pending()
                if published == 0:
                    await asyncio.sleep(self._poll_interval)
            except Exception as e:
                logger.exception(f"Error in outbox relay: {e}")
                await asyncio.sleep(self._poll_interval)

    async def stop(self) -> None:
        """Detener el relay."""
        self._running = False
        logger.info("Outbox relay stopped")

    async def _publish_pending(self) -> int:
        """Publicar eventos pendientes."""
        async with self._session_factory() as session:
            repo = OutboxRepository(session)
            events = await repo.get_unpublished(limit=self._batch_size)

            if not events:
                return 0

            published = 0
            for event in events:
                try:
                    # Publicar a NATS
                    await self._js.publish(
                        subject=event.topic,
                        payload=json.dumps(event.payload).encode(),
                        headers={
                            "event_id": str(event.event_id),
                            "event_type": event.event_type,
                        },
                    )

                    # Marcar como publicado
                    await repo.mark_published(event.id)
                    published += 1

                except Exception as e:
                    logger.error(f"Failed to publish event {event.id}: {e}")
                    await repo.increment_retry(event.id, str(e))

            await session.commit()

            if published > 0:
                logger.info(f"Published {published} events")

            return published
```

### 6.5 Resolution Service (`services/resolution.py`)

```python
"""Servicio de resolución de cartas."""

import logging
from dataclasses import dataclass
from uuid import UUID

from mtcg_events import ResolvedCardInfo, CandidateCard, ResolutionReason

from catalog_service.adapters.scryfall import ScryfallAdapter
from catalog_service.db.repository import CatalogRepository

logger = logging.getLogger(__name__)


@dataclass
class ResolutionResult:
    """Resultado de la resolución de una carta."""
    is_resolved: bool
    catalog_item_id: UUID | None = None
    card_info: ResolvedCardInfo | None = None
    reason: ResolutionReason | None = None
    candidates: list[CandidateCard] | None = None


class CardResolutionService:
    """Servicio para resolver cartas contra el catálogo."""

    CONFIDENCE_THRESHOLD = 0.9  # 90% para auto-resolver

    def __init__(self, catalog_repo: CatalogRepository):
        self._catalog_repo = catalog_repo

    async def resolve(
        self,
        raw_text: str,
        game_code: str = "mtg",
    ) -> ResolutionResult:
        """Resolver una carta desde texto crudo."""

        # 1. Buscar en catálogo local por nombre
        items = await self._catalog_repo.search_by_name(
            game_id=...,  # Obtener de game table
            name=raw_text,
            limit=10,
        )

        if not items:
            # No encontrada localmente, buscar en Scryfall
            return await self._resolve_via_scryfall(raw_text)

        # 2. Evaluar coincidencias
        if len(items) == 1:
            # Única coincidencia
            item = items[0]
            return ResolutionResult(
                is_resolved=True,
                catalog_item_id=item.id,
                card_info=ResolvedCardInfo(
                    catalog_card_id=str(item.id),
                    name=item.canonical_name,
                    set_code=item.set_code,
                    set_name=item.attributes.get("set_name", ""),
                    collector_number=item.collector_number,
                    tcg=game_code,
                    rarity=item.rarity,
                    image_uri=item.image_uri,
                ),
            )

        # 3. Múltiples coincidencias - verificar si hay exacta
        exact_match = next(
            (i for i in items if i.canonical_name.lower() == raw_text.lower()),
            None
        )

        if exact_match:
            return ResolutionResult(
                is_resolved=True,
                catalog_item_id=exact_match.id,
                card_info=ResolvedCardInfo(
                    catalog_card_id=str(exact_match.id),
                    name=exact_match.canonical_name,
                    set_code=exact_match.set_code,
                    set_name=exact_match.attributes.get("set_name", ""),
                    collector_number=exact_match.collector_number,
                    tcg=game_code,
                    rarity=exact_match.rarity,
                    image_uri=exact_match.image_uri,
                ),
            )

        # 4. Ambiguo - retornar candidatos
        candidates = [
            CandidateCard(
                catalog_card_id=str(item.id),
                name=item.canonical_name,
                set_code=item.set_code,
                confidence=self._calculate_confidence(raw_text, item.canonical_name),
            )
            for item in items[:5]
        ]

        return ResolutionResult(
            is_resolved=False,
            reason=ResolutionReason.AMBIGUOUS,
            candidates=candidates,
        )

    async def _resolve_via_scryfall(self, raw_text: str) -> ResolutionResult:
        """Buscar en Scryfall cuando no está en catálogo local."""
        async with ScryfallAdapter() as adapter:
            results = await adapter.search_by_name(raw_text)

        if not results:
            return ResolutionResult(
                is_resolved=False,
                reason=ResolutionReason.NOT_FOUND,
            )

        # Si encontramos en Scryfall pero no en local,
        # significa que el catálogo no está actualizado
        return ResolutionResult(
            is_resolved=False,
            reason=ResolutionReason.NOT_IN_CATALOG,
            candidates=[
                CandidateCard(
                    catalog_card_id=r.get("id", ""),
                    name=r.get("name", ""),
                    set_code=r.get("set", ""),
                    confidence=0.8,
                )
                for r in results[:5]
            ],
        )

    def _calculate_confidence(self, query: str, name: str) -> float:
        """Calcular confianza de coincidencia."""
        query_lower = query.lower()
        name_lower = name.lower()

        if query_lower == name_lower:
            return 1.0
        if name_lower.startswith(query_lower):
            return 0.9
        if query_lower in name_lower:
            return 0.7
        return 0.5
```

### 6.6 Repositories (`db/outbox.py`)

```python
"""Repositories para outbox y processed_event."""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from mtcg_events import EventEnvelope


class OutboxEvent:
    """Modelo para outbox_event (no usar ORM, tabla ya existe)."""
    id: UUID
    topic: str
    partition_key: str | None
    event_id: UUID
    event_type: str
    payload: dict
    published_at: datetime | None
    retry_count: int
    last_error: str | None
    occurred_at: datetime
    created_at: datetime


class OutboxRepository:
    """Repository para outbox_event."""

    def __init__(self, session: AsyncSession):
        self._session = session

    async def insert(self, event: EventEnvelope) -> None:
        """Insertar evento en outbox."""
        await self._session.execute(
            """
            INSERT INTO outbox_event (
                id, topic, partition_key, event_id, event_type,
                payload, occurred_at
            ) VALUES (
                gen_random_uuid(), :topic, :partition_key, :event_id,
                :event_type, :payload, :occurred_at
            )
            """,
            {
                "topic": event.event_type,
                "partition_key": f"{event.tenant_id}:{event.user_id}",
                "event_id": event.event_id,
                "event_type": event.event_type,
                "payload": event.model_dump_json(),
                "occurred_at": event.occurred_at,
            }
        )

    async def get_unpublished(self, limit: int = 100) -> list[OutboxEvent]:
        """Obtener eventos no publicados."""
        result = await self._session.execute(
            """
            SELECT id, topic, partition_key, event_id, event_type,
                   payload, retry_count, occurred_at
            FROM outbox_event
            WHERE published_at IS NULL
              AND retry_count < 5
            ORDER BY occurred_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """,
            {"limit": limit}
        )
        return result.fetchall()

    async def mark_published(self, outbox_id: UUID) -> None:
        """Marcar evento como publicado."""
        await self._session.execute(
            """
            UPDATE outbox_event
            SET published_at = NOW()
            WHERE id = :id
            """,
            {"id": outbox_id}
        )

    async def increment_retry(self, outbox_id: UUID, error: str) -> None:
        """Incrementar contador de reintentos."""
        await self._session.execute(
            """
            UPDATE outbox_event
            SET retry_count = retry_count + 1,
                last_error = :error
            WHERE id = :id
            """,
            {"id": outbox_id, "error": error}
        )


class ProcessedEventRepository:
    """Repository para processed_event (idempotencia)."""

    def __init__(self, session: AsyncSession):
        self._session = session

    async def is_processed(self, event_id: UUID, consumer_name: str) -> bool:
        """Verificar si un evento ya fue procesado."""
        result = await self._session.execute(
            """
            SELECT 1 FROM processed_event
            WHERE event_id = :event_id AND consumer_name = :consumer_name
            """,
            {"event_id": event_id, "consumer_name": consumer_name}
        )
        return result.scalar() is not None

    async def mark_processed(self, event_id: UUID, consumer_name: str) -> None:
        """Marcar evento como procesado."""
        await self._session.execute(
            """
            INSERT INTO processed_event (event_id, consumer_name)
            VALUES (:event_id, :consumer_name)
            ON CONFLICT DO NOTHING
            """,
            {"event_id": event_id, "consumer_name": consumer_name}
        )
```

### 6.7 CLI Commands (`main.py` - agregar)

```python
@cli.command("consumer")
def run_consumer():
    """Run the NATS event consumer."""

    async def start_consumer():
        from catalog_service.nats.client import get_nats_service
        from catalog_service.nats.consumer import IngestAcceptedConsumer
        from catalog_service.nats.handlers import IngestAcceptedHandler
        from catalog_service.services.resolution import CardResolutionService

        nats_service = await get_nats_service()

        handler = IngestAcceptedHandler(
            session_factory=get_db_session,
            resolution_service=CardResolutionService(...),
        )

        consumer = IngestAcceptedConsumer(
            js=nats_service.jetstream,
            handler=handler,
        )

        try:
            await consumer.start()
        except KeyboardInterrupt:
            await consumer.stop()
            await nats_service.close()

    asyncio.run(start_consumer())


@cli.command("outbox-relay")
def run_outbox_relay():
    """Run the outbox relay to publish events to NATS."""

    async def start_relay():
        from catalog_service.nats.client import get_nats_service
        from catalog_service.nats.publisher import OutboxRelay

        nats_service = await get_nats_service()

        relay = OutboxRelay(
            js=nats_service.jetstream,
            session_factory=get_db_session,
        )

        try:
            await relay.start()
        except KeyboardInterrupt:
            await relay.stop()
            await nats_service.close()

    asyncio.run(start_relay())
```

## 7. Configuración NATS JetStream

### 7.1 Consumer Config

```python
ConsumerConfig(
    durable_name="catalog-service",     # Nombre persistente
    filter_subject="evt.ingest.accepted.v1",
    ack_policy=AckPolicy.EXPLICIT,      # ACK manual obligatorio
    max_deliver=5,                       # 5 reintentos antes de DLQ
    ack_wait=30,                         # 30 segundos timeout
    deliver_policy=DeliverPolicy.ALL,   # Desde el inicio
)
```

### 7.2 Streams (ya configurados en infra/)

| Stream | Subjects | Retención |
|--------|----------|-----------|
| S_CMD | cmd.> | WorkQueue |
| S_EVT | evt.> | 7-30 días |
| S_SYS | sys.> | 7 días |
| S_DLQ | dlq.> | Limits |

## 8. Tests a Implementar

```python
# tests/test_nats_consumer.py
- test_handle_ingest_accepted_resolves_card
- test_handle_ingest_accepted_unresolved_ambiguous
- test_handle_ingest_accepted_unresolved_not_found
- test_handle_ingest_accepted_idempotent
- test_handle_ingest_accepted_transaction_rollback

# tests/test_outbox_relay.py
- test_relay_publishes_pending_events
- test_relay_marks_published
- test_relay_handles_nats_error
- test_relay_retries_on_failure

# tests/test_resolution_service.py
- test_resolve_exact_match
- test_resolve_ambiguous_multiple_candidates
- test_resolve_not_found
- test_resolve_via_scryfall_fallback
```

## 9. Orden de Implementación

1. **`db/outbox.py`** - Repositories para outbox y processed_event
2. **`db/ingestion.py`** - Repository para leer ingestion_item
3. **`nats/client.py`** - Cliente NATS con reconexión
4. **`services/resolution.py`** - Lógica de resolución
5. **`nats/handlers.py`** - Handler del evento
6. **`nats/consumer.py`** - Consumer JetStream
7. **`nats/publisher.py`** - Outbox relay
8. **CLI commands** - `consumer` y `outbox-relay`
9. **Tests**

## 10. Variables de Entorno Adicionales

```bash
# .env
NATS_URL=__REDACTADO_NATS_USER_PASS__//localhost:4222
NATS_CONSUMER_NAME=catalog-service
NATS_CONSUMER_BATCH_SIZE=10
NATS_CONSUMER_ACK_WAIT=30

OUTBOX_RELAY_BATCH_SIZE=100
OUTBOX_RELAY_POLL_INTERVAL=1.0
```

## 11. Deployment

### Docker Compose (agregar a infra/)

```yaml
catalog-consumer:
  build: ../microservices/catalog
  command: catalog-service consumer
  depends_on:
    - postgres
    - nats
  environment:
    - DATABASE_URL=postgresql://...
    - NATS_URL=__REDACTADO_NATS_USER_PASS__//nats:4222

catalog-outbox-relay:
  build: ../microservices/catalog
  command: catalog-service outbox-relay
  depends_on:
    - postgres
    - nats
  environment:
    - DATABASE_URL=postgresql://...
    - NATS_URL=__REDACTADO_NATS_USER_PASS__//nats:4222
```

## 12. Observabilidad

### Métricas a exponer

- `catalog_events_consumed_total` - Total de eventos consumidos
- `catalog_events_resolved_total` - Total de cartas resueltas
- `catalog_events_unresolved_total` - Total de cartas no resueltas
- `catalog_events_failed_total` - Total de errores
- `catalog_outbox_pending_count` - Eventos pendientes en outbox
- `catalog_consumer_lag` - Lag del consumer

### Logs estructurados

```python
logger.info(
    "Event processed",
    extra={
        "event_id": str(event.event_id),
        "correlation_id": event.correlation_id,
        "tenant_id": event.tenant_id,
        "batch_id": batch_id,
        "result": "resolved|unresolved|failed",
    }
)
```
