"""Event handlers for NATS messages."""

import asyncio
import json
import logging
from datetime import UTC, datetime
from uuid import UUID, uuid4

from mtcg_events.events.catalog import (
    CatalogFailedEvent,
    CatalogResolvedEvent,
    CatalogUnresolvedEvent,
)
from mtcg_events.events.ingest import IngestAcceptedEvent

from catalog_service.db.ingestion import IngestionRepository
from catalog_service.db.outbox import OutboxRepository, ProcessedEventRepository

logger = logging.getLogger(__name__)

CONSUMER_NAME = "catalog-service"
CONCURRENCY_LIMIT = 10  # Max items to process concurrently


class IngestAcceptedHandler:
    """Handler for evt.ingest.accepted.v1 events."""

    def __init__(
        self,
        session_factory,
        resolution_service_factory,
    ) -> None:
        """Initialize handler.

        Args:
            session_factory: Factory for creating DB sessions
            resolution_service_factory: Factory for creating resolution services
        """
        self._session_factory = session_factory
        self._resolution_service_factory = resolution_service_factory

    async def handle(self, raw_data: bytes) -> None:
        """Process an ingest accepted event.

        This method:
        1. Deserializes the event
        2. Checks idempotency
        3. Fetches pending ingestion items
        4. Resolves each item (concurrently with semaphore limit)
        5. Emits resolved/unresolved/failed events to outbox
        6. Marks the event as processed
        """
        # 1. Deserialize event
        data = json.loads(raw_data)
        event = IngestAcceptedEvent(**data)

        logger.info(
            "Processing ingest accepted event",
            extra={
                "event_id": str(event.event_id),
                "batch_id": event.payload.get("batch_id"),
                "correlation_id": event.correlation_id,
            },
        )

        async with self._session_factory() as session:
            # 2. Check idempotency
            processed_repo = ProcessedEventRepository(session)
            if await processed_repo.is_processed(event.event_id, CONSUMER_NAME):
                logger.info(f"Event {event.event_id} already processed, skipping")
                return

            # 3. Get pending items from ingestion
            ingestion_repo = IngestionRepository(session)
            batch_id_str = event.payload.get("batch_id")
            if not batch_id_str:
                logger.error("Missing batch_id in event payload")
                return

            batch_id = UUID(batch_id_str)

            # Get game_code for this ingestion batch
            game_code = await ingestion_repo.get_game_code_for_ingestion(batch_id)
            if not game_code:
                # Fallback al default configurado
                from catalog_service.config import get_settings
                settings = get_settings()
                game_code = settings.resolution_default_game_code
                logger.warning(
                    f"No game_code found for batch {batch_id}, "
                    f"defaulting to '{game_code}'"
                )

            items = await ingestion_repo.get_pending_items(batch_id)

            if not items:
                logger.warning(f"No pending items found for batch {batch_id}")
                # Still mark as processed to avoid re-processing
                await processed_repo.mark_processed(event.event_id, CONSUMER_NAME)
                await session.commit()
                return

            # 4. Process each item concurrently with semaphore limit
            outbox_repo = OutboxRepository(session)
            resolution_service = self._resolution_service_factory(session)

            # Use bounded queue pattern for backpressure control
            # This prevents creating thousands of tasks for large batches
            await self._process_items_with_backpressure(
                items=items,
                event=event,
                batch_id=batch_id,
                game_code=game_code,
                resolution_service=resolution_service,
                outbox_repo=outbox_repo,
                ingestion_repo=ingestion_repo,
                session=session,
            )

            # 5. Mark event as processed
            await processed_repo.mark_processed(event.event_id, CONSUMER_NAME)

            # 6. Mark batch as completed
            await ingestion_repo.mark_batch_completed(batch_id)

            # 7. Commit transaction
            await session.commit()

            logger.info(
                f"Finished processing batch {batch_id}: {len(items)} items",
                extra={"batch_id": str(batch_id), "item_count": len(items)},
            )

    async def _resolve_and_persist_item(
        self,
        item,
        event,
        batch_id,
        game_code,
        resolution_service,
        outbox_repo,
        ingestion_repo,
    ) -> None:
        """Resolve a single item and persist results to DB.

        This method is called concurrently for multiple items.
        """
        try:
            result = await resolution_service.resolve(
                raw_text=item.raw_text,
                game_code=game_code,
            )

            if result.is_resolved:
                # Emit resolved event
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

                # Update item status
                await ingestion_repo.mark_resolved(
                    item.id,
                    result.catalog_item_id,
                )
                logger.debug(
                    f"Resolved item {item.id}: {item.raw_text} -> {result.catalog_item_id}"
                )

            else:
                # Emit unresolved event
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
                    candidates=result.candidates or [],
                )
                await outbox_repo.insert(unresolved_event)

                # Update item status
                await ingestion_repo.mark_unresolved(
                    item.id,
                    result.reason.value if result.reason else "unknown",
                    [c.model_dump() for c in result.candidates] if result.candidates else [],
                )
                logger.debug(
                    f"Unresolved item {item.id}: {item.raw_text} -> {result.reason}"
                )

        except Exception as e:
            logger.exception(f"Error resolving item {item.id}: {e}")

            # Emit failed event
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

            # Update item status
            await ingestion_repo.mark_failed(item.id, str(e))

    async def _process_items_with_backpressure(
        self,
        items,
        event,
        batch_id,
        game_code,
        resolution_service,
        outbox_repo,
        ingestion_repo,
        session,
    ) -> None:
        """Process items with bounded queue for backpressure control.

        This method prevents creating thousands of concurrent tasks for large batches.
        Instead, it uses a queue with a maximum size to limit memory usage.

        Args:
            items: List of ingestion items to process
            event: The original ingest accepted event
            batch_id: The batch ID
            game_code: Game code (mtg, pokemon, etc)
            resolution_service: Resolution service instance
            outbox_repo: Outbox repository
            ingestion_repo: Ingestion repository
            session: Database session for periodic commits
        """
        import asyncio

        # Configuration
        MAX_QUEUE_SIZE = 100  # Maximum pending items in queue
        WORKER_COUNT = CONCURRENCY_LIMIT  # Number of concurrent workers
        COMMIT_CHUNK_SIZE = 50  # Commit every N items

        # Create bounded queue and shutdown signal
        queue = asyncio.Queue(maxsize=MAX_QUEUE_SIZE)
        shutdown_event = asyncio.Event()  # Signal for explicit shutdown
        processed_count = 0  # Counter for periodic commits
        worker_exceptions = []  # Capture worker exceptions

        # Producer task: feeds items into the queue with error handling
        async def producer():
            try:
                for item in items:
                    if shutdown_event.is_set():  # Respect shutdown signal for cancellation
                        break
                    await queue.put(item)
                # Signal end of work with sentinels (not shutdown_event)
                for _ in range(WORKER_COUNT):
                    await queue.put(None)
            except Exception as e:
                logger.exception(f"Producer error: {e}")
                shutdown_event.set()  # Signal shutdown on error
                raise

        # Worker task: processes items from the queue with timeout
        async def worker(worker_id: int):
            nonlocal processed_count
            while True:
                try:
                    # Timeout of 5 seconds to avoid indefinite blocking
                    item = await asyncio.wait_for(
                        queue.get(),
                        timeout=5.0
                    )
                    try:
                        if item is None:  # Sentinel - no more work
                            break

                        # Check for cancellation (shutdown_event is for errors/cancellation only)
                        if shutdown_event.is_set():
                            # Put the item back so another worker can process it
                            await queue.put(item)
                            break

                        await self._resolve_and_persist_item(
                            item=item,
                            event=event,
                            batch_id=batch_id,
                            game_code=game_code,
                            resolution_service=resolution_service,
                            outbox_repo=outbox_repo,
                            ingestion_repo=ingestion_repo,
                        )
                        processed_count += 1

                        # Periodic commit every CHUNK_SIZE items
                        if processed_count % COMMIT_CHUNK_SIZE == 0:
                            await session.commit()
                            logger.info(
                                f"Committed {processed_count}/{len(items)} items "
                                f"for batch {batch_id}"
                            )

                    except Exception as e:
                        logger.exception(f"Worker {worker_id}: Error: {e}")
                        worker_exceptions.append(e)  # Capture for re-raise
                    finally:
                        # Always call task_done() for each item we got from queue
                        queue.task_done()

                except asyncio.TimeoutError:
                    # Timeout on queue.get - check if we should exit due to cancellation
                    if shutdown_event.is_set():
                        break
                    # Continue waiting if producer is still active
                    continue

        # Create and execute tasks
        producer_task = asyncio.create_task(producer())
        worker_tasks = [
            asyncio.create_task(worker(i))
            for i in range(WORKER_COUNT)
        ]

        # Wait for producer
        try:
            await producer_task
        except Exception as e:
            logger.error(f"Producer failed: {e}")
            # Cancel workers if producer failed
            for task in worker_tasks:
                task.cancel()

        # Wait for queue with timeout
        try:
            await asyncio.wait_for(queue.join(), timeout=300)  # 5 minute timeout
        except asyncio.TimeoutError:
            logger.error("Queue processing timed out after 5 minutes")
            shutdown_event.set()  # Signal shutdown
            for task in worker_tasks:
                if not task.done():
                    task.cancel()

        # Clean up workers
        results = await asyncio.gather(*worker_tasks, return_exceptions=True)
        for result in results:
            if isinstance(result, Exception) and result not in worker_exceptions:
                worker_exceptions.append(result)

        # Re-raise worker exceptions if any
        if worker_exceptions:
            raise RuntimeError(f"Worker errors: {worker_exceptions}")

        # Final commit for any remaining items
        if processed_count % COMMIT_CHUNK_SIZE != 0:
            await session.commit()
            logger.info(f"Final commit: {processed_count} items for batch {batch_id}")
