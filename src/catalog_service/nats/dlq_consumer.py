"""NATS JetStream consumer for Dead Letter Queue (DLQ).

Monitors messages that failed after max_deliver retries.
"""

import asyncio
import json
import logging
from datetime import UTC, datetime

from nats.js import JetStreamContext
from nats.js.api import ConsumerConfig, AckPolicy, DeliverPolicy

from mtcg_events.events.ingest import IngestAcceptedEvent

logger = logging.getLogger(__name__)

DLQ_SUBJECT = "dlq.evt.ingest.accepted.v1"
DLQ_STREAM = "S_DLQ"
CONSUMER_NAME = "catalog-service-dlq-monitor"


class DLQConsumer:
    """Consumer for monitoring dead letter queue messages.

    This consumer:
    - Monitors messages that failed after max_deliver retries
    - Logs detailed error information
    - Emits system events for monitoring/alerting
    - Marks messages as processed to avoid re-processing
    """

    def __init__(
        self,
        js: JetStreamContext,
        session_factory,
        consumer_name: str = CONSUMER_NAME,
    ) -> None:
        """Initialize DLQ consumer.

        Args:
            js: JetStream context
            session_factory: Factory for creating DB sessions
            consumer_name: Consumer name for durable subscription
        """
        self._js = js
        self._session_factory = session_factory
        self._consumer_name = consumer_name
        self._subscription = None
        self._running = False

    async def start(self) -> None:
        """Start the DLQ consumer.

        Creates/updates durable consumer and begins fetching messages.
        """
        # Configure durable consumer for DLQ
        config = ConsumerConfig(
            durable_name=self._consumer_name,
            filter_subject=DLQ_SUBJECT,
            ack_policy=AckPolicy.EXPLICIT,
            max_deliver=1,  # Only process once from DLQ
            ack_wait=30,  # 30 seconds to process
            deliver_policy=DeliverPolicy.ALL,
        )

        # Subscribe with pull-based consumer
        self._subscription = await self._js.pull_subscribe(
            subject=DLQ_SUBJECT,
            durable=self._consumer_name,
            stream=DLQ_STREAM,
            config=config,
        )

        self._running = True
        logger.info(f"DLQ Consumer started for {DLQ_SUBJECT} (stream: {DLQ_STREAM})")

        # Message processing loop
        while self._running:
            try:
                messages = await self._subscription.fetch(batch=10, timeout=5)
                # Check if we should still be running before processing
                if not self._running:
                    break
                # Process messages
                for msg in messages:
                    if not self._running:
                        break
                    await self._process_message(msg)
            except asyncio.TimeoutError:
                # No messages - verify we should still be running
                if not self._running:
                    break
                # Small pause to avoid tight CPU loop when idle
                await asyncio.sleep(0.1)
                continue
            except Exception as e:
                logger.exception(f"Error fetching DLQ messages: {e}")
                if not self._running:
                    break
                await asyncio.sleep(1)

    async def stop(self) -> None:
        """Stop the DLQ consumer."""
        self._running = False
        if self._subscription:
            try:
                await self._subscription.unsubscribe()
            except Exception as e:
                logger.warning(f"Error unsubscribing from DLQ: {e}")
        logger.info("DLQ Consumer stopped")

    async def _process_message(self, msg) -> None:
        """Process a single DLQ message.

        Args:
            msg: NATS message from DLQ
        """
        try:
            # Parse the original message
            data = json.loads(msg.data)

            # Try to parse as IngestAcceptedEvent
            try:
                event = IngestAcceptedEvent(**data)
            except Exception:
                # If parsing fails, log raw data
                self._log_dlq_message_raw(data, msg)
                await msg.ack()
                return

            # Log detailed DLQ information
            logger.error(
                "Message moved to DLQ - processing failed after retries",
                extra={
                    "event_id": str(event.event_id),
                    "batch_id": event.payload.get("batch_id"),
                    "tenant_id": event.tenant_id,
                    "user_id": event.user_id,
                    "correlation_id": event.correlation_id,
                    "raw_text": event.payload.get("raw_text"),
                    "dlq_subject": DLQ_SUBJECT,
                    "dlq_stream": DLQ_STREAM,
                },
            )

            # Store failure record in database for investigation
            await self._store_failure_record(event, msg)

            # Acknowledge to remove from DLQ
            await msg.ack()
            logger.debug(f"DLQ message acknowledged: {event.event_id}")

        except Exception as e:
            logger.exception(f"Error processing DLQ message: {e}")
            # Still acknowledge to avoid processing loop
            await msg.ack()

    def _log_dlq_message_raw(self, data: dict, msg) -> None:
        """Log raw DLQ message when event parsing fails."""
        logger.error(
            "Unparseable message in DLQ",
            extra={
                "raw_data": json.dumps(data),
                "subject": msg.subject,
                "reply": msg.reply,
            },
        )

    async def _store_failure_record(self, event: IngestAcceptedEvent, msg) -> None:
        """Store failure record in database for investigation.

        Args:
            event: The failed event
            msg: NATS message (may contain metadata about failures)
        """
        from catalog_service.db.outbox import ProcessedEventRepository

        async with self._session_factory() as session:
            try:
                # Check if we already recorded this failure
                processed_repo = ProcessedEventRepository(session)
                if await processed_repo.is_processed(
                    event.event_id, f"{self._consumer_name}-failed"
                ):
                    logger.debug(f"Failure already recorded for event {event.event_id}")
                    return

                # Mark as processed in DLQ context
                await processed_repo.mark_processed(
                    event.event_id, f"{self._consumer_name}-failed"
                )
                await session.commit()

            except Exception as e:
                logger.exception(f"Error storing failure record: {e}")
