"""NATS integration for Catalog Service."""

from catalog_service.nats.client import NatsService
from catalog_service.nats.consumer import IngestAcceptedConsumer
from catalog_service.nats.dlq_consumer import DLQConsumer
from catalog_service.nats.manager import NatsServiceManager
from catalog_service.nats.publisher import OutboxRelay

__all__ = [
    "NatsService",
    "IngestAcceptedConsumer",
    "DLQConsumer",
    "OutboxRelay",
    "NatsServiceManager",
]
