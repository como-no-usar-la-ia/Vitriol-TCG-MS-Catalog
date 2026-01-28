"""NATS integration for Catalog Service."""

from catalog_service.nats.client import get_nats_service, close_nats_service, NatsService
from catalog_service.nats.consumer import IngestAcceptedConsumer
from catalog_service.nats.dlq_consumer import DLQConsumer
from catalog_service.nats.publisher import OutboxRelay
from catalog_service.nats.manager import NatsServiceManager

__all__ = [
    "get_nats_service",
    "close_nats_service",
    "NatsService",
    "IngestAcceptedConsumer",
    "DLQConsumer",
    "OutboxRelay",
    "NatsServiceManager",
]
