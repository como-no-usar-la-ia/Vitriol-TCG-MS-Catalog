"""NATS Service lifecycle manager (uses mtcg-nats-common)."""

from mtcg_nats_common import NatsServiceManager as BaseNatsServiceManager

from catalog_service.nats.client import NatsService

# Re-export for use in CLI commands and other modules
NatsServiceManager = BaseNatsServiceManager

__all__ = ["NatsServiceManager", "NatsService"]
