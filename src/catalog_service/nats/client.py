"""NATS client with connection management and JetStream."""

import logging

from mtcg_nats_common import BaseNatsService

from catalog_service.config import get_settings

logger = logging.getLogger(__name__)


class NatsService(BaseNatsService):
    """NATS service with JetStream for Catalog Service.

    Extends BaseNatsService with Catalog-specific configuration.

    Connection behavior:
    - Automatic reconnection with exponential backoff
    - Infinite retries by default (max_reconnect_attempts=-1)
    - Reconnect delay: 2 seconds between attempts
    - Connection name: Auto-generated using get_nats_client_id()

    Graceful shutdown:
    - Call close() to drain and close connection
    - In-flight messages will be delivered before shutdown
    """

    # Maximum reconnection attempts (None = infinite, int = limit)
    MAX_RECONNECT_ATTEMPTS = None

    def __init__(self, max_reconnect_attempts: int | None = None) -> None:
        """Initialize NATS service.

        Args:
            max_reconnect_attempts: Maximum reconnection attempts (None = infinite)
        """
        settings = get_settings()
        super().__init__(
            nats_url=settings.nats_url,
            nats_client_id=settings.nats_client_id,
            service_name="catalog",
            max_reconnect_attempts=max_reconnect_attempts or self.MAX_RECONNECT_ATTEMPTS,
        )


# Legacy singleton (deprecated - use NatsServiceManager instead)
# Import get_nats_service from manager.py for new code
from catalog_service.nats.manager import get_nats_service, close_nats_service  # noqa: E402,F401

__all__ = ["NatsService", "get_nats_service", "close_nats_service"]
