"""NATS client with connection management and JetStream."""

import asyncio
import logging
from typing import Callable

import nats
from nats.js import JetStreamContext
from nats.aio.client import Client as NatsClient

from catalog_service.config import get_settings

logger = logging.getLogger(__name__)


class NatsService:
    """NATS service with JetStream for Catalog Service.

    Connection behavior:
    - Automatic reconnection with exponential backoff
    - Infinite retries by default (max_reconnect_attempts=-1)
    - Reconnect delay: 2 seconds between attempts
    - Connection name: Uses CATALOG_NATS_CLIENT_ID for identification

    graceful shutdown:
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
        self._nc: NatsClient | None = None
        self._js: JetStreamContext | None = None
        self._settings = get_settings()
        self._max_reconnect_attempts = max_reconnect_attempts or self.MAX_RECONNECT_ATTEMPTS
        self._connect_attempt = 0

    async def connect(self) -> None:
        """Connect to NATS with automatic reconnection.

        Reconnection behavior:
        - If max_reconnect_attempts is None: infinite retries (resilient mode)
        - If max_reconnect_attempts is set: limited retries with failure on exhaustion
        - Reconnect delay: 2 seconds between attempts
        """
        max_attempts = -1 if self._max_reconnect_attempts is None else self._max_reconnect_attempts

        self._nc = await nats.connect(
            servers=[self._settings.nats_url],
            reconnect_time_wait=2,
            max_reconnect_attempts=max_attempts,
            error_cb=self._error_callback,
            disconnected_cb=self._disconnected_callback,
            reconnected_cb=self._reconnected_callback,
            name=self._settings.get_nats_client_id(),
        )
        self._js = self._nc.jetstream()
        self._connect_attempt = 0  # Reset on successful connection
        logger.info(f"Connected to NATS at {self._settings.nats_url}")

    async def close(self) -> None:
        """Close NATS connection."""
        if self._nc:
            await self._nc.drain()
            await self._nc.close()
            logger.info("NATS connection closed")

    @property
    def jetstream(self) -> JetStreamContext:
        """Get JetStream context."""
        if not self._js:
            raise RuntimeError("NATS not connected")
        return self._js

    @property
    def is_connected(self) -> bool:
        """Check if connected to NATS."""
        return self._nc is not None and self._nc.is_connected

    async def _error_callback(self, e: Exception) -> None:
        """Handle NATS errors."""
        self._connect_attempt += 1
        logger.error(f"NATS error (attempt {self._connect_attempt}): {e}")

        # Check if we've exceeded max reconnect attempts
        if (self._max_reconnect_attempts is not None and
            self._connect_attempt > self._max_reconnect_attempts):
            logger.critical(
                f"NATS connection failed after {self._connect_attempt} attempts. "
                "Shutting down service."
            )
            # Force close to prevent infinite reconnection attempts
            if self._nc:
                try:
                    await self._nc.close()
                except Exception:
                    pass
            raise RuntimeError(f"NATS connection failed after {self._connect_attempt} attempts") from e

    async def _disconnected_callback(self) -> None:
        """Handle NATS disconnection."""
        logger.warning(f"NATS disconnected (reconnect attempt {self._connect_attempt + 1})")

    async def _reconnected_callback(self) -> None:
        """Handle NATS reconnection."""
        logger.info("NATS reconnected")


# Legacy singleton (deprecated - use NatsServiceManager instead)
# Import get_nats_service from manager.py for new code
from catalog_service.nats.manager import get_nats_service, close_nats_service  # noqa: E402,F401

__all__ = ["NatsService", "get_nats_service", "close_nats_service"]
