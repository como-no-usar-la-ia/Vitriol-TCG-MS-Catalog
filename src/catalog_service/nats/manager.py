"""NATS Service lifecycle manager."""

import asyncio
import logging
from typing import AsyncIterator

from catalog_service.nats.client import NatsService

logger = logging.getLogger(__name__)


class NatsServiceManager:
    """Manager for NATS service lifecycle.

    This replaces the singleton pattern with explicit lifecycle management.
    """

    def __init__(self, max_reconnect_attempts: int | None = None) -> None:
        self._service: NatsService | None = None
        self._max_reconnect_attempts = max_reconnect_attempts
        self._lock = asyncio.Lock()

    async def get_service(self) -> NatsService:
        """Get or create NATS service (thread-safe)."""
        async with self._lock:
            if self._service is None:
                self._service = NatsService(
                    max_reconnect_attempts=self._max_reconnect_attempts
                )
                await self._service.connect()
            return self._service

    async def close(self) -> None:
        """Close NATS service if open."""
        async with self._lock:
            if self._service is not None:
                await self._service.close()
                self._service = None

    async def __aenter__(self) -> NatsService:
        """Context manager entry."""
        return await self.get_service()

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit."""
        await self.close()


# Global instance for backward compatibility (deprecated)
_global_manager: NatsServiceManager | None = None


async def get_nats_service() -> NatsService:
    """Get NATS service from global manager (deprecated).

    Use NatsServiceManager explicitly in new code.
    """
    global _global_manager
    if _global_manager is None:
        _global_manager = NatsServiceManager()
    return await _global_manager.get_service()


async def close_nats_service() -> None:
    """Close global NATS service (deprecated)."""
    global _global_manager
    if _global_manager is not None:
        await _global_manager.close()
        _global_manager = None
