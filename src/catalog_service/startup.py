"""Reintentos con backoff para dependencias externas al arranque.

postgres y NATS pueden tardar más que el proceso al levantar en compose;
morir sin reintento convierte una demora de segundos en un crashloop.
"""

import asyncio
from collections.abc import Awaitable, Callable
from typing import TypeVar

from mtcg_common.logging import get_logger

logger = get_logger(__name__)

STARTUP_RETRY_ATTEMPTS = 6
STARTUP_RETRY_BASE_DELAY_SECONDS = 2.0
STARTUP_RETRY_MAX_DELAY_SECONDS = 30.0

T = TypeVar("T")


async def retry_with_backoff(
    operation_name: str,
    operation: Callable[[], Awaitable[T]],
    *,
    attempts: int = STARTUP_RETRY_ATTEMPTS,
    base_delay: float = STARTUP_RETRY_BASE_DELAY_SECONDS,
    max_delay: float = STARTUP_RETRY_MAX_DELAY_SECONDS,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> T:
    """Ejecuta operation reintentando con backoff exponencial acotado.

    Levanta la última excepción si se agotan los attempts.
    """
    for intento in range(1, attempts + 1):
        try:
            return await operation()
        except Exception as exc:
            if intento == attempts:
                logger.error(
                    "Startup operation failed after all attempts",
                    operation=operation_name,
                    attempts=attempts,
                    error=str(exc),
                )
                raise
            delay = min(base_delay * (2 ** (intento - 1)), max_delay)
            logger.warning(
                "Startup operation failed, retrying",
                operation=operation_name,
                attempt=intento,
                next_attempt_in_seconds=delay,
                error=str(exc),
            )
            await sleep(delay)
    raise AssertionError("unreachable")
