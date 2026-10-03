"""Tests del helper de reintento para dependencias externas al arranque."""

import pytest

from catalog_service.startup import retry_with_backoff


async def _record_sleep(delays: list[float]):
    async def fake_sleep(seconds: float) -> None:
        delays.append(seconds)

    return fake_sleep


async def test_retry_reintenta_con_backoff_exponencial_hasta_exito():
    delays: list[float] = []
    intentos = 0

    async def operacion_inestable() -> str:
        nonlocal intentos
        intentos += 1
        if intentos < 3:
            raise ConnectionError("todavia no esta lista")
        return "ok"

    resultado = await retry_with_backoff(
        "conexion de prueba",
        operacion_inestable,
        attempts=5,
        base_delay=2.0,
        max_delay=30.0,
        sleep=await _record_sleep(delays),
    )

    assert resultado == "ok"
    assert intentos == 3
    # Backoff exponencial: 2s, 4s
    assert delays == [2.0, 4.0]


async def test_retry_agota_intentos_y_propaga_ultimo_error():
    delays: list[float] = []
    intentos = 0

    async def operacion_rota() -> None:
        nonlocal intentos
        intentos += 1
        raise ConnectionError(f"intento {intentos} fallo")

    with pytest.raises(ConnectionError, match="intento 4 fallo"):
        await retry_with_backoff(
            "conexion de prueba",
            operacion_rota,
            attempts=4,
            base_delay=1.0,
            max_delay=8.0,
            sleep=await _record_sleep(delays),
        )

    assert intentos == 4
    # Delays acotados por max_delay: 1, 2, 4
    assert delays == [1.0, 2.0, 4.0]


async def test_retry_no_reintenta_cuando_la_primera_llamada_exitosa():
    delays: list[float] = []
    intentos = 0

    async def operacion_sana() -> int:
        nonlocal intentos
        intentos += 1
        return 42

    resultado = await retry_with_backoff(
        "conexion de prueba",
        operacion_sana,
        attempts=6,
        base_delay=2.0,
        max_delay=30.0,
        sleep=await _record_sleep(delays),
    )

    assert resultado == 42
    assert intentos == 1
    assert delays == []
