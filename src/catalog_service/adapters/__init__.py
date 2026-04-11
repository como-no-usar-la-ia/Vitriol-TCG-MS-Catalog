"""Game adapters for catalog normalization and resolution."""

from catalog_service.adapters.base import GameAdapter
from catalog_service.adapters.lairen import LairenAdapter, get_lairen_adapter
from catalog_service.adapters.scryfall import ScryfallAdapter, ScryfallClient

# Registry de adaptadores disponibles por game_code.
# Agregar un nuevo TCG = agregar una entrada aquí.
ADAPTER_REGISTRY: dict[str, object] = {
    "mtg": ScryfallAdapter,
    "lairen": get_lairen_adapter,
}


def get_adapter(game_code: str):
    """Obtener factory de adaptador para un game_code.

    Returns:
        Callable que crea una instancia del adaptador.

    Raises:
        ValueError: Si el game_code no está soportado.
    """
    factory = ADAPTER_REGISTRY.get(game_code)
    if not factory:
        supported = ", ".join(sorted(ADAPTER_REGISTRY.keys()))
        raise ValueError(
            f"Unsupported game code '{game_code}'. Supported: {supported}"
        )
    return factory


__all__ = [
    "GameAdapter",
    "ScryfallAdapter",
    "ScryfallClient",
    "LairenAdapter",
    "get_lairen_adapter",
    "ADAPTER_REGISTRY",
    "get_adapter",
]
