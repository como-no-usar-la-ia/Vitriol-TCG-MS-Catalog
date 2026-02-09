"""Game adapters for catalog normalization and resolution."""

from catalog_service.adapters.base import GameAdapter
from catalog_service.adapters.lairen import LairenAdapter, get_lairen_adapter
from catalog_service.adapters.scryfall import ScryfallAdapter, ScryfallClient

__all__ = [
    "GameAdapter",
    "ScryfallAdapter",
    "ScryfallClient",
    "LairenAdapter",
    "get_lairen_adapter"
]
