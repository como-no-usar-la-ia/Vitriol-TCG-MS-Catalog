"""Configuration for Catalog Service."""

from functools import lru_cache

from pydantic_settings import SettingsConfigDict

from mtcg_common.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    """Catalog Service settings.

    Extends BaseServiceSettings with Catalog-specific configuration.
    """

    model_config = SettingsConfigDict(
        env_prefix="CATALOG_",
        env_file=".env",
        extra="ignore",
    )

    # Scryfall API
    scryfall_base_url: str = "https://api.scryfall.com"

    # HTTP API override
    api_port: int = 8001

    # Import settings
    import_batch_size: int = 1000
    import_request_timeout_ms: int = 30000  # Scryfall recommends 50-75ms delay

    # Observability
    environment: str = "development"

    def get_nats_client_id(self) -> str:
        """Get NATS client ID, generating if not set."""
        return super().get_nats_client_id(service_name="catalog")


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()
