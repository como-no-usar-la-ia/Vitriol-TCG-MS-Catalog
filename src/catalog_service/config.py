"""Configuration for Catalog Service."""

import socket
from functools import lru_cache
from uuid import uuid4

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings."""

    model_config = SettingsConfigDict(
        env_prefix="CATALOG_",
        env_file=".env",
        extra="ignore",
    )

    # Database
    database_url: str = "postgresql://__REDACTADO_URL_CON_CREDENCIAL_DE_MICROSERVICES_SEAR__@localhost:5432/mtcg"

    # NATS
    nats_url: str = "__REDACTADO_NATS_USER_PASS__//localhost:4222"
    nats_client_id: str | None = None  # Auto-generated if not set

    # Scryfall API
    scryfall_base_url: str = "https://api.scryfall.com"

    # HTTP API
    api_host: str = "0.0.0.0"
    api_port: int = 8001

    # Logging
    log_level: str = "INFO"

    # Import settings
    import_batch_size: int = 1000
    import_request_timeout_ms: int = 30000  # Scryfall recommends 50-75ms delay

    def get_nats_client_id(self) -> str:
        """Get NATS client ID, generating if not set."""
        if self.nats_client_id is None:
            hostname = socket.gethostname()
            return f"catalog-service-{hostname}-{uuid4().hex[:8]}"
        return self.nats_client_id


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()
