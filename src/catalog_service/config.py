"""Configuration for Catalog Service."""

from functools import lru_cache
from typing import Literal

from mtcg_common.config import BaseServiceSettings
from pydantic import Field
from pydantic_settings import SettingsConfigDict


class Settings(BaseServiceSettings):
    """Catalog Service settings.

    Extends BaseServiceSettings with Catalog-specific configuration.
    All fields read from CATALOG_* env vars automatically via env_prefix.
    """

    model_config = SettingsConfigDict(
        env_prefix="CATALOG_",
        env_file=".env",
        extra="ignore",
    )

    # Scryfall API
    scryfall_base_url: str = Field(
        default="https://api.scryfall.com",
        description="Scryfall API base URL",
    )

    # HTTP API
    api_port: int = Field(
        default=8001,
        description="Catalog service API port",
    )

    # Import settings
    import_batch_size: int = Field(
        default=1000,
        description="Batch size for catalog import",
    )
    import_request_timeout_ms: int = Field(
        default=30000,
        description="Request timeout for Scryfall API (ms)",
    )

    # Scryfall Client settings
    scryfall_request_delay_ms: int = Field(
        default=75,
        description="Delay between Scryfall API requests (ms, recommended: 50-75)",
    )
    scryfall_user_agent: str = Field(
        default="MTCG-CatalogService/0.1.0",
        description="User-Agent header for Scryfall API requests",
    )
    scryfall_bulk_data_type: str = Field(
        default="default_cards",
        description="Scryfall bulk data type to import (default_cards, unique_artwork, etc.)",
    )

    # Card Resolution settings
    resolution_confidence_threshold: float = Field(
        default=0.9,
        description="Confidence threshold for automatic card resolution (0.0-1.0)",
    )
    resolution_default_game_code: str = Field(
        default="mtg",
        description="Default game code for card resolution",
    )
    resolution_search_limit: int = Field(
        default=10,
        description="Maximum catalog items to search during resolution",
    )
    resolution_max_candidates: int = Field(
        default=5,
        description="Maximum candidate cards to return for ambiguous matches",
    )
    resolution_max_fallback_candidates: int = Field(
        default=5,
        description="Maximum candidates when falling back to Scryfall",
    )

    # NATS JetStream Settings
    nats_max_deliver: int = Field(
        default=10,
        description="Maximum delivery attempts before sending to DLQ",
    )
    nats_backoff_period: float = Field(
        default=1.0,
        description="Backoff period between redelivery attempts (seconds)",
    )
    nats_ack_wait_seconds: int = Field(
        default=30,
        description="NATS ack wait timeout (seconds)",
    )

    # Outbox Relay
    outbox_relay_interval_seconds: float = Field(
        default=5.0,
        description="Outbox relay poll interval (seconds)",
    )
    outbox_relay_batch_size: int = Field(
        default=50,
        description="Outbox relay batch size",
    )
    outbox_relay_max_retries: int = Field(
        default=3,
        description="Outbox relay max retries per event",
    )
    outbox_max_retry_count: int = Field(
        default=5,
        description="Maximum retry count before marking as poison",
    )

    # Consumer
    consumer_fetch_size: int = Field(
        default=10,
        description="Number of messages to fetch per batch",
    )
    consumer_timeout_ms: int = Field(
        default=5000,
        description="Consumer fetch timeout (milliseconds)",
    )

    # DLQ Consumer
    dlq_consumer_fetch_size: int = Field(
        default=10,
        description="DLQ consumer fetch batch size",
    )
    dlq_ack_wait_seconds: int = Field(
        default=30,
        description="DLQ consumer ack wait timeout (seconds)",
    )
    dlq_monitor_interval_seconds: float = Field(
        default=60.0,
        description="DLQ monitor interval (seconds)",
    )
    dlq_poison_message_limit: int = Field(
        default=100,
        description="Maximum poison messages before alerting",
    )

    # Logging format
    log_format: Literal["json", "text"] = Field(
        default="json",
        description="Log format (json or text)",
    )

    # Multi-tenancy
    default_tenant_id: str = Field(
        default="default",
        description="Default tenant ID for MVP",
    )

    # API limits
    api_max_page_size: int = Field(
        default=100,
        description="Maximum page size for API responses",
    )

    # Observability - lee de ENVIRONMENT (sin prefijo, compartido entre servicios)
    environment: str = Field(
        default="development",
        alias="ENVIRONMENT",
        description="Environment (development, staging, production)",
    )

    # CLI Search
    search_limit: int = Field(
        default=10,
        description="Default limit for search commands (CLI)",
    )

    def get_nats_client_id(self) -> str:
        """Get NATS client ID, generating if not set."""
        return super().get_nats_client_id(service_name="catalog")


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()
