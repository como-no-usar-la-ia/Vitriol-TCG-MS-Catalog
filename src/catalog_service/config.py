"""Configuration for Catalog Service."""

import os
from functools import lru_cache
from typing import Literal

from pydantic import Field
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

    # Scryfall API - reads from CATALOG_SCRYFALL_BASE_URL env var
    scryfall_base_url: str = Field(
        default_factory=lambda: os.environ.get("CATALOG_SCRYFALL_BASE_URL", "https://api.scryfall.com"),
        description="Scryfall API base URL",
    )

    # HTTP API override - reads from CATALOG_API_PORT env var
    api_port: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_API_PORT", "8001")),
        description="Catalog service API port",
    )

    # Import settings - reads from CATALOG_IMPORT_* env vars
    import_batch_size: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_IMPORT_BATCH_SIZE", "1000")),
        description="Batch size for catalog import",
    )
    import_request_timeout_ms: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_IMPORT_REQUEST_TIMEOUT_MS", "30000")),
        description="Request timeout for Scryfall API (ms)",
    )

    # Scryfall Client settings - reads from CATALOG_SCRYFALL_* env vars
    scryfall_request_delay_ms: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_SCRYFALL_REQUEST_DELAY_MS", "75")),
        description="Delay between Scryfall API requests (ms, recommended: 50-75)",
    )
    scryfall_user_agent: str = Field(
        default_factory=lambda: os.environ.get(
            "CATALOG_SCRYFALL_USER_AGENT",
            "MTCG-CatalogService/0.1.0"
        ),
        description="User-Agent header for Scryfall API requests",
    )
    scryfall_bulk_data_type: str = Field(
        default_factory=lambda: os.environ.get("CATALOG_SCRYFALL_BULK_DATA_TYPE", "default_cards"),
        description="Scryfall bulk data type to import (default_cards, unique_artwork, etc.)",
    )

    # Card Resolution settings - reads from CATALOG_RESOLUTION_* env vars
    resolution_confidence_threshold: float = Field(
        default_factory=lambda: float(os.environ.get("CATALOG_RESOLUTION_CONFIDENCE_THRESHOLD", "0.9")),
        description="Confidence threshold for automatic card resolution (0.0-1.0)",
    )
    resolution_default_game_code: str = Field(
        default_factory=lambda: os.environ.get("CATALOG_RESOLUTION_DEFAULT_GAME_CODE", "mtg"),
        description="Default game code for card resolution",
    )
    resolution_search_limit: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_RESOLUTION_SEARCH_LIMIT", "10")),
        description="Maximum catalog items to search during resolution",
    )
    resolution_max_candidates: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_RESOLUTION_MAX_CANDIDATES", "5")),
        description="Maximum candidate cards to return for ambiguous matches",
    )
    resolution_max_fallback_candidates: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_RESOLUTION_MAX_FALLBACK_CANDIDATES", "5")),
        description="Maximum candidates when falling back to Scryfall",
    )

    # NATS JetStream Settings
    nats_max_deliver: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_NATS_MAX_DELIVER", "10")),
        description="Maximum delivery attempts before sending to DLQ",
    )
    nats_backoff_period: float = Field(
        default_factory=lambda: float(os.environ.get("CATALOG_NATS_BACKOFF_PERIOD", "1.0")),
        description="Backoff period between redelivery attempts (seconds)",
    )
    nats_ack_wait_seconds: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_NATS_ACK_WAIT_SECONDS", "30")),
        description="NATS ack wait timeout (seconds)",
    )

    # Outbox Relay
    outbox_relay_interval_seconds: float = Field(
        default_factory=lambda: float(os.environ.get("CATALOG_OUTBOX_RELAY_INTERVAL_SECONDS", "5.0")),
        description="Outbox relay poll interval (seconds)",
    )
    outbox_relay_batch_size: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_OUTBOX_RELAY_BATCH_SIZE", "50")),
        description="Outbox relay batch size",
    )
    outbox_relay_max_retries: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_OUTBOX_RELAY_MAX_RETRIES", "3")),
        description="Outbox relay max retries per event",
    )
    outbox_max_retry_count: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_OUTBOX_MAX_RETRY_COUNT", "5")),
        description="Maximum retry count before marking as poison",
    )

    # Consumer
    consumer_fetch_size: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_CONSUMER_FETCH_SIZE", "10")),
        description="Number of messages to fetch per batch",
    )
    consumer_timeout_ms: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_CONSUMER_TIMEOUT_MS", "5000")),
        description="Consumer fetch timeout (milliseconds)",
    )

    # DLQ Consumer
    dlq_consumer_fetch_size: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_DLQ_CONSUMER_FETCH_SIZE", "10")),
        description="DLQ consumer fetch batch size",
    )
    dlq_ack_wait_seconds: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_DLQ_ACK_WAIT_SECONDS", "30")),
        description="DLQ consumer ack wait timeout (seconds)",
    )
    dlq_monitor_interval_seconds: float = Field(
        default_factory=lambda: float(os.environ.get("CATALOG_DLQ_MONITOR_INTERVAL_SECONDS", "60.0")),
        description="DLQ monitor interval (seconds)",
    )
    dlq_poison_message_limit: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_DLQ_POISON_MESSAGE_LIMIT", "100")),
        description="Maximum poison messages before alerting",
    )

    # Logging format
    log_format: Literal["json", "text"] = Field(
        default_factory=lambda: os.environ.get("CATALOG_LOG_FORMAT", "json"),
        description="Log format (json or text)",
    )

    # Multi-tenancy
    default_tenant_id: str = Field(
        default_factory=lambda: os.environ.get("CATALOG_DEFAULT_TENANT_ID", "default"),
        description="Default tenant ID for MVP",
    )

    # API limits
    api_max_page_size: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_API_MAX_PAGE_SIZE", "100")),
        description="Maximum page size for API responses",
    )

    # Observability - reads from ENVIRONMENT env var
    environment: str = Field(
        default_factory=lambda: os.environ.get("ENVIRONMENT", "development"),
        description="Environment (development, staging, production)",
    )

    # CLI Search - reads from CATALOG_SEARCH_LIMIT env var
    search_limit: int = Field(
        default_factory=lambda: int(os.environ.get("CATALOG_SEARCH_LIMIT", "10")),
        description="Default limit for search commands (CLI)",
    )

    def get_nats_client_id(self) -> str:
        """Get NATS client ID, generating if not set."""
        return super().get_nats_client_id(service_name="catalog")


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()
