# Multi-stage build for Catalog Service
FROM python:3.11-slim

WORKDIR /app

# Install runtime dependencies and build tools
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Copy shared packages source
COPY packages/mtcg-common/src/mtcg_common /app/mtcg_common/
COPY packages/events/src/mtcg_events /app/mtcg_events/
COPY packages/mtcg-nats-common/src/mtcg_nats_common /app/mtcg_nats_common/

# Copy service source
COPY microservices/catalog/src/catalog_service /app/catalog_service/

# Copy pyproject.toml for dependencies
COPY microservices/catalog/pyproject.toml /tmp/pyproject.toml

# Install external dependencies only
RUN pip install --no-cache-dir fastapi uvicorn sqlalchemy asyncpg pgvector nats-py httpx pydantic pydantic-settings python-dotenv click prometheus-client structlog

# Set PYTHONPATH
ENV PYTHONPATH=/app

# Create non-root user
RUN useradd -m -u 1000 catalog && \
    chown -R catalog:catalog /app

USER catalog

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8001/health')"

# Default command
CMD ["python", "-m", "catalog_service.main", "serve"]
