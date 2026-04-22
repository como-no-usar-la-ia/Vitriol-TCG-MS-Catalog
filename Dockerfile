# Multi-stage build for Catalog Service
FROM python:3.11-slim

# Defaults: docker-compose (context: project root). CI: --build-arg SVC=. --build-arg PKGS=vendor
ARG SVC=microservices/catalog
ARG PKGS=packages

WORKDIR /app

# Install runtime dependencies and build tools
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Copy shared packages source
COPY ${PKGS}/mtcg-common/src/mtcg_common /app/mtcg_common/
COPY ${PKGS}/events/src/mtcg_events /app/mtcg_events/
COPY ${PKGS}/mtcg-nats-common/src/mtcg_nats_common /app/mtcg_nats_common/

# Copy service source
COPY ${SVC}/src/catalog_service /app/catalog_service/

# Copy static data (lairen_cards.json y otros)
COPY ${SVC}/data /app/data/

# Copy pyproject.toml for dependencies
COPY ${SVC}/pyproject.toml /tmp/pyproject.toml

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
