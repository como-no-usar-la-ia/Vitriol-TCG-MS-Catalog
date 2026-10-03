# Multi-stage build for Catalog Service
FROM python:3.11-slim

# Defaults: docker-compose (context: project root). CI: --build-arg SVC=. --build-arg PKGS=vendor
ARG SVC=microservices/catalog
ARG PKGS=packages

WORKDIR /app

# Build tools: gcc por si alguna dependencia resuelve a sdist sin wheel
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Paquetes compartidos: pyproject + README + src.
# Las deps (con sus extras, ej: sqlalchemy[asyncio]) se resuelven desde el
# pyproject de cada paquete, no de una lista manual.
COPY ${PKGS}/mtcg-common/pyproject.toml ${PKGS}/mtcg-common/README.md /deps/mtcg-common/
COPY ${PKGS}/mtcg-common/src/ /deps/mtcg-common/src/
COPY ${PKGS}/events/pyproject.toml ${PKGS}/events/README.md /deps/events/
COPY ${PKGS}/events/src/ /deps/events/src/
COPY ${PKGS}/mtcg-nats-common/pyproject.toml ${PKGS}/mtcg-nats-common/README.md /deps/mtcg-nats-common/
COPY ${PKGS}/mtcg-nats-common/src/ /deps/mtcg-nats-common/src/

# Servicio: instalación no-editable; las deps externas salen de SU pyproject
COPY ${SVC}/pyproject.toml ${SVC}/README.md /deps/catalog-service/
COPY ${SVC}/src/ /deps/catalog-service/src/

# Data estática (lairen_cards.json): el adapter la resuelve desde CWD=/app
COPY ${SVC}/data/ /app/data/

RUN pip install --no-cache-dir \
    /deps/mtcg-common \
    /deps/events \
    /deps/mtcg-nats-common \
    /deps/catalog-service

# Create non-root user
RUN useradd -m -u 1000 catalog && \
    chown -R catalog:catalog /app

USER catalog

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=90s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8001/health')"

# Default command
CMD ["python", "-m", "catalog_service.main", "serve"]
