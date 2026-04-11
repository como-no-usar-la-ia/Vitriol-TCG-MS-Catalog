"""Tests for HTTP API routes."""

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession

from catalog_service.api.dependencies import RequestContext
from catalog_service.api.routes import router
from catalog_service.db.models import CatalogItem, Game


# Create a test app instance separate from main app
def create_test_app() -> FastAPI:
    """Create a fresh FastAPI app for testing."""
    test_app = FastAPI()
    test_app.include_router(router)
    return test_app


@pytest.fixture
def sample_headers(sample_tenant_id: uuid.UUID) -> dict:
    """Sample headers with tenant ID."""
    return {
        "X-Tenant-ID": str(sample_tenant_id),
        "X-Correlation-ID": "test-correlation-123",
    }


@pytest.fixture
def mock_db_session() -> MagicMock:
    """Create mock database session."""
    session = MagicMock(spec=AsyncSession)
    session.execute = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    return session


@pytest.fixture
def mock_request_context(sample_tenant_id: uuid.UUID) -> RequestContext:
    """Create mock request context."""
    return RequestContext(
        tenant_id=sample_tenant_id,
        correlation_id="test-correlation-123",
    )


class TestHealthEndpoints:
    """Tests for health check endpoints."""

    def test_catalog_health_check(self):
        """Test catalog health endpoint."""
        app = create_test_app()
        client = TestClient(app)

        response = client.get("/catalog/health")

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert data["service"] == "catalog-service"


class TestImportEndpoint:
    """Tests for POST /catalog/import endpoint."""

    def test_import_requires_tenant_id(self, mock_db_session: MagicMock):
        """Test that import requires X-Tenant-ID header."""
        app = create_test_app()

        # Must provide get_db override
        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app, raise_server_exceptions=False)

        response = client.post(
            "/catalog/import",
            json={"game_code": "mtg"},
        )

        # Missing required header should return 422
        assert response.status_code == 422

    def test_import_invalid_game_code(
        self,
        sample_headers: dict,
        mock_db_session: MagicMock,
    ):
        """Test that import rejects unsupported game codes."""
        app = create_test_app()

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app)

        response = client.post(
            "/catalog/import",
            json={"game_code": "pokemon"},
            headers=sample_headers,
        )

        assert response.status_code == 400
        assert "Unsupported game code 'pokemon'" in response.json()["detail"]

    def test_import_game_not_found(
        self,
        sample_headers: dict,
        mock_db_session: MagicMock,
    ):
        """Test import when game record not in database."""
        app = create_test_app()

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app, raise_server_exceptions=False)

        response = client.post(
            "/catalog/import",
            json={"game_code": "mtg"},
            headers=sample_headers,
        )

        assert response.status_code == 404
        assert "mtg" in response.json()["detail"]


class TestSearchEndpoint:
    """Tests for GET /catalog/items endpoint."""

    def test_search_requires_tenant_id(self, mock_db_session: MagicMock):
        """Test that search requires X-Tenant-ID header."""
        app = create_test_app()

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app, raise_server_exceptions=False)

        response = client.get("/catalog/items?game_code=mtg")

        assert response.status_code == 422

    def test_search_requires_game_code(
        self,
        sample_headers: dict,
        mock_db_session: MagicMock,
    ):
        """Test that search requires game_code parameter."""
        app = create_test_app()

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app, raise_server_exceptions=False)

        response = client.get("/catalog/items", headers=sample_headers)

        assert response.status_code == 422

    def test_search_game_not_found(
        self,
        sample_headers: dict,
        mock_db_session: MagicMock,
    ):
        """Test search when game record not in database."""
        app = create_test_app()

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app)

        response = client.get(
            "/catalog/items?game_code=unknown",
            headers=sample_headers,
        )

        assert response.status_code == 404

    def test_search_by_name(
        self,
        sample_headers: dict,
        mock_db_session: MagicMock,
    ):
        """Test searching by name returns results."""
        app = create_test_app()

        # Mock game lookup
        mock_game = MagicMock(spec=Game)
        mock_game.id = uuid.uuid4()
        mock_game.code = "mtg"

        # Mock search results
        mock_item = MagicMock(spec=CatalogItem)
        mock_item.id = uuid.uuid4()
        mock_item.canonical_name = "Lightning Bolt"
        mock_item.set_code = "m10"
        mock_item.collector_number = "146"
        mock_item.rarity = "common"
        mock_item.type_line = "Instant"
        mock_item.image_uri = "https://example.com/image.jpg"

        # Setup mock returns
        game_result = MagicMock()
        game_result.scalar_one_or_none.return_value = mock_game

        search_result = MagicMock()
        search_scalars = MagicMock()
        search_scalars.all.return_value = [mock_item]
        search_result.scalars.return_value = search_scalars

        mock_db_session.execute = AsyncMock(side_effect=[game_result, search_result])

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app)

        response = client.get(
            "/catalog/items?game_code=mtg&name=Lightning",
            headers=sample_headers,
        )

        assert response.status_code == 200
        data = response.json()
        assert len(data) == 1
        assert data[0]["canonical_name"] == "Lightning Bolt"
        assert data[0]["set_code"] == "m10"
        assert data[0]["collector_number"] == "146"
        assert data[0]["rarity"] == "common"
        assert data[0]["type_line"] == "Instant"
        assert data[0]["image_uri"] == "https://example.com/image.jpg"

    def test_search_limit_validation(
        self,
        sample_headers: dict,
        mock_db_session: MagicMock,
    ):
        """Test that limit parameter is validated."""
        app = create_test_app()

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app, raise_server_exceptions=False)

        # Limit too high
        response = client.get(
            "/catalog/items?game_code=mtg&limit=200",
            headers=sample_headers,
        )
        assert response.status_code == 422

        # Limit too low
        response = client.get(
            "/catalog/items?game_code=mtg&limit=0",
            headers=sample_headers,
        )
        assert response.status_code == 422


class TestResolveEndpoint:
    """Tests for POST /catalog/resolve endpoint."""

    def test_resolve_requires_tenant_id(self, mock_db_session: MagicMock):
        """Test that resolve requires X-Tenant-ID header."""
        app = create_test_app()

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app, raise_server_exceptions=False)

        response = client.post(
            "/catalog/resolve",
            json={"raw_text": "Lightning Bolt"},
        )

        assert response.status_code == 422

    def test_resolve_requires_raw_text(
        self,
        sample_headers: dict,
        mock_db_session: MagicMock,
    ):
        """Test that resolve requires raw_text in body."""
        app = create_test_app()

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app, raise_server_exceptions=False)

        response = client.post(
            "/catalog/resolve",
            json={},
            headers=sample_headers,
        )

        assert response.status_code == 422

    def test_resolve_game_not_found(
        self,
        sample_headers: dict,
        mock_db_session: MagicMock,
    ):
        """Test resolve when game record not in database."""
        app = create_test_app()

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app)

        response = client.post(
            "/catalog/resolve",
            json={"raw_text": "Lightning Bolt"},
            headers=sample_headers,
        )

        assert response.status_code == 404


class TestRequestContext:
    """Tests for request context extraction."""

    def test_invalid_tenant_id_format(self, mock_db_session: MagicMock):
        """Test that invalid tenant ID format is rejected."""
        app = create_test_app()

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app, raise_server_exceptions=False)

        response = client.get(
            "/catalog/items?game_code=mtg",
            headers={"X-Tenant-ID": "not-a-uuid"},
        )

        assert response.status_code == 400
        assert "Invalid X-Tenant-ID" in response.json()["detail"]

    def test_correlation_id_is_optional(
        self,
        sample_tenant_id: uuid.UUID,
        mock_db_session: MagicMock,
    ):
        """Test that correlation ID is optional."""
        app = create_test_app()

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_db_session.execute = AsyncMock(return_value=mock_result)

        from catalog_service.api.dependencies import get_db_session
        app.dependency_overrides[get_db_session] = lambda: mock_db_session

        client = TestClient(app)

        # Only provide tenant ID, not correlation ID
        response = client.get(
            "/catalog/items?game_code=mtg",
            headers={"X-Tenant-ID": str(sample_tenant_id)},
        )

        # Should get 404 because game not found, but not 422 for missing header
        assert response.status_code == 404
