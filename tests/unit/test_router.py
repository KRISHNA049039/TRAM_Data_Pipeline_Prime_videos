"""Unit tests for the Ingestion Service router."""

import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from fastapi.testclient import TestClient

from ingestion_service.app import create_app
from ingestion_service.router import configure_router


@pytest.fixture
def mock_session():
    """Create a mock SQLAlchemy session."""
    session = MagicMock()
    session.execute.return_value = None
    return session


@pytest.fixture
def mock_session_factory(mock_session):
    """Create a session factory that returns the mock session."""
    return MagicMock(return_value=mock_session)


@pytest.fixture
def client(mock_session_factory):
    """Create a test client with a configured router."""
    app = create_app(session_factory=mock_session_factory)
    return TestClient(app)


class TestHealthEndpoint:
    """Tests for GET /health."""

    def test_health_ok_when_db_reachable(self, client, mock_session):
        """Health returns 200 with status ok when database is reachable."""
        response = client.get("/health")
        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "ok"
        assert body["service"] == "ingestion_service"
        assert body["dependencies"]["database"] == "ok"

    def test_health_degraded_when_db_unreachable(self, client, mock_session):
        """Health returns 503 with status degraded when database fails."""
        mock_session.execute.side_effect = ConnectionError("connection refused")
        response = client.get("/health")
        assert response.status_code == 503


class TestExtractEndpoint:
    """Tests for POST /extract."""

    def test_extract_requires_geo_param(self, client):
        """Extract returns 422 when geo parameter is missing."""
        response = client.post("/extract")
        assert response.status_code == 422

    @patch("ingestion_service.router.ContractEventExtractor")
    def test_extract_returns_counts(self, mock_extractor_cls, client):
        """Extract returns request_id, geo, and extraction counts."""
        mock_instance = MagicMock()
        mock_instance.extract_contract_events = AsyncMock(return_value=[1, 2, 3])
        mock_instance.extract_licences = AsyncMock(return_value=[1, 2])
        mock_extractor_cls.return_value = mock_instance

        response = client.post("/extract?geo=US")
        assert response.status_code == 200
        body = response.json()
        assert body["geo"] == "US"
        assert body["contracts_extracted"] == 3
        assert body["licences_extracted"] == 2
        assert "request_id" in body

    @patch("ingestion_service.router.ContractEventExtractor")
    def test_extract_generates_unique_request_ids(self, mock_extractor_cls, client):
        """Each extraction call generates a unique request_id."""
        mock_instance = MagicMock()
        mock_instance.extract_contract_events = AsyncMock(return_value=[])
        mock_instance.extract_licences = AsyncMock(return_value=[])
        mock_extractor_cls.return_value = mock_instance

        r1 = client.post("/extract?geo=US").json()
        r2 = client.post("/extract?geo=US").json()
        assert r1["request_id"] != r2["request_id"]

    @patch("ingestion_service.router.ContractEventExtractor")
    def test_extract_returns_500_on_failure(self, mock_extractor_cls, client):
        """Extract returns 500 when extraction raises an exception."""
        mock_instance = MagicMock()
        mock_instance.extract_contract_events = AsyncMock(
            side_effect=RuntimeError("db down")
        )
        mock_extractor_cls.return_value = mock_instance

        response = client.post("/extract?geo=EU")
        assert response.status_code == 500
