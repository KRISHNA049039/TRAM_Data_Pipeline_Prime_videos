"""Unit tests for the Processing Service router."""

import pytest
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch
from fastapi.testclient import TestClient

from processing_service.app import create_app
from processing_service.router import configure_router


@pytest.fixture
def mock_session():
    """Create a mock SQLAlchemy session."""
    session = MagicMock()
    session.execute.return_value = None
    session.commit.return_value = None
    session.rollback.return_value = None
    session.merge.return_value = None
    return session


@pytest.fixture
def mock_session_factory(mock_session):
    """Create a session factory that returns the mock session."""
    return MagicMock(return_value=mock_session)


@pytest.fixture
def client(mock_session_factory):
    """Create a test client with a configured router."""
    configure_router(mock_session_factory, publisher=None)
    app = create_app(session_factory=mock_session_factory)
    return TestClient(app)


def _make_event(contract_id="C-001", action="camVerify", ts="2024-01-01T10:00:00"):
    return {
        "contract_id": contract_id,
        "timestamp": ts,
        "username": "user1",
        "contract_action": action,
        "geo": "US",
    }


def _make_licence(contract_id="C-001", revision=1):
    return {"contract_id": contract_id, "contract_revision": revision}


class TestHealthEndpoint:
    """Tests for GET /health."""

    def test_health_degraded_without_publisher(self, client, mock_session):
        """Health returns 503 when publisher is not configured (degraded)."""
        response = client.get("/health")
        # Without publisher, kafka dependency is "not configured" → degraded
        assert response.status_code == 503
        body = response.json()["detail"]
        assert body["service"] == "processing_service"
        assert body["dependencies"]["database"] == "ok"
        assert body["dependencies"]["kafka"] == "not configured"

    def test_health_degraded_when_db_unreachable(self, client, mock_session):
        """Health returns 503 when database fails."""
        mock_session.execute.side_effect = ConnectionError("connection refused")
        response = client.get("/health")
        assert response.status_code == 503


class TestProcessEndpoint:
    """Tests for POST /process."""

    def test_process_empty_batch(self, client):
        """Process returns zero counts for empty input."""
        response = client.post("/process", json={"events": [], "licences": []})
        assert response.status_code == 200
        body = response.json()
        assert body["valid_contracts"] == 0
        assert body["excluded_contracts"] == 0
        assert body["summaries_written"] == 0
        assert body["summaries_published"] == 0
        assert "request_id" in body

    def test_process_valid_events(self, client):
        """Process validates, joins, and writes valid events."""
        events = [
            _make_event("C-001", "camVerify", "2024-01-01T10:00:00"),
            _make_event("C-001", "camApprove", "2024-01-01T11:00:00"),
        ]
        licences = [_make_licence("C-001", 5)]

        response = client.post(
            "/process", json={"events": events, "licences": licences}
        )
        assert response.status_code == 200
        body = response.json()
        assert body["valid_contracts"] == 1
        assert body["excluded_contracts"] == 0
        assert body["summaries_written"] == 1
        assert body["summaries_published"] == 0  # no publisher configured

    def test_process_excludes_invalid_temporal_order(self, client):
        """Process excludes contracts with invalid temporal ordering."""
        events = [
            _make_event("C-002", "camVerify", "2024-01-01T12:00:00"),
            _make_event("C-002", "camApprove", "2024-01-01T10:00:00"),  # before camVerify
        ]

        response = client.post(
            "/process", json={"events": events, "licences": []}
        )
        assert response.status_code == 200
        body = response.json()
        assert body["valid_contracts"] == 0
        assert body["excluded_contracts"] == 1
        assert body["summaries_written"] == 0

    def test_process_generates_unique_request_ids(self, client):
        """Each process call generates a unique request_id."""
        payload = {"events": [], "licences": []}
        r1 = client.post("/process", json=payload).json()
        r2 = client.post("/process", json=payload).json()
        assert r1["request_id"] != r2["request_id"]

    def test_process_returns_422_for_invalid_body(self, client):
        """Process returns 422 when request body is invalid."""
        response = client.post("/process", json={"events": "bad"})
        assert response.status_code == 422

    def test_process_with_no_licence_match(self, client):
        """Process handles events with no matching licence (null licence fields)."""
        events = [_make_event("C-003", "camVerify", "2024-01-01T10:00:00")]

        response = client.post(
            "/process", json={"events": events, "licences": []}
        )
        assert response.status_code == 200
        body = response.json()
        assert body["valid_contracts"] == 1
        assert body["summaries_written"] == 1
