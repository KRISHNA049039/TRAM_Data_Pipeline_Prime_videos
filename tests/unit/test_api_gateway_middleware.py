"""Unit tests for the API Gateway observability middleware."""

from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.responses import JSONResponse

from api_gateway.middleware import ObservabilityMiddleware


@pytest.fixture
def mock_logger():
    """Create a mock structlog logger."""
    return MagicMock()


@pytest.fixture
def mock_metrics():
    """Create a mock CloudWatchMetrics instance."""
    return MagicMock()


@pytest.fixture
def test_app(mock_logger, mock_metrics):
    """Create a minimal FastAPI app with the observability middleware."""
    app = FastAPI()

    @app.get("/ok")
    async def ok_endpoint():
        return {"status": "ok"}

    @app.get("/error")
    async def error_endpoint():
        return JSONResponse(status_code=500, content={"detail": "boom"})

    @app.get("/not-found")
    async def not_found_endpoint():
        return JSONResponse(status_code=404, content={"detail": "missing"})

    app.add_middleware(
        ObservabilityMiddleware,
        logger=mock_logger,
        metrics=mock_metrics,
    )
    return app


@pytest.fixture
def client(test_app):
    return TestClient(test_app)


class TestObservabilityMiddleware:
    """Tests for ObservabilityMiddleware."""

    def test_emits_request_count_metric(self, client, mock_metrics):
        """Emits RequestCount metric for each request."""
        client.get("/ok")
        calls = [c for c in mock_metrics.emit.call_args_list if c[0][0] == "RequestCount"]
        assert len(calls) == 1
        assert calls[0][0][1] == 1.0

    def test_emits_request_latency_metric(self, client, mock_metrics):
        """Emits RequestLatency metric for each request."""
        client.get("/ok")
        calls = [c for c in mock_metrics.emit.call_args_list if c[0][0] == "RequestLatency"]
        assert len(calls) == 1
        assert calls[0][0][1] >= 0  # duration_ms >= 0

    def test_emits_error_count_for_4xx(self, client, mock_metrics):
        """Emits ErrorCount metric for 4xx responses."""
        client.get("/not-found")
        calls = [c for c in mock_metrics.emit.call_args_list if c[0][0] == "ErrorCount"]
        assert len(calls) == 1

    def test_emits_error_count_for_5xx(self, client, mock_metrics):
        """Emits ErrorCount metric for 5xx responses."""
        client.get("/error")
        calls = [c for c in mock_metrics.emit.call_args_list if c[0][0] == "ErrorCount"]
        assert len(calls) == 1

    def test_no_error_count_for_2xx(self, client, mock_metrics):
        """Does not emit ErrorCount metric for 2xx responses."""
        client.get("/ok")
        calls = [c for c in mock_metrics.emit.call_args_list if c[0][0] == "ErrorCount"]
        assert len(calls) == 0

    def test_logs_request_with_required_fields(self, client, mock_logger):
        """Logs each request with method, path, status_code, duration_ms."""
        client.get("/ok")
        mock_logger.info.assert_called()
        call_kwargs = mock_logger.info.call_args
        # The first positional arg is the event name
        assert call_kwargs[0][0] == "request_completed"
        kw = call_kwargs[1]
        assert kw["method"] == "GET"
        assert kw["path"] == "/ok"
        assert kw["status_code"] == 200
        assert "duration_ms" in kw
        assert "request_id" in kw

    def test_endpoint_dimension_in_metrics(self, client, mock_metrics):
        """Metrics include Endpoint dimension matching the request path."""
        client.get("/ok")
        latency_call = [
            c for c in mock_metrics.emit.call_args_list if c[0][0] == "RequestLatency"
        ][0]
        dims = latency_call[1]["dimensions"]
        assert dims["Endpoint"] == "/ok"
