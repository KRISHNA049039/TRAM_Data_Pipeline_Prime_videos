"""Observability middleware for the API Gateway.

Binds a request_id to structlog context per request, emits
RequestLatency, RequestCount, and ErrorCount metrics via EMF,
and logs each request with method, path, status_code, and duration_ms.
"""

import time
import uuid

import structlog
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

from shared.logging import get_logger
from shared.metrics import CloudWatchMetrics


class ObservabilityMiddleware(BaseHTTPMiddleware):
    """FastAPI middleware for request observability.

    For each request:
    - Generates and binds a ``request_id`` to the structlog context
    - Measures request duration
    - Emits ``RequestLatency``, ``RequestCount``, and ``ErrorCount`` metrics
    - Logs method, path, status_code, and duration_ms
    """

    def __init__(self, app, logger=None, metrics=None):
        super().__init__(app)
        self.logger = logger or get_logger("api_gateway")
        self.metrics = metrics or CloudWatchMetrics(
            namespace="TRAMPipeline/APIGateway",
            service="api_gateway",
        )

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        request_id = str(uuid.uuid4())
        structlog.contextvars.bind_contextvars(request_id=request_id)

        start = time.monotonic()
        status_code = 500  # default in case of unhandled exception

        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        except Exception:
            status_code = 500
            raise
        finally:
            duration_ms = (time.monotonic() - start) * 1000
            endpoint = request.url.path

            # Emit metrics
            dims = {"Endpoint": endpoint}
            self.metrics.emit(
                "RequestLatency", duration_ms, unit="Milliseconds", dimensions=dims
            )
            self.metrics.emit(
                "RequestCount", 1.0, unit="Count", dimensions=dims
            )
            if status_code >= 400:
                self.metrics.emit(
                    "ErrorCount", 1.0, unit="Count", dimensions=dims
                )

            # Log request
            self.logger.info(
                "request_completed",
                method=request.method,
                path=endpoint,
                status_code=status_code,
                duration_ms=round(duration_ms, 2),
                request_id=request_id,
            )

            structlog.contextvars.unbind_contextvars("request_id")
