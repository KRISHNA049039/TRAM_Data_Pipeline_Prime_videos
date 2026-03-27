"""API Gateway FastAPI application entry point.

Mounts the API router and observability middleware, and configures logging.
"""

from fastapi import FastAPI

from api_gateway.middleware import ObservabilityMiddleware
from api_gateway.router import configure_router, router
from shared.logging import configure_logging

configure_logging("api_gateway")


def create_app(session_factory=None) -> FastAPI:
    """Create and configure the FastAPI application.

    Args:
        session_factory: Optional callable returning a SQLAlchemy Session.
            If provided, configures the router to use this factory for
            database access.

    Returns:
        Configured FastAPI application instance.
    """
    if session_factory is not None:
        configure_router(session_factory)

    application = FastAPI(
        title="TRAM API Gateway",
        description="REST API for querying TRAM approval workflow summaries.",
        version="0.1.0",
    )
    application.add_middleware(ObservabilityMiddleware)
    application.include_router(router, tags=["api_gateway"])
    return application


# Default app instance for uvicorn
app = create_app()
