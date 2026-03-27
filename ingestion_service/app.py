"""Ingestion Service FastAPI application entry point.

Mounts the ingestion router and configures logging.
"""

from fastapi import FastAPI

from ingestion_service.router import configure_router, router
from shared.logging import configure_logging

configure_logging("ingestion_service")

app = FastAPI(
    title="TRAM Ingestion Service",
    description="Batch extraction of contract events and licences from TRAM sources.",
    version="0.1.0",
)

app.include_router(router, tags=["ingestion"])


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
    return app
