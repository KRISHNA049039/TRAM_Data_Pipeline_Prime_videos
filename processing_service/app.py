"""Processing Service FastAPI application entry point.

Mounts the processing router and configures logging.
"""

from fastapi import FastAPI

from processing_service.router import configure_router, router
from shared.logging import configure_logging

configure_logging("processing_service")


def create_app(session_factory=None, publisher=None) -> FastAPI:
    """Create and configure the FastAPI application.

    Args:
        session_factory: Optional callable returning a SQLAlchemy Session.
            If provided, configures the router to use this factory for
            database access.
        publisher: Optional ``StreamingPublisher`` for Kafka publishing.

    Returns:
        Configured FastAPI application instance.
    """
    if session_factory is not None:
        configure_router(session_factory, publisher=publisher)

    application = FastAPI(
        title="TRAM Processing Service",
        description="Validation, joining, streaming, and warehouse loading for TRAM data.",
        version="0.1.0",
    )
    application.include_router(router, tags=["processing"])
    return application


# Default app instance for uvicorn
app = create_app()
