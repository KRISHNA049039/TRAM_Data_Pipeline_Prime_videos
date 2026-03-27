"""Ingestion Service FastAPI router.

Exposes endpoints for triggering batch extraction and health checks.
"""

import uuid

import structlog
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.orm import Session

from ingestion_service.extractor import ContractEventExtractor
from models.api import HealthResponse
from shared.logging import get_logger
from shared.metrics import CloudWatchMetrics

router = APIRouter()

logger = get_logger("ingestion_service")
metrics = CloudWatchMetrics(
    namespace="TRAMPipeline/IngestionService",
    service="ingestion_service",
)


class ExtractionResult(BaseModel):
    """Response model for the extraction endpoint."""

    request_id: str
    geo: str
    contracts_extracted: int
    licences_extracted: int


# Module-level session holder; set via configure_router() from app.py
_session_factory = None


def configure_router(session_factory):
    """Set the session factory used by router endpoints.

    Args:
        session_factory: A callable that returns a SQLAlchemy Session.
    """
    global _session_factory
    _session_factory = session_factory


def _get_session() -> Session:
    """Return a new database session from the configured factory."""
    if _session_factory is None:
        raise RuntimeError("Router not configured — call configure_router() first")
    return _session_factory()


@router.post("/extract", response_model=ExtractionResult)
async def trigger_extraction(geo: str = Query(..., description="Geographic region identifier")):
    """Trigger batch extraction for a given geo.

    Generates a UUID request_id, binds it to the structlog context,
    and runs contract event and licence extraction.
    """
    import time as _time

    request_id = str(uuid.uuid4())
    structlog.contextvars.bind_contextvars(request_id=request_id)

    logger.info("extraction_request_received", geo=geo, request_id=request_id)

    start = _time.monotonic()
    session = _get_session()
    try:
        extractor = ContractEventExtractor(
            session=session, logger=logger, metrics=metrics
        )

        events = await extractor.extract_contract_events(geo=geo, request_id=request_id)
        licences = await extractor.extract_licences(geo=geo, request_id=request_id)

        result = ExtractionResult(
            request_id=request_id,
            geo=geo,
            contracts_extracted=len(events),
            licences_extracted=len(licences),
        )

        processing_duration_ms = (_time.monotonic() - start) * 1000
        logger.info(
            "extraction_request_completed",
            geo=geo,
            request_id=request_id,
            contracts_extracted=len(events),
            licences_extracted=len(licences),
            processing_duration_ms=round(processing_duration_ms, 2),
        )

        return result
    except Exception as e:
        logger.error(
            "extraction_request_failed",
            geo=geo,
            request_id=request_id,
            error=str(e),
        )
        metrics.emit(
            "ExtractionErrors",
            1.0,
            unit="Count",
            dimensions={"Geo": geo, "Operation": "batch_extraction"},
        )
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        session.close()
        structlog.contextvars.unbind_contextvars("request_id")


@router.get("/health", response_model=HealthResponse)
async def health():
    """Return service health status.

    Returns HTTP 200 when operational, HTTP 503 with dependency info
    when degraded.
    """
    dependencies: dict[str, str] = {}

    # Check database connectivity
    try:
        session = _get_session()
        try:
            session.execute(text("SELECT 1"))
            dependencies["database"] = "ok"
        finally:
            session.close()
    except Exception as e:
        dependencies["database"] = str(e)

    all_ok = all(v == "ok" for v in dependencies.values())
    status = "ok" if all_ok else "degraded"
    status_code = 200 if all_ok else 503

    response = HealthResponse(
        status=status,
        service="ingestion_service",
        dependencies=dependencies,
    )

    if status_code == 503:
        raise HTTPException(status_code=503, detail=response.model_dump())

    return response
