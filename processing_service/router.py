"""Processing Service FastAPI router.

Exposes endpoints for triggering the processing pipeline and health checks.
The ``POST /process`` endpoint orchestrates: validation → join → OLTP write
→ Kafka publish for a batch of extracted events and licences.
"""

import time
import uuid

import structlog
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.orm import Session

from models.api import HealthResponse
from models.domain import ContractEvent, Licence
from processing_service.joiner import ContractLicenceJoiner
from processing_service.oltp_writer import OLTPWriter
from processing_service.publisher import StreamingPublisher
from processing_service.validator import TemporalOrderValidator
from shared.logging import get_logger
from shared.metrics import CloudWatchMetrics

router = APIRouter()

logger = get_logger("processing_service")
metrics = CloudWatchMetrics(
    namespace="TRAMPipeline/ProcessingService",
    service="processing_service",
)

# Module-level dependency holders; set via configure_router()
_session_factory = None
_publisher: StreamingPublisher | None = None


class ContractEventInput(BaseModel):
    """Input model for a single contract event."""

    contract_id: str
    timestamp: str  # ISO 8601
    username: str
    contract_action: str
    geo: str


class LicenceInput(BaseModel):
    """Input model for a single licence record."""

    contract_id: str
    contract_revision: int


class ProcessRequest(BaseModel):
    """Request body for the POST /process endpoint."""

    events: list[ContractEventInput]
    licences: list[LicenceInput]


class ProcessResult(BaseModel):
    """Response model for the POST /process endpoint."""

    request_id: str
    valid_contracts: int
    excluded_contracts: int
    summaries_written: int
    summaries_published: int


def configure_router(session_factory, publisher: StreamingPublisher | None = None):
    """Set the session factory and optional publisher used by router endpoints.

    Args:
        session_factory: A callable that returns a SQLAlchemy Session.
        publisher: An optional ``StreamingPublisher`` for Kafka publishing.
    """
    global _session_factory, _publisher
    _session_factory = session_factory
    _publisher = publisher


def _get_session() -> Session:
    """Return a new database session from the configured factory."""
    if _session_factory is None:
        raise RuntimeError("Router not configured — call configure_router() first")
    return _session_factory()


def _parse_events(inputs: list[ContractEventInput]) -> list[ContractEvent]:
    """Convert API input models to domain ContractEvent objects."""
    from datetime import datetime

    result = []
    for inp in inputs:
        result.append(
            ContractEvent(
                contract_id=inp.contract_id,
                timestamp=datetime.fromisoformat(inp.timestamp),
                username=inp.username,
                contract_action=inp.contract_action,
                geo=inp.geo,
            )
        )
    return result


def _parse_licences(inputs: list[LicenceInput]) -> dict[str, Licence]:
    """Convert API input models to a dict of domain Licence objects keyed by contract_id."""
    result: dict[str, Licence] = {}
    for inp in inputs:
        existing = result.get(inp.contract_id)
        if existing is None or inp.contract_revision > existing.contract_revision:
            result[inp.contract_id] = Licence(
                contract_id=inp.contract_id,
                contract_revision=inp.contract_revision,
            )
    return result


@router.post("/process", response_model=ProcessResult)
async def process_batch(body: ProcessRequest):
    """Accept extracted events and licences, run the full processing pipeline.

    Pipeline steps:
    1. Parse inputs to domain objects
    2. Validate temporal ordering
    3. Join contract events with licences
    4. Write summaries to PostgreSQL (OLTP)
    5. Publish summaries to Kafka
    """
    request_id = str(uuid.uuid4())
    structlog.contextvars.bind_contextvars(request_id=request_id)

    start = time.monotonic()
    logger.info(
        "process_request_received",
        request_id=request_id,
        event_count=len(body.events),
        licence_count=len(body.licences),
    )

    session = _get_session()
    try:
        # 1. Parse inputs
        events = _parse_events(body.events)
        licences = _parse_licences(body.licences)

        # 2. Validate temporal ordering
        validator = TemporalOrderValidator(logger=logger, metrics=metrics)
        validation_result = validator.validate(events)

        # 3. Join
        joiner = ContractLicenceJoiner(logger=logger)
        summaries = joiner.join(validation_result.valid_contracts, licences)

        # 4. OLTP write
        writer = OLTPWriter(session=session, logger=logger, metrics=metrics)
        await writer.write_batch(summaries)

        # 5. Publish to Kafka
        published_count = 0
        if _publisher is not None:
            for summary in summaries:
                await _publisher.publish(summary)
                published_count += 1

        processing_duration_ms = (time.monotonic() - start) * 1000
        result = ProcessResult(
            request_id=request_id,
            valid_contracts=len(validation_result.valid_contracts),
            excluded_contracts=len(validation_result.excluded_contracts),
            summaries_written=len(summaries),
            summaries_published=published_count,
        )

        logger.info(
            "process_request_completed",
            request_id=request_id,
            valid_contracts=result.valid_contracts,
            excluded_contracts=result.excluded_contracts,
            summaries_written=result.summaries_written,
            summaries_published=result.summaries_published,
            processing_duration_ms=round(processing_duration_ms, 2),
        )

        return result
    except Exception as e:
        logger.error(
            "process_request_failed",
            request_id=request_id,
            error=str(e),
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

    # Check Kafka publisher availability
    if _publisher is not None:
        dependencies["kafka"] = "ok"
    else:
        dependencies["kafka"] = "not configured"

    all_ok = all(v == "ok" for v in dependencies.values())
    status = "ok" if all_ok else "degraded"
    status_code = 200 if all_ok else 503

    response = HealthResponse(
        status=status,
        service="processing_service",
        dependencies=dependencies,
    )

    if status_code == 503:
        raise HTTPException(status_code=503, detail=response.model_dump())

    return response
