"""API Gateway FastAPI router.

Exposes endpoints for querying approval workflow summaries and health checks.
"""

import uuid
from datetime import date, datetime, time

import structlog
from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.orm import Session

from models.api import (
    ApprovalWorkflowSummaryResponse,
    ErrorResponse,
    HealthResponse,
    PaginatedResponse,
)
from models.orm import ApprovalWorkflowSummaryRow
from shared.logging import get_logger
from shared.metrics import CloudWatchMetrics

router = APIRouter()

logger = get_logger("api_gateway")
metrics = CloudWatchMetrics(
    namespace="TRAMPipeline/APIGateway",
    service="api_gateway",
)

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


def _row_to_response(row: ApprovalWorkflowSummaryRow) -> ApprovalWorkflowSummaryResponse:
    """Convert an ORM row to an API response model."""
    return ApprovalWorkflowSummaryResponse(
        contract_id=row.contract_id,
        contract_revision=row.contract_revision,
        geo=row.geo,
        cam_verify_username=row.cam_verify_username,
        cam_verify_timestamp=row.cam_verify_timestamp,
        cam_approve_username=row.cam_approve_username,
        cam_approve_timestamp=row.cam_approve_timestamp,
        accounting_verify_username=row.accounting_verify_username,
        accounting_verify_timestamp=row.accounting_verify_timestamp,
        accounting_approve_username=row.accounting_approve_username,
        accounting_approve_timestamp=row.accounting_approve_timestamp,
        finance_approve_username=row.finance_approve_username,
        finance_approve_timestamp=row.finance_approve_timestamp,
        approve_username=row.approve_username,
        approve_timestamp=row.approve_timestamp,
    )


@router.get(
    "/workflows",
    response_model=PaginatedResponse[ApprovalWorkflowSummaryResponse],
    responses={400: {"model": ErrorResponse}},
)
async def list_workflows(
    start_date: date | None = Query(None, description="Filter start date (inclusive)"),
    end_date: date | None = Query(None, description="Filter end date (inclusive)"),
    geo: list[str] | None = Query(None, description="Filter by geo(s)"),
    page: int = Query(1, ge=1, description="Page number"),
    page_size: int = Query(50, ge=1, le=1000, description="Page size"),
):
    """List approval workflow summaries with optional filters.

    Results are ordered by accounting_approve_timestamp DESC with pagination.
    """
    request_id = str(uuid.uuid4())
    structlog.contextvars.bind_contextvars(request_id=request_id)

    # Validate date range
    if start_date is not None and end_date is not None and start_date > end_date:
        raise HTTPException(
            status_code=400,
            detail={
                "detail": "start_date must be before end_date",
                "error_code": "INVALID_DATE_RANGE",
            },
        )

    session = _get_session()
    try:
        query = session.query(ApprovalWorkflowSummaryRow)

        # Apply date range filter on accounting_approve_timestamp
        if start_date is not None:
            start_dt = datetime.combine(start_date, time.min)
            query = query.filter(
                ApprovalWorkflowSummaryRow.accounting_approve_timestamp >= start_dt
            )
        if end_date is not None:
            end_dt = datetime.combine(end_date, time.max)
            query = query.filter(
                ApprovalWorkflowSummaryRow.accounting_approve_timestamp <= end_dt
            )

        # Apply geo filter
        if geo:
            query = query.filter(ApprovalWorkflowSummaryRow.geo.in_(geo))

        # Get total count before pagination
        total = query.count()

        # Order by accounting_approve_timestamp DESC, with nulls last
        query = query.order_by(
            ApprovalWorkflowSummaryRow.accounting_approve_timestamp.desc().nullslast()
        )

        # Apply pagination
        offset = (page - 1) * page_size
        rows = query.offset(offset).limit(page_size).all()

        items = [_row_to_response(row) for row in rows]
        has_next = (offset + page_size) < total

        return PaginatedResponse(
            items=items,
            total=total,
            page=page,
            page_size=page_size,
            has_next=has_next,
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error("list_workflows_failed", error=str(e))
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        session.close()
        structlog.contextvars.unbind_contextvars("request_id")


@router.get(
    "/workflows/{contract_id}",
    response_model=ApprovalWorkflowSummaryResponse,
    responses={400: {"model": ErrorResponse}},
)
async def get_workflow(contract_id: str):
    """Get a single workflow summary by contract_id."""
    request_id = str(uuid.uuid4())
    structlog.contextvars.bind_contextvars(request_id=request_id)

    session = _get_session()
    try:
        row = (
            session.query(ApprovalWorkflowSummaryRow)
            .filter(ApprovalWorkflowSummaryRow.contract_id == contract_id)
            .first()
        )

        if row is None:
            raise HTTPException(
                status_code=400,
                detail={
                    "detail": f"Contract not found: {contract_id}",
                    "error_code": "CONTRACT_NOT_FOUND",
                },
            )

        return _row_to_response(row)
    except HTTPException:
        raise
    except Exception as e:
        logger.error("get_workflow_failed", contract_id=contract_id, error=str(e))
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
        service="api_gateway",
        dependencies=dependencies,
    )

    if status_code == 503:
        raise HTTPException(status_code=503, detail=response.model_dump())

    return response
