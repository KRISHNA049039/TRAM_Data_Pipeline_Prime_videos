"""API response models for the TRAM Dashboard Data Pipeline."""

from datetime import datetime
from typing import Generic, Optional, TypeVar

from pydantic import BaseModel

T = TypeVar("T")


class PaginatedResponse(BaseModel, Generic[T]):
    """Paginated response wrapper for list endpoints."""

    items: list[T]
    total: int
    page: int
    page_size: int
    has_next: bool


class ApprovalWorkflowSummaryResponse(BaseModel):
    """API response model for an approval workflow summary."""

    contract_id: str
    contract_revision: Optional[int]
    geo: str
    cam_verify_username: Optional[str]
    cam_verify_timestamp: Optional[datetime]
    cam_approve_username: Optional[str]
    cam_approve_timestamp: Optional[datetime]
    accounting_verify_username: Optional[str]
    accounting_verify_timestamp: Optional[datetime]
    accounting_approve_username: Optional[str]
    accounting_approve_timestamp: Optional[datetime]
    finance_approve_username: Optional[str]
    finance_approve_timestamp: Optional[datetime]
    approve_username: Optional[str]
    approve_timestamp: Optional[datetime]


class HealthResponse(BaseModel):
    """Health check response for service status."""

    status: str  # "ok" or "degraded"
    service: str
    dependencies: dict[str, str]  # dependency_name -> "ok" | error message


class ErrorResponse(BaseModel):
    """Standard error response."""

    detail: str
    error_code: str
