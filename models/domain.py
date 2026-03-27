"""Domain models for the TRAM Dashboard Data Pipeline."""

from dataclasses import dataclass
from datetime import datetime
from typing import Optional

VALID_APPROVAL_STAGES = [
    "camVerify",
    "camApprove",
    "accountingVerify",
    "accountingApprove",
    "financeApprove",
    "approve",
]


@dataclass
class ContractEvent:
    """A contract approval event from the TRAM source."""

    contract_id: str
    timestamp: datetime
    username: str
    contract_action: str  # one of VALID_APPROVAL_STAGES
    geo: str


@dataclass
class Licence:
    """A licence record tied to a contract."""

    contract_id: str
    contract_revision: int


@dataclass
class ApprovalWorkflowSummary:
    """Joined approval workflow summary with all stage details."""

    contract_id: str
    contract_revision: Optional[int]  # null if no licence match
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
    sequence_number: int  # monotonically increasing per contract_id
