"""SQLAlchemy ORM models for the TRAM Dashboard Data Pipeline."""

from sqlalchemy import Column, DateTime, Index, Integer, String
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """Declarative base for all ORM models."""

    pass


class ContractEventRow(Base):
    """ORM model for the contract_events table."""

    __tablename__ = "contract_events"

    contract_id = Column(String, primary_key=True)
    contract_action = Column(String, primary_key=True)
    timestamp = Column(DateTime, nullable=False)
    username = Column(String, nullable=False)
    geo = Column(String, nullable=False)

    __table_args__ = (
        Index("ix_contract_events_cid_ts", "contract_id", "timestamp"),
    )


class LicenceRow(Base):
    """ORM model for the licences table."""

    __tablename__ = "licences"

    contract_id = Column(String, primary_key=True)
    contract_revision = Column(Integer, nullable=False)


class ApprovalWorkflowSummaryRow(Base):
    """ORM model for the approval_workflow_summary table."""

    __tablename__ = "approval_workflow_summary"

    contract_id = Column(String, primary_key=True)
    contract_revision = Column(Integer, nullable=True)
    geo = Column(String, nullable=False)
    cam_verify_username = Column(String, nullable=True)
    cam_verify_timestamp = Column(DateTime, nullable=True)
    cam_approve_username = Column(String, nullable=True)
    cam_approve_timestamp = Column(DateTime, nullable=True)
    accounting_verify_username = Column(String, nullable=True)
    accounting_verify_timestamp = Column(DateTime, nullable=True)
    accounting_approve_username = Column(String, nullable=True)
    accounting_approve_timestamp = Column(DateTime, nullable=True)
    finance_approve_username = Column(String, nullable=True)
    finance_approve_timestamp = Column(DateTime, nullable=True)
    approve_username = Column(String, nullable=True)
    approve_timestamp = Column(DateTime, nullable=True)
    sequence_number = Column(Integer, nullable=False)

    __table_args__ = (
        Index("ix_aws_cid_accts", "contract_id", "accounting_approve_timestamp"),
    )
