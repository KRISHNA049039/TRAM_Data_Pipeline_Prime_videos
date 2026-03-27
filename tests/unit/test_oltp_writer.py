"""Unit tests for the PostgreSQL OLTP writer."""

from __future__ import annotations

import asyncio
from datetime import datetime

import pytest
import structlog
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from models.domain import ApprovalWorkflowSummary
from models.orm import (
    ApprovalWorkflowSummaryRow,
    Base,
    ContractEventRow,
    LicenceRow,
)
from processing_service.oltp_writer import OLTPWriter
from shared.metrics import CloudWatchMetrics


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture()
def engine():
    """In-memory SQLite engine with all tables created."""
    eng = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(eng)
    return eng


@pytest.fixture()
def session(engine):
    """Scoped SQLAlchemy session that rolls back after each test."""
    _Session = sessionmaker(bind=engine)
    sess = _Session()
    yield sess
    sess.close()


@pytest.fixture()
def logger():
    return structlog.get_logger(service="test")


@pytest.fixture()
def metrics():
    return CloudWatchMetrics(
        namespace="TRAMPipeline/ProcessingService",
        service="processing_service",
    )


@pytest.fixture()
def writer(session, logger, metrics):
    return OLTPWriter(session=session, logger=logger, metrics=metrics)


def _make_summary(
    contract_id: str = "C-001",
    contract_revision: int | None = 5,
    geo: str = "US",
    seq: int = 1,
) -> ApprovalWorkflowSummary:
    """Helper to build a fully-populated summary."""
    return ApprovalWorkflowSummary(
        contract_id=contract_id,
        contract_revision=contract_revision,
        geo=geo,
        cam_verify_username="alice",
        cam_verify_timestamp=datetime(2024, 1, 1, 10, 0),
        cam_approve_username="bob",
        cam_approve_timestamp=datetime(2024, 1, 2, 10, 0),
        accounting_verify_username="carol",
        accounting_verify_timestamp=datetime(2024, 1, 3, 10, 0),
        accounting_approve_username="dave",
        accounting_approve_timestamp=datetime(2024, 1, 4, 10, 0),
        finance_approve_username="eve",
        finance_approve_timestamp=datetime(2024, 1, 5, 10, 0),
        approve_username="frank",
        approve_timestamp=datetime(2024, 1, 6, 10, 0),
        sequence_number=seq,
    )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestOLTPWriterWrite:
    """Tests for OLTPWriter.write()."""

    @pytest.mark.asyncio
    async def test_write_creates_summary_row(self, writer, session):
        summary = _make_summary()
        await writer.write(summary)

        row = session.get(ApprovalWorkflowSummaryRow, "C-001")
        assert row is not None
        assert row.contract_id == "C-001"
        assert row.geo == "US"
        assert row.sequence_number == 1

    @pytest.mark.asyncio
    async def test_write_creates_contract_event_rows(self, writer, session):
        summary = _make_summary()
        await writer.write(summary)

        events = session.query(ContractEventRow).filter_by(contract_id="C-001").all()
        actions = {e.contract_action for e in events}
        assert actions == {
            "camVerify",
            "camApprove",
            "accountingVerify",
            "accountingApprove",
            "financeApprove",
            "approve",
        }

    @pytest.mark.asyncio
    async def test_write_creates_licence_row(self, writer, session):
        summary = _make_summary(contract_revision=5)
        await writer.write(summary)

        lic = session.get(LicenceRow, "C-001")
        assert lic is not None
        assert lic.contract_revision == 5

    @pytest.mark.asyncio
    async def test_write_skips_licence_when_none(self, writer, session):
        summary = _make_summary(contract_revision=None)
        await writer.write(summary)

        lic = session.get(LicenceRow, "C-001")
        assert lic is None

    @pytest.mark.asyncio
    async def test_upsert_overwrites_existing_row(self, writer, session):
        """Writing the same contract_id twice should update, not duplicate."""
        await writer.write(_make_summary(seq=1))
        await writer.write(_make_summary(seq=2))

        rows = session.query(ApprovalWorkflowSummaryRow).all()
        assert len(rows) == 1
        assert rows[0].sequence_number == 2

    @pytest.mark.asyncio
    async def test_write_partial_stages(self, writer, session):
        """Summary with some stages missing should only write present events."""
        summary = ApprovalWorkflowSummary(
            contract_id="C-002",
            contract_revision=None,
            geo="EU",
            cam_verify_username="alice",
            cam_verify_timestamp=datetime(2024, 1, 1),
            cam_approve_username=None,
            cam_approve_timestamp=None,
            accounting_verify_username=None,
            accounting_verify_timestamp=None,
            accounting_approve_username=None,
            accounting_approve_timestamp=None,
            finance_approve_username=None,
            finance_approve_timestamp=None,
            approve_username=None,
            approve_timestamp=None,
            sequence_number=0,
        )
        await writer.write(summary)

        events = session.query(ContractEventRow).filter_by(contract_id="C-002").all()
        assert len(events) == 1
        assert events[0].contract_action == "camVerify"


class TestOLTPWriterWriteBatch:
    """Tests for OLTPWriter.write_batch()."""

    @pytest.mark.asyncio
    async def test_batch_writes_multiple_summaries(self, writer, session):
        summaries = [
            _make_summary(contract_id="C-010"),
            _make_summary(contract_id="C-011"),
            _make_summary(contract_id="C-012"),
        ]
        await writer.write_batch(summaries)

        rows = session.query(ApprovalWorkflowSummaryRow).all()
        assert len(rows) == 3

    @pytest.mark.asyncio
    async def test_batch_upsert_idempotent(self, writer, session):
        summaries = [_make_summary(contract_id="C-020", seq=1)]
        await writer.write_batch(summaries)
        await writer.write_batch(summaries)

        rows = session.query(ApprovalWorkflowSummaryRow).all()
        assert len(rows) == 1


class TestOLTPWriterEventDetails:
    """Verify field-level correctness of written rows."""

    @pytest.mark.asyncio
    async def test_event_row_fields(self, writer, session):
        summary = _make_summary()
        await writer.write(summary)

        ev = (
            session.query(ContractEventRow)
            .filter_by(contract_id="C-001", contract_action="camVerify")
            .one()
        )
        assert ev.username == "alice"
        assert ev.timestamp == datetime(2024, 1, 1, 10, 0)
        assert ev.geo == "US"

    @pytest.mark.asyncio
    async def test_summary_row_approval_fields(self, writer, session):
        summary = _make_summary()
        await writer.write(summary)

        row = session.get(ApprovalWorkflowSummaryRow, "C-001")
        assert row.cam_verify_username == "alice"
        assert row.accounting_approve_timestamp == datetime(2024, 1, 4, 10, 0)
        assert row.approve_username == "frank"
