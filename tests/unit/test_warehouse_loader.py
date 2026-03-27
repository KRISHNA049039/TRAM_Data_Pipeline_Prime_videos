"""Unit tests for the Redshift warehouse loader."""

from __future__ import annotations

from datetime import datetime

import pytest
import structlog
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from models.domain import ApprovalWorkflowSummary
from models.orm import ApprovalWorkflowSummaryRow, Base, LicenceRow
from processing_service.warehouse_loader import RedshiftLoader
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
def loader(session, logger, metrics):
    return RedshiftLoader(session=session, logger=logger, metrics=metrics)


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


class TestRedshiftLoaderLoadBatch:
    """Tests for RedshiftLoader.load_batch()."""

    @pytest.mark.asyncio
    async def test_load_batch_creates_summary_rows(self, loader, session):
        records = [
            _make_summary(contract_id="C-010"),
            _make_summary(contract_id="C-011"),
            _make_summary(contract_id="C-012"),
        ]
        await loader.load_batch(records)

        rows = session.query(ApprovalWorkflowSummaryRow).all()
        assert len(rows) == 3

    @pytest.mark.asyncio
    async def test_load_batch_creates_licence_rows(self, loader, session):
        records = [
            _make_summary(contract_id="C-010", contract_revision=3),
            _make_summary(contract_id="C-011", contract_revision=7),
        ]
        await loader.load_batch(records)

        lics = session.query(LicenceRow).all()
        assert len(lics) == 2
        revisions = {lic.contract_id: lic.contract_revision for lic in lics}
        assert revisions == {"C-010": 3, "C-011": 7}

    @pytest.mark.asyncio
    async def test_load_batch_skips_licence_when_none(self, loader, session):
        records = [_make_summary(contract_id="C-020", contract_revision=None)]
        await loader.load_batch(records)

        lic = session.get(LicenceRow, "C-020")
        assert lic is None

    @pytest.mark.asyncio
    async def test_upsert_idempotent(self, loader, session):
        """Loading the same contract_id twice should update, not duplicate."""
        records = [_make_summary(contract_id="C-030", seq=1)]
        await loader.load_batch(records)
        await loader.load_batch([_make_summary(contract_id="C-030", seq=2)])

        rows = session.query(ApprovalWorkflowSummaryRow).all()
        assert len(rows) == 1
        assert rows[0].sequence_number == 2

    @pytest.mark.asyncio
    async def test_load_batch_summary_fields(self, loader, session):
        await loader.load_batch([_make_summary()])

        row = session.get(ApprovalWorkflowSummaryRow, "C-001")
        assert row is not None
        assert row.contract_id == "C-001"
        assert row.contract_revision == 5
        assert row.geo == "US"
        assert row.cam_verify_username == "alice"
        assert row.cam_verify_timestamp == datetime(2024, 1, 1, 10, 0)
        assert row.accounting_approve_username == "dave"
        assert row.accounting_approve_timestamp == datetime(2024, 1, 4, 10, 0)
        assert row.approve_username == "frank"
        assert row.approve_timestamp == datetime(2024, 1, 6, 10, 0)
        assert row.sequence_number == 1

    @pytest.mark.asyncio
    async def test_load_empty_batch(self, loader, session):
        """An empty batch should succeed without errors."""
        await loader.load_batch([])

        rows = session.query(ApprovalWorkflowSummaryRow).all()
        assert len(rows) == 0

    @pytest.mark.asyncio
    async def test_load_batch_licence_upsert(self, loader, session):
        """Licence row should be updated on repeated loads."""
        await loader.load_batch([_make_summary(contract_id="C-040", contract_revision=1)])
        await loader.load_batch([_make_summary(contract_id="C-040", contract_revision=9)])

        lics = session.query(LicenceRow).filter_by(contract_id="C-040").all()
        assert len(lics) == 1
        assert lics[0].contract_revision == 9
