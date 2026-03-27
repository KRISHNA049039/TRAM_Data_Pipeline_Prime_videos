"""Redshift warehouse loader with upsert semantics.

Loads :class:`ApprovalWorkflowSummary` records into Redshift
``approval_workflow_summary`` and ``licences`` tables using
``session.merge()`` for upsert behaviour on ``contract_id``.
"""

from __future__ import annotations

import time

import structlog
from sqlalchemy.orm import Session

from models.domain import ApprovalWorkflowSummary
from models.orm import ApprovalWorkflowSummaryRow, LicenceRow
from shared.metrics import CloudWatchMetrics
from shared.retry import with_retry


class RedshiftLoader:
    """Loads records from Kafka into Redshift.

    Uses ``session.merge()`` for upsert semantics so the same
    ``contract_id`` can be loaded multiple times without duplicates.

    Args:
        session: A SQLAlchemy ``Session`` connected to Redshift.
        logger: A structlog ``BoundLogger`` for structured logging.
        metrics: A :class:`CloudWatchMetrics` instance for EMF emission.
    """

    def __init__(
        self,
        session: Session,
        logger: structlog.BoundLogger,
        metrics: CloudWatchMetrics,
    ) -> None:
        self.session = session
        self.log = logger
        self.metrics = metrics

    async def load_batch(self, records: list[ApprovalWorkflowSummary]) -> None:
        """Upsert records into Redshift on ``contract_id``.

        Writes to ``approval_workflow_summary`` and ``licences`` tables
        within a single transaction.  Emits ``RedshiftLoadDuration``
        metric on success and ``RedshiftLoadErrors`` metric on retry
        exhaustion.

        Args:
            records: The approval workflow summaries to load.

        Raises:
            Exception: Re-raised after 3 failed retry attempts.
        """
        try:
            await self._load_batch_with_retry(records)
        except Exception:
            self.metrics.emit(
                "RedshiftLoadErrors",
                1.0,
                unit="Count",
            )
            raise

    @with_retry(max_retries=3)
    async def _load_batch_with_retry(self, records: list[ApprovalWorkflowSummary]) -> None:
        """Internal retry-decorated load implementation."""
        start = time.monotonic()
        try:
            for record in records:
                self._write_summary(record)
                self._write_licence(record)
            self.session.commit()

            duration_ms = (time.monotonic() - start) * 1000
            self.metrics.emit(
                "RedshiftLoadDuration",
                duration_ms,
                unit="Milliseconds",
            )
            self.log.info(
                "redshift_load_success",
                batch_size=len(records),
                duration_ms=round(duration_ms, 2),
            )
        except Exception:
            self.session.rollback()
            self.log.error(
                "redshift_load_failed",
                batch_size=len(records),
            )
            raise

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _write_summary(self, record: ApprovalWorkflowSummary) -> None:
        """Merge an ``ApprovalWorkflowSummaryRow`` into the session."""
        row = ApprovalWorkflowSummaryRow(
            contract_id=record.contract_id,
            contract_revision=record.contract_revision,
            geo=record.geo,
            cam_verify_username=record.cam_verify_username,
            cam_verify_timestamp=record.cam_verify_timestamp,
            cam_approve_username=record.cam_approve_username,
            cam_approve_timestamp=record.cam_approve_timestamp,
            accounting_verify_username=record.accounting_verify_username,
            accounting_verify_timestamp=record.accounting_verify_timestamp,
            accounting_approve_username=record.accounting_approve_username,
            accounting_approve_timestamp=record.accounting_approve_timestamp,
            finance_approve_username=record.finance_approve_username,
            finance_approve_timestamp=record.finance_approve_timestamp,
            approve_username=record.approve_username,
            approve_timestamp=record.approve_timestamp,
            sequence_number=record.sequence_number,
        )
        self.session.merge(row)

    def _write_licence(self, record: ApprovalWorkflowSummary) -> None:
        """Merge a ``LicenceRow`` if the record has licence data."""
        if record.contract_revision is not None:
            row = LicenceRow(
                contract_id=record.contract_id,
                contract_revision=record.contract_revision,
            )
            self.session.merge(row)
