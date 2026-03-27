"""PostgreSQL OLTP writer with upsert semantics.

Writes :class:`ApprovalWorkflowSummary` records to normalised PostgreSQL
tables (``contract_events``, ``licences``, ``approval_workflow_summary``)
using ``session.merge()`` for portable upsert behaviour.
"""

from __future__ import annotations

import time

import structlog
from sqlalchemy.orm import Session

from models.domain import ApprovalWorkflowSummary
from models.orm import (
    ApprovalWorkflowSummaryRow,
    ContractEventRow,
    LicenceRow,
)
from shared.metrics import CloudWatchMetrics
from shared.retry import with_retry

# Maps approval-stage field prefixes to the contract_action values
# used in the contract_events table.
_STAGE_PREFIX_TO_ACTION: dict[str, str] = {
    "cam_verify": "camVerify",
    "cam_approve": "camApprove",
    "accounting_verify": "accountingVerify",
    "accounting_approve": "accountingApprove",
    "finance_approve": "financeApprove",
    "approve": "approve",
}


class OLTPWriter:
    """Writes joined approval-workflow summaries to PostgreSQL.

    Uses ``session.merge()`` for upsert semantics so the same
    ``contract_id`` can be written multiple times without duplicates.

    Args:
        session: A SQLAlchemy ``Session`` bound to the target database.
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

    @with_retry(max_retries=3)
    async def write(self, summary: ApprovalWorkflowSummary) -> None:
        """Upsert a single summary and its normalised rows.

        Writes to ``approval_workflow_summary``, ``contract_events``,
        and ``licences`` tables within a single transaction.

        Args:
            summary: The joined workflow summary to persist.

        Raises:
            Exception: Re-raised after 3 failed retry attempts.
        """
        start = time.monotonic()
        try:
            self._write_contract_events(summary)
            self._write_licence(summary)
            self._write_summary(summary)
            self.session.commit()

            processing_duration_ms = (time.monotonic() - start) * 1000
            self.log.info(
                "oltp_write_success",
                contract_id=summary.contract_id,
                processing_duration_ms=round(processing_duration_ms, 2),
            )
        except Exception:
            self.session.rollback()
            processing_duration_ms = (time.monotonic() - start) * 1000
            self.log.error(
                "oltp_write_failed",
                contract_id=summary.contract_id,
                processing_duration_ms=round(processing_duration_ms, 2),
            )
            raise

    @with_retry(max_retries=3)
    async def write_batch(
        self, summaries: list[ApprovalWorkflowSummary]
    ) -> None:
        """Upsert a batch of summaries in a single transaction.

        Args:
            summaries: The joined workflow summaries to persist.

        Raises:
            Exception: Re-raised after 3 failed retry attempts.
        """
        start = time.monotonic()
        try:
            for summary in summaries:
                self._write_contract_events(summary)
                self._write_licence(summary)
                self._write_summary(summary)
            self.session.commit()

            processing_duration_ms = (time.monotonic() - start) * 1000
            self.log.info(
                "oltp_batch_write_success",
                count=len(summaries),
                processing_duration_ms=round(processing_duration_ms, 2),
            )
        except Exception:
            self.session.rollback()
            processing_duration_ms = (time.monotonic() - start) * 1000
            self.log.error(
                "oltp_batch_write_failed",
                count=len(summaries),
                processing_duration_ms=round(processing_duration_ms, 2),
            )
            raise

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _write_summary(self, summary: ApprovalWorkflowSummary) -> None:
        """Merge an ``ApprovalWorkflowSummaryRow`` into the session."""
        row = ApprovalWorkflowSummaryRow(
            contract_id=summary.contract_id,
            contract_revision=summary.contract_revision,
            geo=summary.geo,
            cam_verify_username=summary.cam_verify_username,
            cam_verify_timestamp=summary.cam_verify_timestamp,
            cam_approve_username=summary.cam_approve_username,
            cam_approve_timestamp=summary.cam_approve_timestamp,
            accounting_verify_username=summary.accounting_verify_username,
            accounting_verify_timestamp=summary.accounting_verify_timestamp,
            accounting_approve_username=summary.accounting_approve_username,
            accounting_approve_timestamp=summary.accounting_approve_timestamp,
            finance_approve_username=summary.finance_approve_username,
            finance_approve_timestamp=summary.finance_approve_timestamp,
            approve_username=summary.approve_username,
            approve_timestamp=summary.approve_timestamp,
            sequence_number=summary.sequence_number,
        )
        self.session.merge(row)

    def _write_contract_events(self, summary: ApprovalWorkflowSummary) -> None:
        """Merge individual ``ContractEventRow`` records from the summary."""
        for prefix, action in _STAGE_PREFIX_TO_ACTION.items():
            username = getattr(summary, f"{prefix}_username", None)
            timestamp = getattr(summary, f"{prefix}_timestamp", None)
            if username is not None and timestamp is not None:
                row = ContractEventRow(
                    contract_id=summary.contract_id,
                    contract_action=action,
                    timestamp=timestamp,
                    username=username,
                    geo=summary.geo,
                )
                self.session.merge(row)

    def _write_licence(self, summary: ApprovalWorkflowSummary) -> None:
        """Merge a ``LicenceRow`` if the summary has licence data."""
        if summary.contract_revision is not None:
            row = LicenceRow(
                contract_id=summary.contract_id,
                contract_revision=summary.contract_revision,
            )
            self.session.merge(row)
