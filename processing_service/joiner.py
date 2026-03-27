"""Contract-licence left-join for approval workflow summaries.

Joins temporally-validated contract events with licence data,
producing :class:`ApprovalWorkflowSummary` records for downstream
storage and streaming.
"""

from __future__ import annotations

import time

import structlog

from models.domain import (
    ApprovalWorkflowSummary,
    ContractEvent,
    Licence,
)

# Maps contract_action values to the corresponding ApprovalWorkflowSummary
# field name prefixes (e.g. "camVerify" -> "cam_verify").
_STAGE_FIELD_PREFIX: dict[str, str] = {
    "camVerify": "cam_verify",
    "camApprove": "cam_approve",
    "accountingVerify": "accounting_verify",
    "accountingApprove": "accounting_approve",
    "financeApprove": "finance_approve",
    "approve": "approve",
}


class ContractLicenceJoiner:
    """Left-joins validated contract events with licence data.

    For each ``contract_id`` in *events*, produces an
    :class:`ApprovalWorkflowSummary` that includes approval-stage
    usernames/timestamps and the licence ``contract_revision`` (or
    ``None`` when no licence match exists).

    Args:
        logger: A structlog ``BoundLogger`` for structured logging.
    """

    def __init__(self, logger: structlog.BoundLogger) -> None:
        self.log = logger

    def join(
        self,
        events: dict[str, list[ContractEvent]],
        licences: dict[str, Licence],
    ) -> list[ApprovalWorkflowSummary]:
        """Left-join contract events with licences on ``contract_id``.

        Args:
            events: Mapping of ``contract_id`` to its validated events.
            licences: Mapping of ``contract_id`` to its latest licence.

        Returns:
            A list of :class:`ApprovalWorkflowSummary` records, one per
            ``contract_id`` in *events*.
        """
        start = time.monotonic()
        summaries: list[ApprovalWorkflowSummary] = []
        matched = 0
        unmatched = 0

        for contract_id, contract_events in events.items():
            licence = licences.get(contract_id)
            if licence is not None:
                matched += 1
            else:
                unmatched += 1

            summary = self._build_summary(contract_id, contract_events, licence)
            summaries.append(summary)

        processing_duration_ms = (time.monotonic() - start) * 1000
        self.log.info(
            "join_completed",
            total=matched + unmatched,
            matched=matched,
            unmatched=unmatched,
            processing_duration_ms=round(processing_duration_ms, 2),
        )

        return summaries

    @staticmethod
    def _build_summary(
        contract_id: str,
        contract_events: list[ContractEvent],
        licence: Licence | None,
    ) -> ApprovalWorkflowSummary:
        """Build a single summary from events and an optional licence."""
        # Index events by their action for quick lookup
        by_action: dict[str, ContractEvent] = {
            e.contract_action: e for e in contract_events
        }

        # Derive geo from the first event (all events share the same contract)
        geo = contract_events[0].geo if contract_events else ""

        # Build stage field kwargs
        stage_fields: dict[str, object] = {}
        for action, prefix in _STAGE_FIELD_PREFIX.items():
            event = by_action.get(action)
            stage_fields[f"{prefix}_username"] = event.username if event else None
            stage_fields[f"{prefix}_timestamp"] = event.timestamp if event else None

        return ApprovalWorkflowSummary(
            contract_id=contract_id,
            contract_revision=licence.contract_revision if licence else None,
            geo=geo,
            sequence_number=0,
            **stage_fields,
        )
