"""Temporal ordering validation for contract approval workflows.

Ensures that approval stages for each contract follow the required
chronological order before downstream processing.
"""

import time
from dataclasses import dataclass, field

import structlog

from models.domain import ContractEvent
from shared.metrics import CloudWatchMetrics

APPROVAL_ORDER = [
    "camVerify",
    "camApprove",
    "accountingVerify",
    "accountingApprove",
    "financeApprove",
    "approve",
]

_STAGE_INDEX = {stage: i for i, stage in enumerate(APPROVAL_ORDER)}


@dataclass
class ValidationResult:
    """Result of temporal ordering validation."""

    valid_contracts: dict[str, list[ContractEvent]] = field(default_factory=dict)
    excluded_contracts: list[tuple[str, str]] = field(default_factory=list)


class TemporalOrderValidator:
    """Validates that approval stages are temporally ordered.

    For each contract, checks that consecutive approval stages have
    strictly increasing timestamps following the canonical order:
    camVerify < camApprove < accountingVerify < accountingApprove
    < financeApprove < approve.

    Args:
        logger: A structlog BoundLogger for structured logging.
        metrics: A CloudWatchMetrics instance for EMF metric emission.
    """

    def __init__(
        self, logger: structlog.BoundLogger, metrics: CloudWatchMetrics
    ) -> None:
        self.log = logger
        self.metrics = metrics

    def validate(self, events: list[ContractEvent]) -> ValidationResult:
        """Validate temporal ordering of approval stages per contract.

        Groups *events* by ``contract_id``, then checks that each
        consecutive pair of approval stages (present for that contract)
        has a strictly increasing timestamp.

        Args:
            events: Flat list of contract approval events.

        Returns:
            A :class:`ValidationResult` with valid contracts and a list
            of ``(contract_id, reason)`` tuples for excluded contracts.
        """
        start = time.time()

        # Group events by contract_id
        by_contract: dict[str, list[ContractEvent]] = {}
        for event in events:
            by_contract.setdefault(event.contract_id, []).append(event)

        result = ValidationResult()

        for contract_id, contract_events in by_contract.items():
            violation = self._check_temporal_order(contract_id, contract_events)
            if violation is None:
                result.valid_contracts[contract_id] = contract_events
            else:
                result.excluded_contracts.append((contract_id, violation))
                self.log.warning(
                    "contract_excluded",
                    contract_id=contract_id,
                    violation_detail=violation,
                )

        duration_ms = (time.time() - start) * 1000
        valid_count = sum(len(evts) for evts in result.valid_contracts.values())
        excluded_count = len(result.excluded_contracts)

        self.metrics.emit("RecordsProcessed", float(valid_count), unit="Count")
        self.metrics.emit("RecordsExcluded", float(excluded_count), unit="Count")
        self.metrics.emit("ProcessingDuration", duration_ms, unit="Milliseconds")

        self.log.info(
            "validation_completed",
            valid_contracts=len(result.valid_contracts),
            excluded_contracts=excluded_count,
            duration_ms=round(duration_ms, 2),
        )

        return result

    @staticmethod
    def _check_temporal_order(
        contract_id: str, events: list[ContractEvent]
    ) -> str | None:
        """Return a violation reason string, or ``None`` if order is valid.

        Only events whose ``contract_action`` is a recognised approval
        stage are considered.  The events are sorted by canonical stage
        order and each consecutive pair must have strictly increasing
        timestamps.
        """
        # Filter to known stages and build a lookup
        stage_events = {
            e.contract_action: e
            for e in events
            if e.contract_action in _STAGE_INDEX
        }

        # Sort present stages by canonical order
        ordered_stages = sorted(
            stage_events.keys(), key=lambda s: _STAGE_INDEX[s]
        )

        for i in range(len(ordered_stages) - 1):
            current_stage = ordered_stages[i]
            next_stage = ordered_stages[i + 1]
            current_ts = stage_events[current_stage].timestamp
            next_ts = stage_events[next_stage].timestamp

            if next_ts <= current_ts:
                return (
                    f"{next_stage} timestamp ({next_ts.isoformat()}) "
                    f"is not after {current_stage} timestamp "
                    f"({current_ts.isoformat()})"
                )

        return None
