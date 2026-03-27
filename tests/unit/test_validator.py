"""Unit tests for processing_service.validator.TemporalOrderValidator."""

from datetime import datetime
from unittest.mock import MagicMock

import pytest

from models.domain import ContractEvent
from processing_service.validator import (
    APPROVAL_ORDER,
    TemporalOrderValidator,
    ValidationResult,
)
from shared.metrics import CloudWatchMetrics


@pytest.fixture()
def logger():
    return MagicMock()


@pytest.fixture()
def metrics():
    return MagicMock(spec=CloudWatchMetrics)


@pytest.fixture()
def validator(logger, metrics):
    return TemporalOrderValidator(logger=logger, metrics=metrics)


def _make_event(contract_id, action, ts, username="user1", geo="US"):
    return ContractEvent(
        contract_id=contract_id,
        timestamp=ts,
        username=username,
        contract_action=action,
        geo=geo,
    )


class TestValidateValidContracts:
    """Contracts with strictly increasing timestamps pass validation."""

    def test_full_valid_sequence(self, validator):
        """A contract with all six stages in correct temporal order is valid."""
        events = [
            _make_event("C1", "camVerify", datetime(2024, 1, 1)),
            _make_event("C1", "camApprove", datetime(2024, 1, 2)),
            _make_event("C1", "accountingVerify", datetime(2024, 1, 3)),
            _make_event("C1", "accountingApprove", datetime(2024, 1, 4)),
            _make_event("C1", "financeApprove", datetime(2024, 1, 5)),
            _make_event("C1", "approve", datetime(2024, 1, 6)),
        ]
        result = validator.validate(events)

        assert "C1" in result.valid_contracts
        assert len(result.excluded_contracts) == 0

    def test_partial_valid_sequence(self, validator):
        """A contract with only some stages still passes if order is correct."""
        events = [
            _make_event("C1", "camVerify", datetime(2024, 1, 1)),
            _make_event("C1", "camApprove", datetime(2024, 1, 5)),
            _make_event("C1", "approve", datetime(2024, 1, 10)),
        ]
        result = validator.validate(events)

        assert "C1" in result.valid_contracts
        assert len(result.excluded_contracts) == 0

    def test_single_stage_is_valid(self, validator):
        """A contract with only one stage is trivially valid."""
        events = [_make_event("C1", "camVerify", datetime(2024, 1, 1))]
        result = validator.validate(events)

        assert "C1" in result.valid_contracts

    def test_multiple_valid_contracts(self, validator):
        """Multiple contracts that are each valid are all included."""
        events = [
            _make_event("C1", "camVerify", datetime(2024, 1, 1)),
            _make_event("C1", "camApprove", datetime(2024, 1, 2)),
            _make_event("C2", "camVerify", datetime(2024, 2, 1)),
            _make_event("C2", "camApprove", datetime(2024, 2, 2)),
        ]
        result = validator.validate(events)

        assert "C1" in result.valid_contracts
        assert "C2" in result.valid_contracts
        assert len(result.excluded_contracts) == 0


class TestValidateExcludedContracts:
    """Contracts with non-increasing timestamps are excluded."""

    def test_reversed_timestamps_excluded(self, validator):
        """A contract where camApprove is before camVerify is excluded."""
        events = [
            _make_event("C1", "camVerify", datetime(2024, 1, 5)),
            _make_event("C1", "camApprove", datetime(2024, 1, 1)),
        ]
        result = validator.validate(events)

        assert "C1" not in result.valid_contracts
        assert len(result.excluded_contracts) == 1
        assert result.excluded_contracts[0][0] == "C1"

    def test_equal_timestamps_excluded(self, validator):
        """Equal timestamps for consecutive stages violate strict ordering."""
        ts = datetime(2024, 1, 1)
        events = [
            _make_event("C1", "camVerify", ts),
            _make_event("C1", "camApprove", ts),
        ]
        result = validator.validate(events)

        assert "C1" not in result.valid_contracts
        assert len(result.excluded_contracts) == 1

    def test_violation_in_middle_of_sequence(self, validator):
        """A violation between accountingVerify and accountingApprove excludes."""
        events = [
            _make_event("C1", "camVerify", datetime(2024, 1, 1)),
            _make_event("C1", "camApprove", datetime(2024, 1, 2)),
            _make_event("C1", "accountingVerify", datetime(2024, 1, 10)),
            _make_event("C1", "accountingApprove", datetime(2024, 1, 3)),
            _make_event("C1", "financeApprove", datetime(2024, 1, 11)),
            _make_event("C1", "approve", datetime(2024, 1, 12)),
        ]
        result = validator.validate(events)

        assert "C1" not in result.valid_contracts
        assert len(result.excluded_contracts) == 1

    def test_mixed_valid_and_invalid_contracts(self, validator):
        """One valid and one invalid contract are separated correctly."""
        events = [
            # C1: valid
            _make_event("C1", "camVerify", datetime(2024, 1, 1)),
            _make_event("C1", "camApprove", datetime(2024, 1, 2)),
            # C2: invalid (reversed)
            _make_event("C2", "camVerify", datetime(2024, 1, 5)),
            _make_event("C2", "camApprove", datetime(2024, 1, 1)),
        ]
        result = validator.validate(events)

        assert "C1" in result.valid_contracts
        assert "C2" not in result.valid_contracts
        assert len(result.excluded_contracts) == 1
        assert result.excluded_contracts[0][0] == "C2"

    def test_violation_reason_contains_stage_names(self, validator):
        """The exclusion reason mentions the violating stages."""
        events = [
            _make_event("C1", "financeApprove", datetime(2024, 1, 5)),
            _make_event("C1", "approve", datetime(2024, 1, 1)),
        ]
        result = validator.validate(events)

        reason = result.excluded_contracts[0][1]
        assert "approve" in reason
        assert "financeApprove" in reason


class TestValidateEmptyInput:
    """Edge case: empty event list."""

    def test_empty_events_returns_empty_result(self, validator):
        result = validator.validate([])

        assert result.valid_contracts == {}
        assert result.excluded_contracts == []


class TestValidateMetricsAndLogging:
    """Metrics and logging are emitted correctly."""

    def test_emits_all_three_metrics(self, validator, metrics):
        """RecordsProcessed, RecordsExcluded, and ProcessingDuration are emitted."""
        events = [
            _make_event("C1", "camVerify", datetime(2024, 1, 1)),
            _make_event("C1", "camApprove", datetime(2024, 1, 2)),
        ]
        validator.validate(events)

        metric_names = [call.args[0] for call in metrics.emit.call_args_list]
        assert "RecordsProcessed" in metric_names
        assert "RecordsExcluded" in metric_names
        assert "ProcessingDuration" in metric_names

    def test_records_processed_count_matches_valid_events(self, validator, metrics):
        """RecordsProcessed value equals the number of valid events."""
        events = [
            _make_event("C1", "camVerify", datetime(2024, 1, 1)),
            _make_event("C1", "camApprove", datetime(2024, 1, 2)),
        ]
        validator.validate(events)

        processed_call = next(
            c for c in metrics.emit.call_args_list if c.args[0] == "RecordsProcessed"
        )
        assert processed_call.args[1] == 2.0

    def test_records_excluded_count_matches(self, validator, metrics):
        """RecordsExcluded value equals the number of excluded contracts."""
        events = [
            _make_event("C1", "camVerify", datetime(2024, 1, 5)),
            _make_event("C1", "camApprove", datetime(2024, 1, 1)),
            _make_event("C2", "camVerify", datetime(2024, 1, 5)),
            _make_event("C2", "camApprove", datetime(2024, 1, 1)),
        ]
        validator.validate(events)

        excluded_call = next(
            c for c in metrics.emit.call_args_list if c.args[0] == "RecordsExcluded"
        )
        assert excluded_call.args[1] == 2.0

    def test_logs_excluded_contracts(self, validator, logger):
        """Excluded contracts are logged with warning level."""
        events = [
            _make_event("C1", "camVerify", datetime(2024, 1, 5)),
            _make_event("C1", "camApprove", datetime(2024, 1, 1)),
        ]
        validator.validate(events)

        logger.warning.assert_called()
        call_kwargs = logger.warning.call_args
        assert call_kwargs.kwargs["contract_id"] == "C1"

    def test_logs_validation_completed(self, validator, logger):
        """An info log is emitted when validation completes."""
        validator.validate([])

        log_events = [call.args[0] for call in logger.info.call_args_list]
        assert "validation_completed" in log_events

    def test_processing_duration_unit_is_milliseconds(self, validator, metrics):
        """ProcessingDuration metric uses Milliseconds unit."""
        validator.validate([])

        duration_call = next(
            c for c in metrics.emit.call_args_list if c.args[0] == "ProcessingDuration"
        )
        assert duration_call.kwargs.get("unit") == "Milliseconds" or (
            len(duration_call.args) > 2 and duration_call.args[2] == "Milliseconds"
        )
