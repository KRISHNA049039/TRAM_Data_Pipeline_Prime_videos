"""Unit tests for processing_service.joiner.ContractLicenceJoiner."""

from datetime import datetime
from unittest.mock import MagicMock

import pytest

from models.domain import ApprovalWorkflowSummary, ContractEvent, Licence
from processing_service.joiner import ContractLicenceJoiner


@pytest.fixture()
def logger():
    return MagicMock()


@pytest.fixture()
def joiner(logger):
    return ContractLicenceJoiner(logger=logger)


def _evt(contract_id, action, ts, username="user1", geo="US"):
    return ContractEvent(
        contract_id=contract_id,
        timestamp=ts,
        username=username,
        contract_action=action,
        geo=geo,
    )


class TestJoinBasic:
    """Core left-join behaviour."""

    def test_full_stages_with_licence(self, joiner):
        """All six stages joined with a matching licence."""
        events = {
            "C1": [
                _evt("C1", "camVerify", datetime(2024, 1, 1), "alice"),
                _evt("C1", "camApprove", datetime(2024, 1, 2), "bob"),
                _evt("C1", "accountingVerify", datetime(2024, 1, 3), "carol"),
                _evt("C1", "accountingApprove", datetime(2024, 1, 4), "dave"),
                _evt("C1", "financeApprove", datetime(2024, 1, 5), "eve"),
                _evt("C1", "approve", datetime(2024, 1, 6), "frank"),
            ]
        }
        licences = {"C1": Licence(contract_id="C1", contract_revision=42)}

        result = joiner.join(events, licences)

        assert len(result) == 1
        s = result[0]
        assert s.contract_id == "C1"
        assert s.contract_revision == 42
        assert s.geo == "US"
        assert s.cam_verify_username == "alice"
        assert s.cam_verify_timestamp == datetime(2024, 1, 1)
        assert s.cam_approve_username == "bob"
        assert s.accounting_verify_username == "carol"
        assert s.accounting_approve_username == "dave"
        assert s.finance_approve_username == "eve"
        assert s.approve_username == "frank"
        assert s.approve_timestamp == datetime(2024, 1, 6)
        assert s.sequence_number == 0

    def test_no_licence_match_gives_null_revision(self, joiner):
        """Contract with no matching licence has None contract_revision."""
        events = {
            "C1": [_evt("C1", "camVerify", datetime(2024, 1, 1), "alice")]
        }
        licences: dict[str, Licence] = {}

        result = joiner.join(events, licences)

        assert len(result) == 1
        assert result[0].contract_revision is None

    def test_partial_stages_fill_missing_with_none(self, joiner):
        """Only some stages present; missing stages have None fields."""
        events = {
            "C1": [
                _evt("C1", "camVerify", datetime(2024, 1, 1), "alice"),
                _evt("C1", "approve", datetime(2024, 1, 6), "frank"),
            ]
        }
        licences = {"C1": Licence(contract_id="C1", contract_revision=7)}

        result = joiner.join(events, licences)

        s = result[0]
        assert s.cam_verify_username == "alice"
        assert s.approve_username == "frank"
        # Missing stages are None
        assert s.cam_approve_username is None
        assert s.cam_approve_timestamp is None
        assert s.accounting_verify_username is None
        assert s.accounting_verify_timestamp is None
        assert s.accounting_approve_username is None
        assert s.accounting_approve_timestamp is None
        assert s.finance_approve_username is None
        assert s.finance_approve_timestamp is None


class TestJoinMultipleContracts:
    """Joining multiple contracts at once."""

    def test_multiple_contracts_mixed_licence_match(self, joiner):
        """Two contracts: one with licence, one without."""
        events = {
            "C1": [_evt("C1", "camVerify", datetime(2024, 1, 1), "alice")],
            "C2": [_evt("C2", "camVerify", datetime(2024, 2, 1), "bob", geo="EU")],
        }
        licences = {"C1": Licence(contract_id="C1", contract_revision=10)}

        result = joiner.join(events, licences)

        assert len(result) == 2
        by_id = {s.contract_id: s for s in result}
        assert by_id["C1"].contract_revision == 10
        assert by_id["C2"].contract_revision is None
        assert by_id["C2"].geo == "EU"


class TestJoinEmptyInput:
    """Edge case: empty inputs."""

    def test_empty_events_returns_empty(self, joiner):
        result = joiner.join({}, {})
        assert result == []

    def test_empty_events_with_licences_returns_empty(self, joiner):
        """Licences without matching events produce no output (left join)."""
        licences = {"C1": Licence(contract_id="C1", contract_revision=1)}
        result = joiner.join({}, licences)
        assert result == []


class TestJoinLogging:
    """Logging of join statistics."""

    def test_logs_matched_and_unmatched_counts(self, joiner, logger):
        events = {
            "C1": [_evt("C1", "camVerify", datetime(2024, 1, 1))],
            "C2": [_evt("C2", "camVerify", datetime(2024, 2, 1))],
        }
        licences = {"C1": Licence(contract_id="C1", contract_revision=5)}

        joiner.join(events, licences)

        logger.info.assert_called_once()
        call_kwargs = logger.info.call_args
        assert call_kwargs.args[0] == "join_completed"
        assert call_kwargs.kwargs["matched"] == 1
        assert call_kwargs.kwargs["unmatched"] == 1
        assert call_kwargs.kwargs["total"] == 2

    def test_all_matched_logging(self, joiner, logger):
        events = {"C1": [_evt("C1", "camVerify", datetime(2024, 1, 1))]}
        licences = {"C1": Licence(contract_id="C1", contract_revision=1)}

        joiner.join(events, licences)

        call_kwargs = logger.info.call_args
        assert call_kwargs.kwargs["matched"] == 1
        assert call_kwargs.kwargs["unmatched"] == 0

    def test_all_unmatched_logging(self, joiner, logger):
        events = {"C1": [_evt("C1", "camVerify", datetime(2024, 1, 1))]}

        joiner.join(events, {})

        call_kwargs = logger.info.call_args
        assert call_kwargs.kwargs["matched"] == 0
        assert call_kwargs.kwargs["unmatched"] == 1
