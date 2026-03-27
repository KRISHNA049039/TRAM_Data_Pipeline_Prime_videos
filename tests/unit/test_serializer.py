"""Unit tests for WorkflowSerializer."""

import json
from datetime import datetime

import pytest

from models.domain import ApprovalWorkflowSummary
from processing_service.serializer import WorkflowSerializer


@pytest.fixture
def serializer():
    return WorkflowSerializer()


@pytest.fixture
def full_summary():
    """A fully-populated ApprovalWorkflowSummary."""
    return ApprovalWorkflowSummary(
        contract_id="CTR-001",
        contract_revision=5,
        geo="US",
        cam_verify_username="alice",
        cam_verify_timestamp=datetime(2024, 1, 1, 10, 0, 0),
        cam_approve_username="bob",
        cam_approve_timestamp=datetime(2024, 1, 2, 11, 0, 0),
        accounting_verify_username="carol",
        accounting_verify_timestamp=datetime(2024, 1, 3, 12, 0, 0),
        accounting_approve_username="dave",
        accounting_approve_timestamp=datetime(2024, 1, 4, 13, 0, 0),
        finance_approve_username="eve",
        finance_approve_timestamp=datetime(2024, 1, 5, 14, 0, 0),
        approve_username="frank",
        approve_timestamp=datetime(2024, 1, 6, 15, 0, 0),
        sequence_number=42,
    )


@pytest.fixture
def sparse_summary():
    """A summary with null optional fields (no licence, partial stages)."""
    return ApprovalWorkflowSummary(
        contract_id="CTR-002",
        contract_revision=None,
        geo="EU",
        cam_verify_username="alice",
        cam_verify_timestamp=datetime(2024, 3, 1, 9, 0, 0),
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


class TestSerialize:
    def test_produces_valid_json(self, serializer, full_summary):
        result = serializer.serialize(full_summary)
        parsed = json.loads(result)
        assert isinstance(parsed, dict)

    def test_contains_all_fields(self, serializer, full_summary):
        result = serializer.serialize(full_summary)
        parsed = json.loads(result)
        assert parsed["contract_id"] == "CTR-001"
        assert parsed["contract_revision"] == 5
        assert parsed["geo"] == "US"
        assert parsed["sequence_number"] == 42

    def test_datetime_serialized_as_iso_string(self, serializer, full_summary):
        result = serializer.serialize(full_summary)
        parsed = json.loads(result)
        assert parsed["cam_verify_timestamp"] == "2024-01-01T10:00:00"
        assert parsed["approve_timestamp"] == "2024-01-06T15:00:00"

    def test_null_fields_preserved(self, serializer, sparse_summary):
        result = serializer.serialize(sparse_summary)
        parsed = json.loads(result)
        assert parsed["contract_revision"] is None
        assert parsed["cam_approve_username"] is None
        assert parsed["cam_approve_timestamp"] is None


class TestDeserialize:
    def test_round_trip_full(self, serializer, full_summary):
        json_str = serializer.serialize(full_summary)
        restored = serializer.deserialize(json_str)
        assert restored == full_summary

    def test_round_trip_sparse(self, serializer, sparse_summary):
        json_str = serializer.serialize(sparse_summary)
        restored = serializer.deserialize(json_str)
        assert restored == sparse_summary

    def test_raises_on_malformed_json(self, serializer):
        with pytest.raises(ValueError, match="Malformed JSON"):
            serializer.deserialize("{not valid json")

    def test_raises_on_non_object_json(self, serializer):
        with pytest.raises(ValueError, match="JSON must be an object"):
            serializer.deserialize('"just a string"')

    def test_raises_on_missing_fields(self, serializer):
        with pytest.raises(ValueError, match="Missing or invalid fields"):
            serializer.deserialize('{"contract_id": "CTR-001"}')

    def test_raises_on_invalid_datetime(self, serializer):
        data = {
            "contract_id": "CTR-001",
            "contract_revision": 1,
            "geo": "US",
            "cam_verify_username": "alice",
            "cam_verify_timestamp": "not-a-date",
            "cam_approve_username": None,
            "cam_approve_timestamp": None,
            "accounting_verify_username": None,
            "accounting_verify_timestamp": None,
            "accounting_approve_username": None,
            "accounting_approve_timestamp": None,
            "finance_approve_username": None,
            "finance_approve_timestamp": None,
            "approve_username": None,
            "approve_timestamp": None,
            "sequence_number": 1,
        }
        with pytest.raises(ValueError, match="Invalid datetime"):
            serializer.deserialize(json.dumps(data))

    def test_idempotent_serialize(self, serializer, full_summary):
        """serialize(deserialize(serialize(obj))) == serialize(obj)"""
        first = serializer.serialize(full_summary)
        restored = serializer.deserialize(first)
        second = serializer.serialize(restored)
        assert first == second
