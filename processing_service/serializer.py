"""JSON serialization/deserialization for ApprovalWorkflowSummary."""

import json
from datetime import datetime
from typing import Any

from models.domain import ApprovalWorkflowSummary

# Fields on ApprovalWorkflowSummary that hold datetime values
_DATETIME_FIELDS = [
    "cam_verify_timestamp",
    "cam_approve_timestamp",
    "accounting_verify_timestamp",
    "accounting_approve_timestamp",
    "finance_approve_timestamp",
    "approve_timestamp",
]


class WorkflowSerializer:
    """JSON serialization/deserialization for ApprovalWorkflowSummary."""

    def serialize(self, summary: ApprovalWorkflowSummary) -> str:
        """Convert an ApprovalWorkflowSummary to a JSON string.

        Datetime fields are serialized to ISO 8601 format strings.
        None values are preserved as JSON null.
        """
        data: dict[str, Any] = {}
        for field_name in summary.__dataclass_fields__:
            value = getattr(summary, field_name)
            if isinstance(value, datetime):
                data[field_name] = value.isoformat()
            else:
                data[field_name] = value
        return json.dumps(data)

    def deserialize(self, json_str: str) -> ApprovalWorkflowSummary:
        """Parse a JSON string back to an ApprovalWorkflowSummary.

        Raises ValueError on malformed JSON input.
        Raises ValueError if required fields are missing.
        """
        try:
            data = json.loads(json_str)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Malformed JSON: {exc}") from exc

        if not isinstance(data, dict):
            raise ValueError("JSON must be an object")

        # Parse datetime fields from ISO format strings
        for field_name in _DATETIME_FIELDS:
            value = data.get(field_name)
            if value is not None:
                try:
                    data[field_name] = datetime.fromisoformat(value)
                except (TypeError, ValueError) as exc:
                    raise ValueError(
                        f"Invalid datetime for '{field_name}': {exc}"
                    ) from exc

        try:
            return ApprovalWorkflowSummary(**data)
        except TypeError as exc:
            raise ValueError(f"Missing or invalid fields: {exc}") from exc
