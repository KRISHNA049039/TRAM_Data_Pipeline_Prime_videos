"""Unit tests for StreamingConsumer."""

import json
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

import pytest

from models.domain import ApprovalWorkflowSummary
from processing_service.consumer import StreamingConsumer
from processing_service.serializer import WorkflowSerializer
from shared.metrics import CloudWatchMetrics


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_summary(contract_id: str = "CTR-001", seq: int = 1) -> ApprovalWorkflowSummary:
    return ApprovalWorkflowSummary(
        contract_id=contract_id,
        contract_revision=1,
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
        sequence_number=seq,
    )


def _make_kafka_message(value: bytes, *, partition: int = 0, offset: int = 0,
                         topic: str = "tram-pipeline-events",
                         key: bytes = b"CTR-001"):
    """Return a lightweight object mimicking a kafka ConsumerRecord."""
    return SimpleNamespace(
        value=value,
        key=key,
        partition=partition,
        offset=offset,
        topic=topic,
    )


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def serializer():
    return WorkflowSerializer()


@pytest.fixture
def mock_consumer():
    return MagicMock()


@pytest.fixture
def mock_dlq_producer():
    return MagicMock()


@pytest.fixture
def mock_logger():
    return MagicMock()


@pytest.fixture
def mock_metrics():
    return MagicMock(spec=CloudWatchMetrics)


@pytest.fixture
def mock_handler():
    return MagicMock()


@pytest.fixture
def consumer(mock_consumer, mock_dlq_producer, serializer, mock_handler,
             mock_logger, mock_metrics):
    return StreamingConsumer(
        consumer=mock_consumer,
        dlq_producer=mock_dlq_producer,
        serializer=serializer,
        record_handler=mock_handler,
        logger=mock_logger,
        metrics=mock_metrics,
        dlq_topic="tram-pipeline-dlq",
    )


# ---------------------------------------------------------------------------
# consume_loop — happy path
# ---------------------------------------------------------------------------

class TestConsumeLoopHappyPath:
    def test_processes_valid_record(self, consumer, mock_consumer, mock_handler, serializer):
        summary = _make_summary()
        json_bytes = serializer.serialize(summary).encode("utf-8")
        msg = _make_kafka_message(json_bytes)
        mock_consumer.__iter__ = MagicMock(return_value=iter([msg]))

        consumer.consume_loop()

        mock_handler.assert_called_once()
        called_summary = mock_handler.call_args[0][0]
        assert called_summary.contract_id == "CTR-001"

    def test_commits_offset_after_each_record(self, consumer, mock_consumer, serializer):
        summary = _make_summary()
        json_bytes = serializer.serialize(summary).encode("utf-8")
        msgs = [_make_kafka_message(json_bytes, offset=i) for i in range(3)]
        mock_consumer.__iter__ = MagicMock(return_value=iter(msgs))

        consumer.consume_loop()

        assert mock_consumer.commit.call_count == 3

    def test_logs_received_record(self, consumer, mock_consumer, mock_logger, serializer):
        summary = _make_summary()
        json_bytes = serializer.serialize(summary).encode("utf-8")
        msg = _make_kafka_message(json_bytes, partition=5, offset=42)
        mock_consumer.__iter__ = MagicMock(return_value=iter([msg]))

        consumer.consume_loop()

        mock_logger.info.assert_any_call(
            "kafka_record_received",
            partition=5,
            offset=42,
            topic="tram-pipeline-events",
        )


# ---------------------------------------------------------------------------
# consume_loop — malformed JSON → DLQ
# ---------------------------------------------------------------------------

class TestConsumeLoopMalformedJson:
    def test_routes_malformed_json_to_dlq(self, consumer, mock_consumer,
                                           mock_dlq_producer, mock_handler):
        bad_msg = _make_kafka_message(b"not-valid-json{{{", key=b"BAD")
        mock_consumer.__iter__ = MagicMock(return_value=iter([bad_msg]))

        consumer.consume_loop()

        mock_handler.assert_not_called()
        mock_dlq_producer.send.assert_called_once()
        call_args = mock_dlq_producer.send.call_args
        assert call_args[0][0] == "tram-pipeline-dlq"
        assert call_args[1]["key"] == b"BAD"

    def test_dlq_payload_contains_error_details(self, consumer, mock_consumer,
                                                  mock_dlq_producer):
        bad_msg = _make_kafka_message(b"<<<garbage>>>", partition=3, offset=99)
        mock_consumer.__iter__ = MagicMock(return_value=iter([bad_msg]))

        consumer.consume_loop()

        payload = json.loads(mock_dlq_producer.send.call_args[1]["value"])
        assert payload["original_partition"] == 3
        assert payload["original_offset"] == 99
        assert "error" in payload
        assert "raw_value" in payload

    def test_emits_dead_letter_routed_metric(self, consumer, mock_consumer,
                                              mock_metrics):
        bad_msg = _make_kafka_message(b"bad")
        mock_consumer.__iter__ = MagicMock(return_value=iter([bad_msg]))

        consumer.consume_loop()

        mock_metrics.emit.assert_called_with(
            "DeadLetterRouted", 1, unit="Count",
        )

    def test_commits_offset_after_dlq_routing(self, consumer, mock_consumer):
        bad_msg = _make_kafka_message(b"bad")
        mock_consumer.__iter__ = MagicMock(return_value=iter([bad_msg]))

        consumer.consume_loop()

        mock_consumer.commit.assert_called_once()

    def test_logs_raw_message_on_deserialization_failure(self, consumer,
                                                          mock_consumer, mock_logger):
        bad_msg = _make_kafka_message(b"broken")
        mock_consumer.__iter__ = MagicMock(return_value=iter([bad_msg]))

        consumer.consume_loop()

        mock_logger.error.assert_any_call(
            "deserialization_failed",
            partition=bad_msg.partition,
            offset=bad_msg.offset,
            raw_message=repr(b"broken"),
            error=mock_logger.error.call_args_list[0][1]["error"],
        )


# ---------------------------------------------------------------------------
# consume_loop — handler failure after 3 retries → DLQ
# ---------------------------------------------------------------------------

class TestConsumeLoopHandlerFailure:
    def test_retries_handler_three_times(self, consumer, mock_consumer,
                                          mock_handler, serializer):
        summary = _make_summary()
        json_bytes = serializer.serialize(summary).encode("utf-8")
        msg = _make_kafka_message(json_bytes)
        mock_consumer.__iter__ = MagicMock(return_value=iter([msg]))
        mock_handler.side_effect = RuntimeError("boom")

        consumer.consume_loop()

        assert mock_handler.call_count == 3

    def test_routes_to_dlq_after_retries_exhausted(self, consumer, mock_consumer,
                                                     mock_handler, mock_dlq_producer,
                                                     serializer):
        summary = _make_summary()
        json_bytes = serializer.serialize(summary).encode("utf-8")
        msg = _make_kafka_message(json_bytes, key=b"CTR-001")
        mock_consumer.__iter__ = MagicMock(return_value=iter([msg]))
        mock_handler.side_effect = RuntimeError("boom")

        consumer.consume_loop()

        mock_dlq_producer.send.assert_called_once()
        payload = json.loads(mock_dlq_producer.send.call_args[1]["value"])
        assert "record_handler failed after 3 retries" in payload["error"]

    def test_emits_dead_letter_metric_on_handler_failure(self, consumer, mock_consumer,
                                                          mock_handler, mock_metrics,
                                                          serializer):
        summary = _make_summary()
        json_bytes = serializer.serialize(summary).encode("utf-8")
        msg = _make_kafka_message(json_bytes)
        mock_consumer.__iter__ = MagicMock(return_value=iter([msg]))
        mock_handler.side_effect = RuntimeError("boom")

        consumer.consume_loop()

        mock_metrics.emit.assert_called_with("DeadLetterRouted", 1, unit="Count")

    def test_does_not_route_to_dlq_on_success(self, consumer, mock_consumer,
                                                mock_handler, mock_dlq_producer,
                                                serializer):
        summary = _make_summary()
        json_bytes = serializer.serialize(summary).encode("utf-8")
        msg = _make_kafka_message(json_bytes)
        mock_consumer.__iter__ = MagicMock(return_value=iter([msg]))

        consumer.consume_loop()

        mock_dlq_producer.send.assert_not_called()

    def test_handler_succeeds_on_second_attempt(self, consumer, mock_consumer,
                                                  mock_handler, mock_dlq_producer,
                                                  serializer):
        summary = _make_summary()
        json_bytes = serializer.serialize(summary).encode("utf-8")
        msg = _make_kafka_message(json_bytes)
        mock_consumer.__iter__ = MagicMock(return_value=iter([msg]))
        mock_handler.side_effect = [RuntimeError("fail"), None]

        consumer.consume_loop()

        assert mock_handler.call_count == 2
        mock_dlq_producer.send.assert_not_called()


# ---------------------------------------------------------------------------
# Sequence gap detection
# ---------------------------------------------------------------------------

class TestSequenceGapDetection:
    def test_no_gap_when_sequential(self, consumer, mock_consumer, mock_metrics,
                                     serializer):
        msgs = []
        for seq in (1, 2, 3):
            s = _make_summary(contract_id="CTR-A", seq=seq)
            msgs.append(_make_kafka_message(
                serializer.serialize(s).encode("utf-8"),
                offset=seq,
            ))
        mock_consumer.__iter__ = MagicMock(return_value=iter(msgs))

        consumer.consume_loop()

        # No SequenceGapsDetected metric should be emitted
        for c in mock_metrics.emit.call_args_list:
            assert c[0][0] != "SequenceGapsDetected"

    def test_detects_gap_in_sequence(self, consumer, mock_consumer, mock_metrics,
                                      mock_logger, serializer):
        msgs = []
        for seq in (1, 3):  # gap: missing seq 2
            s = _make_summary(contract_id="CTR-A", seq=seq)
            msgs.append(_make_kafka_message(
                serializer.serialize(s).encode("utf-8"),
                offset=seq,
            ))
        mock_consumer.__iter__ = MagicMock(return_value=iter(msgs))

        consumer.consume_loop()

        mock_metrics.emit.assert_any_call(
            "SequenceGapsDetected", 1, unit="Count",
            dimensions={"ContractId": "CTR-A"},
        )
        mock_logger.warning.assert_any_call(
            "sequence_gap_detected",
            contract_id="CTR-A",
            expected_sequence=2,
            actual_sequence=3,
            gap=2,
        )

    def test_gaps_tracked_independently_per_contract(self, consumer, mock_consumer,
                                                       mock_metrics, serializer):
        s_a1 = _make_summary(contract_id="CTR-A", seq=1)
        s_b1 = _make_summary(contract_id="CTR-B", seq=1)
        s_a3 = _make_summary(contract_id="CTR-A", seq=3)  # gap for A
        s_b2 = _make_summary(contract_id="CTR-B", seq=2)  # no gap for B

        msgs = [
            _make_kafka_message(serializer.serialize(s_a1).encode("utf-8"), key=b"CTR-A"),
            _make_kafka_message(serializer.serialize(s_b1).encode("utf-8"), key=b"CTR-B"),
            _make_kafka_message(serializer.serialize(s_a3).encode("utf-8"), key=b"CTR-A"),
            _make_kafka_message(serializer.serialize(s_b2).encode("utf-8"), key=b"CTR-B"),
        ]
        mock_consumer.__iter__ = MagicMock(return_value=iter(msgs))

        consumer.consume_loop()

        gap_calls = [
            c for c in mock_metrics.emit.call_args_list
            if c[0][0] == "SequenceGapsDetected"
        ]
        assert len(gap_calls) == 1
        assert gap_calls[0][1]["dimensions"]["ContractId"] == "CTR-A"


# ---------------------------------------------------------------------------
# on_rebalance
# ---------------------------------------------------------------------------

class TestOnRebalance:
    def test_commits_offsets_on_revoked_partitions(self, consumer, mock_consumer):
        revoked = [SimpleNamespace(topic="t", partition=0)]
        assigned = [SimpleNamespace(topic="t", partition=1)]

        consumer.on_rebalance(revoked, assigned)

        mock_consumer.commit.assert_called_once()

    def test_does_not_commit_when_nothing_revoked(self, consumer, mock_consumer):
        consumer.on_rebalance(revoked=[], assigned=[SimpleNamespace(topic="t", partition=0)])

        mock_consumer.commit.assert_not_called()

    def test_logs_rebalance_event(self, consumer, mock_consumer, mock_logger):
        revoked = [SimpleNamespace(topic="t", partition=0)]
        assigned = [SimpleNamespace(topic="t", partition=1)]

        consumer.on_rebalance(revoked, assigned)

        mock_logger.info.assert_called_once()
        call_kwargs = mock_logger.info.call_args[1]
        assert "revoked" in call_kwargs
        assert "assigned" in call_kwargs


# ---------------------------------------------------------------------------
# Constructor
# ---------------------------------------------------------------------------

class TestConstructor:
    def test_default_dlq_topic(self, mock_consumer, mock_dlq_producer, serializer,
                                mock_handler, mock_logger, mock_metrics):
        c = StreamingConsumer(
            consumer=mock_consumer,
            dlq_producer=mock_dlq_producer,
            serializer=serializer,
            record_handler=mock_handler,
            logger=mock_logger,
            metrics=mock_metrics,
        )
        assert c.dlq_topic == "tram-pipeline-dlq"

    def test_custom_dlq_topic(self, mock_consumer, mock_dlq_producer, serializer,
                               mock_handler, mock_logger, mock_metrics):
        c = StreamingConsumer(
            consumer=mock_consumer,
            dlq_producer=mock_dlq_producer,
            serializer=serializer,
            record_handler=mock_handler,
            logger=mock_logger,
            metrics=mock_metrics,
            dlq_topic="custom-dlq",
        )
        assert c.dlq_topic == "custom-dlq"

    def test_empty_sequence_tracking(self, consumer):
        assert consumer._last_sequence == {}
