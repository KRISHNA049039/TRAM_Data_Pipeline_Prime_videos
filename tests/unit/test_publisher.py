"""Unit tests for StreamingPublisher."""

from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest

from models.domain import ApprovalWorkflowSummary
from processing_service.publisher import StreamingPublisher
from processing_service.serializer import WorkflowSerializer
from shared.metrics import CloudWatchMetrics


def _make_summary(contract_id: str = "CTR-001", seq: int = 0) -> ApprovalWorkflowSummary:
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


def _mock_record_metadata(partition: int = 0, offset: int = 0):
    metadata = MagicMock()
    metadata.partition = partition
    metadata.offset = offset
    return metadata


@pytest.fixture
def mock_producer():
    producer = MagicMock()
    future = MagicMock()
    future.get.return_value = _mock_record_metadata(partition=2, offset=10)
    producer.send.return_value = future
    return producer


@pytest.fixture
def mock_logger():
    return MagicMock()


@pytest.fixture
def mock_metrics():
    return MagicMock(spec=CloudWatchMetrics)


@pytest.fixture
def serializer():
    return WorkflowSerializer()


@pytest.fixture
def publisher(mock_producer, mock_logger, mock_metrics, serializer):
    return StreamingPublisher(
        producer=mock_producer,
        topic="tram-pipeline-events",
        logger=mock_logger,
        metrics=mock_metrics,
        serializer=serializer,
    )


class TestPublish:
    @pytest.mark.asyncio
    async def test_sends_to_correct_topic(self, publisher, mock_producer):
        summary = _make_summary()
        await publisher.publish(summary)
        mock_producer.send.assert_called_once()
        call_args = mock_producer.send.call_args
        assert call_args[0][0] == "tram-pipeline-events"

    @pytest.mark.asyncio
    async def test_uses_contract_id_as_partition_key(self, publisher, mock_producer):
        summary = _make_summary(contract_id="CTR-ABC")
        await publisher.publish(summary)
        call_args = mock_producer.send.call_args
        assert call_args[1]["key"] == b"CTR-ABC"

    @pytest.mark.asyncio
    async def test_serializes_summary_to_json_bytes(self, publisher, mock_producer, serializer):
        summary = _make_summary()
        await publisher.publish(summary)
        call_args = mock_producer.send.call_args
        value = call_args[1]["value"]
        assert isinstance(value, bytes)
        # Should be deserializable back
        restored = serializer.deserialize(value.decode("utf-8"))
        assert restored.contract_id == "CTR-001"

    @pytest.mark.asyncio
    async def test_assigns_monotonic_sequence_numbers(self, publisher):
        s1 = _make_summary(contract_id="CTR-001")
        s2 = _make_summary(contract_id="CTR-001")
        s3 = _make_summary(contract_id="CTR-001")

        await publisher.publish(s1)
        assert s1.sequence_number == 1

        await publisher.publish(s2)
        assert s2.sequence_number == 2

        await publisher.publish(s3)
        assert s3.sequence_number == 3

    @pytest.mark.asyncio
    async def test_sequence_numbers_independent_per_contract(self, publisher):
        a1 = _make_summary(contract_id="CTR-A")
        b1 = _make_summary(contract_id="CTR-B")
        a2 = _make_summary(contract_id="CTR-A")

        await publisher.publish(a1)
        await publisher.publish(b1)
        await publisher.publish(a2)

        assert a1.sequence_number == 1
        assert b1.sequence_number == 1
        assert a2.sequence_number == 2

    @pytest.mark.asyncio
    async def test_emits_kafka_publish_latency_metric(self, publisher, mock_metrics):
        summary = _make_summary()
        await publisher.publish(summary)
        mock_metrics.emit.assert_called_once()
        call_args = mock_metrics.emit.call_args
        assert call_args[0][0] == "KafkaPublishLatency"
        assert call_args[1]["unit"] == "Milliseconds"
        assert call_args[1]["dimensions"]["ContractId"] == "CTR-001"

    @pytest.mark.asyncio
    async def test_logs_publish_with_contract_id_and_partition(self, publisher, mock_logger):
        summary = _make_summary(contract_id="CTR-XYZ")
        await publisher.publish(summary)
        mock_logger.info.assert_called_once()
        call_kwargs = mock_logger.info.call_args[1]
        assert call_kwargs["contract_id"] == "CTR-XYZ"
        assert call_kwargs["partition"] == 2
        assert call_kwargs["sequence_number"] == 1

    @pytest.mark.asyncio
    async def test_waits_for_future_result(self, publisher, mock_producer):
        summary = _make_summary()
        await publisher.publish(summary)
        future = mock_producer.send.return_value
        future.get.assert_called_once_with(timeout=10)

    @pytest.mark.asyncio
    async def test_publish_propagates_send_error(self, publisher, mock_producer):
        """When producer.send().get() raises, publish should propagate."""
        future = MagicMock()
        future.get.side_effect = Exception("Kafka unavailable")
        mock_producer.send.return_value = future

        with pytest.raises(Exception, match="Kafka unavailable"):
            await publisher.publish(_make_summary())


class TestConstructor:
    def test_initializes_empty_sequence_numbers(self, publisher):
        assert publisher._sequence_numbers == {}

    def test_stores_topic(self, publisher):
        assert publisher.topic == "tram-pipeline-events"
