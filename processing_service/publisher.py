"""Kafka producer for publishing ApprovalWorkflowSummary records.

Publishes serialized JSON records to a Kafka topic with contract_id as
the partition key, monotonically increasing sequence numbers per
contract_id, idempotent producer semantics, and acks=all durability.
"""

import time

import structlog
from kafka import KafkaProducer

from models.domain import ApprovalWorkflowSummary
from processing_service.serializer import WorkflowSerializer
from shared.metrics import CloudWatchMetrics
from shared.retry import with_retry


class StreamingPublisher:
    """Publishes serialized records to Kafka with ordering guarantees.

    Args:
        producer: A ``kafka.KafkaProducer`` configured with idempotent
            writes and ``acks='all'``.
        topic: Kafka topic name to publish to.
        logger: A structlog ``BoundLogger`` for structured logging.
        metrics: ``CloudWatchMetrics`` instance for EMF metric emission.
        serializer: ``WorkflowSerializer`` for JSON serialization.
    """

    def __init__(
        self,
        producer: KafkaProducer,
        topic: str,
        logger: structlog.BoundLogger,
        metrics: CloudWatchMetrics,
        serializer: WorkflowSerializer,
    ) -> None:
        self.producer = producer
        self.topic = topic
        self.log = logger
        self.metrics = metrics
        self.serializer = serializer
        self._sequence_numbers: dict[str, int] = {}

    async def publish(self, summary: ApprovalWorkflowSummary) -> None:
        """Serialize and publish a summary record to Kafka.

        Assigns a monotonically increasing sequence number per
        ``contract_id``, serializes to JSON via ``WorkflowSerializer``,
        and publishes with ``contract_id`` as the partition key.

        Emits ``KafkaPublishLatency`` metric on success and
        ``KafkaPublishErrors`` metric on retry exhaustion.
        """
        try:
            await self._publish_with_retry(summary)
        except Exception:
            self.metrics.emit(
                "KafkaPublishErrors",
                1.0,
                unit="Count",
                dimensions={"ContractId": summary.contract_id},
            )
            raise

    @with_retry(max_retries=3)
    async def _publish_with_retry(self, summary: ApprovalWorkflowSummary) -> None:
        """Internal retry-decorated publish implementation."""
        contract_id = summary.contract_id

        # Assign monotonically increasing sequence number
        last_seq = self._sequence_numbers.get(contract_id, 0)
        new_seq = last_seq + 1
        self._sequence_numbers[contract_id] = new_seq
        summary.sequence_number = new_seq

        # Serialize to JSON bytes
        json_str = self.serializer.serialize(summary)
        json_bytes = json_str.encode("utf-8")

        start = time.monotonic()
        future = self.producer.send(
            self.topic,
            key=contract_id.encode("utf-8"),
            value=json_bytes,
        )
        record_metadata = future.get(timeout=10)
        elapsed_ms = (time.monotonic() - start) * 1000

        self.metrics.emit(
            "KafkaPublishLatency",
            elapsed_ms,
            unit="Milliseconds",
            dimensions={"ContractId": contract_id},
        )

        self.log.info(
            "kafka_publish_success",
            contract_id=contract_id,
            partition=record_metadata.partition,
            sequence_number=new_seq,
            topic=self.topic,
            processing_duration_ms=round(elapsed_ms, 2),
        )
