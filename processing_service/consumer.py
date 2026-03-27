"""Kafka consumer with sticky assignment, sequential processing,
sequence gap detection, and dead-letter routing.

Consumes from a Kafka topic, deserializes each record via
``WorkflowSerializer``, detects sequence number gaps per
``contract_id``, and routes failures to a dead-letter topic.
"""

from __future__ import annotations

import json
import time
import traceback
from typing import Callable

import structlog
from kafka import KafkaConsumer, KafkaProducer

from models.domain import ApprovalWorkflowSummary
from processing_service.serializer import WorkflowSerializer
from shared.metrics import CloudWatchMetrics

_MAX_RETRIES = 3


class StreamingConsumer:
    """Consumes from Kafka with sticky assignment, sequential processing,
    sequence gap detection, and dead-letter routing.

    Args:
        consumer: A ``kafka.KafkaConsumer`` instance (should be
            configured with sticky partition assignment).
        dlq_producer: A ``kafka.KafkaProducer`` for the dead-letter topic.
        serializer: ``WorkflowSerializer`` for JSON deserialization.
        record_handler: Callable that processes an
            ``ApprovalWorkflowSummary`` (e.g. ``RedshiftLoader.load_batch``).
        logger: A structlog ``BoundLogger`` for structured logging.
        metrics: ``CloudWatchMetrics`` instance for EMF metric emission.
        dlq_topic: Dead-letter topic name (default ``"tram-pipeline-dlq"``).
    """

    def __init__(
        self,
        consumer: KafkaConsumer,
        dlq_producer: KafkaProducer,
        serializer: WorkflowSerializer,
        record_handler: Callable[[ApprovalWorkflowSummary], None],
        logger: structlog.BoundLogger,
        metrics: CloudWatchMetrics,
        dlq_topic: str = "tram-pipeline-dlq",
    ) -> None:
        self.consumer = consumer
        self.dlq_producer = dlq_producer
        self.serializer = serializer
        self.record_handler = record_handler
        self.log = logger
        self.metrics = metrics
        self.dlq_topic = dlq_topic
        self._last_sequence: dict[str, int] = {}

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def consume_loop(self) -> None:
        """Process records per-partition sequentially.

        For each polled message:
        1. Attempt JSON deserialization — route malformed JSON to DLQ.
        2. Check for sequence number gaps per ``contract_id``.
        3. Call ``record_handler`` — retry up to 3 times on failure,
           then route to DLQ.
        4. Commit offset after each successfully processed record.

        Emits ``DeadLetterRouted`` and ``SequenceGapsDetected`` metrics.
        """
        for message in self.consumer:
            self.log.info(
                "kafka_record_received",
                partition=message.partition,
                offset=message.offset,
                topic=message.topic,
            )

            # --- Deserialize ---
            raw_value = message.value
            try:
                json_str = (
                    raw_value.decode("utf-8")
                    if isinstance(raw_value, (bytes, bytearray))
                    else raw_value
                )
                summary = self.serializer.deserialize(json_str)
            except Exception as exc:
                self.log.error(
                    "deserialization_failed",
                    partition=message.partition,
                    offset=message.offset,
                    raw_message=repr(raw_value),
                    error=str(exc),
                )
                self._route_to_dlq(message, error=str(exc))
                self.consumer.commit()
                continue

            contract_id = summary.contract_id

            # --- Sequence gap detection ---
            self._check_sequence_gap(contract_id, summary.sequence_number)

            # --- Process with retries ---
            success = self._process_with_retries(summary, message)
            if not success:
                self._route_to_dlq(message, error="record_handler failed after 3 retries")

            # Commit offset after each record
            self.consumer.commit()

    def on_rebalance(self, revoked, assigned) -> None:
        """Commit offsets before releasing partitions.

        Intended to be used as a ``ConsumerRebalanceListener`` callback.
        Logs rebalance events with revoked/assigned partition lists.
        """
        self.log.info(
            "consumer_rebalance",
            revoked=[str(tp) for tp in revoked],
            assigned=[str(tp) for tp in assigned],
        )
        if revoked:
            self.consumer.commit()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _check_sequence_gap(self, contract_id: str, sequence_number: int) -> None:
        """Detect and log sequence number gaps for a given contract_id."""
        last = self._last_sequence.get(contract_id)
        if last is not None and sequence_number != last + 1:
            gap = sequence_number - last
            self.log.warning(
                "sequence_gap_detected",
                contract_id=contract_id,
                expected_sequence=last + 1,
                actual_sequence=sequence_number,
                gap=gap,
            )
            self.metrics.emit(
                "SequenceGapsDetected",
                1,
                unit="Count",
                dimensions={"ContractId": contract_id},
            )
        self._last_sequence[contract_id] = sequence_number

    def _process_with_retries(self, summary: ApprovalWorkflowSummary, message) -> bool:
        """Call ``record_handler`` with up to ``_MAX_RETRIES`` attempts.

        Returns ``True`` if processing succeeded, ``False`` otherwise.
        """
        last_error: Exception | None = None
        for attempt in range(1, _MAX_RETRIES + 1):
            try:
                start = time.time()
                self.record_handler(summary)
                processing_duration_ms = (time.time() - start) * 1000
                self.log.info(
                    "record_processed",
                    contract_id=summary.contract_id,
                    partition=message.partition,
                    offset=message.offset,
                    processing_duration_ms=round(processing_duration_ms, 2),
                )
                return True
            except Exception as exc:
                last_error = exc
                self.log.warning(
                    "record_handler_retry",
                    contract_id=summary.contract_id,
                    attempt=attempt,
                    max_retries=_MAX_RETRIES,
                    error=str(exc),
                )
        # Exhausted retries
        self.log.error(
            "record_handler_failed",
            contract_id=summary.contract_id,
            partition=message.partition,
            offset=message.offset,
            error=str(last_error),
        )
        return False

    def _route_to_dlq(self, message, *, error: str) -> None:
        """Send a failed record to the dead-letter topic.

        Includes the original partition key, offset, and error details
        in the DLQ message headers/value.
        """
        raw_value = message.value
        key = message.key

        dlq_payload = {
            "original_topic": message.topic,
            "original_partition": message.partition,
            "original_offset": message.offset,
            "error": error,
            "raw_value": raw_value.decode("utf-8", errors="replace")
            if isinstance(raw_value, (bytes, bytearray))
            else str(raw_value),
        }

        self.dlq_producer.send(
            self.dlq_topic,
            key=key,
            value=json.dumps(dlq_payload).encode("utf-8"),
        )

        self.log.error(
            "dead_letter_routed",
            dlq_topic=self.dlq_topic,
            original_partition=message.partition,
            original_offset=message.offset,
            error=error,
        )

        self.metrics.emit(
            "DeadLetterRouted",
            1,
            unit="Count",
        )
