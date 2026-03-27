"""End-to-end pipeline orchestrator.

Wires the full Ingestion → Processing → Storage → Streaming → Warehouse
flow. Each stage delegates to the existing service components:

1. **Ingestion**: ``ContractEventExtractor`` extracts events and licences
2. **Validation**: ``TemporalOrderValidator`` enforces temporal ordering
3. **Join**: ``ContractLicenceJoiner`` left-joins events with licences
4. **OLTP Write**: ``OLTPWriter`` upserts summaries to PostgreSQL
5. **Publish**: ``StreamingPublisher`` publishes to Kafka
6. **Warehouse**: ``StreamingConsumer`` → ``RedshiftLoader`` loads to Redshift
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

import structlog

from models.domain import ApprovalWorkflowSummary, ContractEvent, Licence
from processing_service.joiner import ContractLicenceJoiner
from processing_service.oltp_writer import OLTPWriter
from processing_service.publisher import StreamingPublisher
from processing_service.validator import TemporalOrderValidator
from shared.metrics import CloudWatchMetrics


@dataclass
class PipelineResult:
    """Result of a full pipeline run."""

    valid_contracts: int = 0
    excluded_contracts: int = 0
    summaries_written: int = 0
    summaries_published: int = 0
    errors: list[str] = field(default_factory=list)


class PipelineOrchestrator:
    """Orchestrates the full processing pipeline.

    Accepts raw extracted events and licences, then runs validation,
    join, OLTP write, and Kafka publish in sequence. Each step uses
    the existing service components with their built-in retry and
    error handling.

    Args:
        validator: ``TemporalOrderValidator`` for temporal ordering checks.
        joiner: ``ContractLicenceJoiner`` for left-joining events with licences.
        writer: ``OLTPWriter`` for PostgreSQL upserts.
        publisher: Optional ``StreamingPublisher`` for Kafka publishing.
        logger: A structlog ``BoundLogger`` for structured logging.
        metrics: ``CloudWatchMetrics`` instance for EMF metric emission.
    """

    def __init__(
        self,
        validator: TemporalOrderValidator,
        joiner: ContractLicenceJoiner,
        writer: OLTPWriter,
        publisher: StreamingPublisher | None = None,
        logger: structlog.BoundLogger | None = None,
        metrics: CloudWatchMetrics | None = None,
    ) -> None:
        self.validator = validator
        self.joiner = joiner
        self.writer = writer
        self.publisher = publisher
        self.log = logger or structlog.get_logger()
        self.metrics = metrics

    async def run(
        self,
        events: list[ContractEvent],
        licences: list[Licence],
    ) -> PipelineResult:
        """Execute the full processing pipeline.

        Args:
            events: Extracted contract events from the ingestion service.
            licences: Extracted licence records from the ingestion service.

        Returns:
            A :class:`PipelineResult` summarising the pipeline run.
        """
        start = time.monotonic()
        result = PipelineResult()

        # 1. Validate temporal ordering
        validation = self.validator.validate(events)
        result.valid_contracts = len(validation.valid_contracts)
        result.excluded_contracts = len(validation.excluded_contracts)

        if not validation.valid_contracts:
            self.log.info("pipeline_no_valid_contracts")
            return result

        # 2. Join events with licences
        licence_map = {lic.contract_id: lic for lic in licences}
        summaries = self.joiner.join(validation.valid_contracts, licence_map)

        # 3. Write to PostgreSQL (OLTP)
        try:
            await self.writer.write_batch(summaries)
            result.summaries_written = len(summaries)
        except Exception as exc:
            result.errors.append(f"OLTP write failed: {exc}")
            self.log.error("pipeline_oltp_write_failed", error=str(exc))

        # 4. Publish to Kafka
        if self.publisher is not None:
            for summary in summaries:
                try:
                    await self.publisher.publish(summary)
                    result.summaries_published += 1
                except Exception as exc:
                    result.errors.append(
                        f"Kafka publish failed for {summary.contract_id}: {exc}"
                    )
                    self.log.error(
                        "pipeline_kafka_publish_failed",
                        contract_id=summary.contract_id,
                        error=str(exc),
                    )

        duration_ms = (time.monotonic() - start) * 1000
        self.log.info(
            "pipeline_completed",
            valid_contracts=result.valid_contracts,
            excluded_contracts=result.excluded_contracts,
            summaries_written=result.summaries_written,
            summaries_published=result.summaries_published,
            error_count=len(result.errors),
            processing_duration_ms=round(duration_ms, 2),
        )

        return result
