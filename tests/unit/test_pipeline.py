"""Unit tests for the pipeline orchestrator."""

import pytest
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock

from models.domain import ApprovalWorkflowSummary, ContractEvent, Licence
from processing_service.pipeline import PipelineOrchestrator, PipelineResult
from processing_service.joiner import ContractLicenceJoiner
from processing_service.oltp_writer import OLTPWriter
from processing_service.publisher import StreamingPublisher
from processing_service.validator import TemporalOrderValidator
from shared.logging import get_logger
from shared.metrics import CloudWatchMetrics


@pytest.fixture
def logger():
    return get_logger("test")


@pytest.fixture
def metrics():
    return CloudWatchMetrics(
        namespace="TRAMPipeline/Test", service="test"
    )


@pytest.fixture
def validator(logger, metrics):
    return TemporalOrderValidator(logger=logger, metrics=metrics)


@pytest.fixture
def joiner(logger):
    return ContractLicenceJoiner(logger=logger)


@pytest.fixture
def mock_writer():
    writer = MagicMock(spec=OLTPWriter)
    writer.write_batch = AsyncMock()
    return writer


@pytest.fixture
def mock_publisher():
    pub = MagicMock(spec=StreamingPublisher)
    pub.publish = AsyncMock()
    return pub


def _event(cid, action, ts_str):
    return ContractEvent(
        contract_id=cid,
        timestamp=datetime.fromisoformat(ts_str),
        username="user1",
        contract_action=action,
        geo="US",
    )


class TestPipelineOrchestrator:
    """Tests for the PipelineOrchestrator."""

    @pytest.mark.asyncio
    async def test_empty_input(self, validator, joiner, mock_writer, logger, metrics):
        """Pipeline handles empty input gracefully."""
        orch = PipelineOrchestrator(
            validator=validator, joiner=joiner, writer=mock_writer,
            logger=logger, metrics=metrics,
        )
        result = await orch.run([], [])
        assert result.valid_contracts == 0
        assert result.summaries_written == 0
        mock_writer.write_batch.assert_not_called()

    @pytest.mark.asyncio
    async def test_valid_events_written(self, validator, joiner, mock_writer, logger, metrics):
        """Pipeline writes valid events to OLTP."""
        events = [
            _event("C-1", "camVerify", "2024-01-01T10:00:00"),
            _event("C-1", "camApprove", "2024-01-01T11:00:00"),
        ]
        licences = [Licence(contract_id="C-1", contract_revision=3)]

        orch = PipelineOrchestrator(
            validator=validator, joiner=joiner, writer=mock_writer,
            logger=logger, metrics=metrics,
        )
        result = await orch.run(events, licences)
        assert result.valid_contracts == 1
        assert result.summaries_written == 1
        mock_writer.write_batch.assert_called_once()

    @pytest.mark.asyncio
    async def test_publish_to_kafka(self, validator, joiner, mock_writer, mock_publisher, logger, metrics):
        """Pipeline publishes summaries to Kafka when publisher is provided."""
        events = [_event("C-1", "camVerify", "2024-01-01T10:00:00")]
        orch = PipelineOrchestrator(
            validator=validator, joiner=joiner, writer=mock_writer,
            publisher=mock_publisher, logger=logger, metrics=metrics,
        )
        result = await orch.run(events, [])
        assert result.summaries_published == 1
        mock_publisher.publish.assert_called_once()

    @pytest.mark.asyncio
    async def test_excluded_contracts(self, validator, joiner, mock_writer, logger, metrics):
        """Pipeline excludes contracts with invalid temporal ordering."""
        events = [
            _event("C-2", "camVerify", "2024-01-01T12:00:00"),
            _event("C-2", "camApprove", "2024-01-01T10:00:00"),  # before camVerify
        ]
        orch = PipelineOrchestrator(
            validator=validator, joiner=joiner, writer=mock_writer,
            logger=logger, metrics=metrics,
        )
        result = await orch.run(events, [])
        assert result.valid_contracts == 0
        assert result.excluded_contracts == 1
        assert result.summaries_written == 0

    @pytest.mark.asyncio
    async def test_oltp_write_failure_captured(self, validator, joiner, logger, metrics):
        """Pipeline captures OLTP write failures in errors list."""
        writer = MagicMock(spec=OLTPWriter)
        writer.write_batch = AsyncMock(side_effect=RuntimeError("db down"))

        events = [_event("C-1", "camVerify", "2024-01-01T10:00:00")]
        orch = PipelineOrchestrator(
            validator=validator, joiner=joiner, writer=writer,
            logger=logger, metrics=metrics,
        )
        result = await orch.run(events, [])
        assert result.summaries_written == 0
        assert len(result.errors) == 1
        assert "OLTP write failed" in result.errors[0]
