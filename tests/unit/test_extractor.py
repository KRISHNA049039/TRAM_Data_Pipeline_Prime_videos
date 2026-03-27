"""Unit tests for ingestion_service.extractor.ContractEventExtractor."""

import asyncio
from datetime import datetime
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from ingestion_service.extractor import ContractEventExtractor
from models.orm import Base, ContractEventRow, LicenceRow
from shared.metrics import CloudWatchMetrics


@pytest.fixture()
def db_session():
    """Create an in-memory SQLite database with the ORM schema."""
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    yield session
    session.close()


@pytest.fixture()
def logger():
    return MagicMock()


@pytest.fixture()
def metrics():
    return MagicMock(spec=CloudWatchMetrics)


@pytest.fixture()
def extractor(db_session, logger, metrics):
    return ContractEventExtractor(session=db_session, logger=logger, metrics=metrics)


# ── extract_contract_events ──────────────────────────────────────────


class TestExtractContractEvents:
    """Tests for ContractEventExtractor.extract_contract_events."""

    def test_filters_to_valid_stages_only(self, db_session, extractor):
        """Only rows with valid approval stages are returned."""
        db_session.add_all(
            [
                ContractEventRow(
                    contract_id="C1",
                    contract_action="camVerify",
                    timestamp=datetime(2024, 1, 1),
                    username="alice",
                    geo="US",
                ),
                ContractEventRow(
                    contract_id="C1",
                    contract_action="invalidAction",
                    timestamp=datetime(2024, 1, 2),
                    username="bob",
                    geo="US",
                ),
            ]
        )
        db_session.commit()

        events = asyncio.get_event_loop().run_until_complete(
            extractor.extract_contract_events("US", "req-1")
        )

        assert len(events) == 1
        assert events[0].contract_action == "camVerify"

    def test_returns_all_valid_stages_for_contract(self, db_session, extractor):
        """All six valid stages for a contract are returned."""
        stages = [
            "camVerify", "camApprove", "accountingVerify",
            "accountingApprove", "financeApprove", "approve",
        ]
        for i, stage in enumerate(stages):
            db_session.add(
                ContractEventRow(
                    contract_id="C1",
                    contract_action=stage,
                    timestamp=datetime(2024, 1, i + 1),
                    username=f"user{i}",
                    geo="US",
                )
            )
        db_session.commit()

        events = asyncio.get_event_loop().run_until_complete(
            extractor.extract_contract_events("US", "req-2")
        )

        assert len(events) == 6
        returned_actions = {e.contract_action for e in events}
        assert returned_actions == set(stages)

    def test_tags_records_with_geo(self, db_session, extractor):
        """Each returned event has the geo passed to the method, not the source geo."""
        db_session.add(
            ContractEventRow(
                contract_id="C1",
                contract_action="approve",
                timestamp=datetime(2024, 3, 1),
                username="carol",
                geo="JP",
            )
        )
        db_session.commit()

        events = asyncio.get_event_loop().run_until_complete(
            extractor.extract_contract_events("EU", "req-3")
        )

        assert len(events) == 1
        assert events[0].geo == "EU"

    def test_emits_records_extracted_and_duration_metrics(
        self, db_session, extractor, metrics
    ):
        """RecordsExtracted and ExtractionDuration metrics are emitted."""
        db_session.add(
            ContractEventRow(
                contract_id="C1",
                contract_action="camApprove",
                timestamp=datetime(2024, 2, 1),
                username="dave",
                geo="US",
            )
        )
        db_session.commit()

        asyncio.get_event_loop().run_until_complete(
            extractor.extract_contract_events("US", "req-4")
        )

        metric_names = [call.args[0] for call in metrics.emit.call_args_list]
        assert "RecordsExtracted" in metric_names
        assert "ExtractionDuration" in metric_names

    def test_logs_start_and_complete(self, db_session, extractor, logger):
        """Logs extraction_started and extraction_completed events."""
        asyncio.get_event_loop().run_until_complete(
            extractor.extract_contract_events("US", "req-5")
        )

        log_events = [call.args[0] for call in logger.info.call_args_list]
        assert "extraction_started" in log_events
        assert "extraction_completed" in log_events

    def test_empty_table_returns_empty_list(self, db_session, extractor):
        """No rows in source table yields an empty list."""
        events = asyncio.get_event_loop().run_until_complete(
            extractor.extract_contract_events("US", "req-6")
        )
        assert events == []

    def test_multiple_contracts_returned(self, db_session, extractor):
        """Events from multiple contracts are all returned."""
        db_session.add_all(
            [
                ContractEventRow(
                    contract_id="C1",
                    contract_action="camVerify",
                    timestamp=datetime(2024, 1, 1),
                    username="alice",
                    geo="US",
                ),
                ContractEventRow(
                    contract_id="C2",
                    contract_action="camVerify",
                    timestamp=datetime(2024, 1, 2),
                    username="bob",
                    geo="US",
                ),
            ]
        )
        db_session.commit()

        events = asyncio.get_event_loop().run_until_complete(
            extractor.extract_contract_events("US", "req-7")
        )

        assert len(events) == 2
        contract_ids = {e.contract_id for e in events}
        assert contract_ids == {"C1", "C2"}


# ── extract_licences ─────────────────────────────────────────────────


class TestExtractLicences:
    """Tests for ContractEventExtractor.extract_licences."""

    def test_returns_single_licence(self, db_session, extractor):
        """A single licence row is returned correctly."""
        db_session.add(LicenceRow(contract_id="C1", contract_revision=3))
        db_session.commit()

        licences = asyncio.get_event_loop().run_until_complete(
            extractor.extract_licences("US", "req-10")
        )

        assert len(licences) == 1
        assert licences[0].contract_id == "C1"
        assert licences[0].contract_revision == 3

    def test_multiple_contracts_returned(self, db_session, extractor):
        """Licences from multiple contracts are all returned."""
        db_session.add_all(
            [
                LicenceRow(contract_id="C1", contract_revision=2),
                LicenceRow(contract_id="C2", contract_revision=5),
            ]
        )
        db_session.commit()

        licences = asyncio.get_event_loop().run_until_complete(
            extractor.extract_licences("EU", "req-11")
        )

        assert len(licences) == 2
        by_id = {lic.contract_id: lic for lic in licences}
        assert by_id["C1"].contract_revision == 2
        assert by_id["C2"].contract_revision == 5

    def test_emits_records_extracted_and_duration_metrics(
        self, db_session, extractor, metrics
    ):
        """RecordsExtracted and ExtractionDuration metrics are emitted."""
        db_session.add(LicenceRow(contract_id="C1", contract_revision=1))
        db_session.commit()

        asyncio.get_event_loop().run_until_complete(
            extractor.extract_licences("US", "req-12")
        )

        metric_names = [call.args[0] for call in metrics.emit.call_args_list]
        assert "RecordsExtracted" in metric_names
        assert "ExtractionDuration" in metric_names

    def test_logs_start_and_complete(self, db_session, extractor, logger):
        """Logs extraction_started and extraction_completed events."""
        asyncio.get_event_loop().run_until_complete(
            extractor.extract_licences("US", "req-13")
        )

        log_events = [call.args[0] for call in logger.info.call_args_list]
        assert "extraction_started" in log_events
        assert "extraction_completed" in log_events

    def test_empty_table_returns_empty_list(self, db_session, extractor):
        """No rows in source table yields an empty list."""
        licences = asyncio.get_event_loop().run_until_complete(
            extractor.extract_licences("US", "req-14")
        )
        assert licences == []
