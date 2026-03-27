"""Contract event and licence extraction from TRAM source tables.

Reads from TRAM source tables via SQLAlchemy, filters to valid approval
stages, deduplicates, and emits CloudWatch EMF metrics.
"""

import time

import structlog
from sqlalchemy import func
from sqlalchemy.orm import Session

from models.domain import VALID_APPROVAL_STAGES, ContractEvent, Licence
from models.orm import ContractEventRow, LicenceRow
from shared.metrics import CloudWatchMetrics
from shared.retry import with_retry


class ContractEventExtractor:
    """Extracts and deduplicates contract events and licences from TRAM sources.

    Args:
        session: SQLAlchemy session connected to the TRAM source database.
        logger: A structlog BoundLogger for structured logging.
        metrics: CloudWatchMetrics instance for EMF metric emission.
    """

    def __init__(
        self,
        session: Session,
        logger: structlog.BoundLogger,
        metrics: CloudWatchMetrics,
    ) -> None:
        self.session = session
        self.log = logger
        self.metrics = metrics

    @with_retry(max_retries=3)
    async def extract_contract_events(
        self, geo: str, request_id: str
    ) -> list[ContractEvent]:
        """Extract contract events from the TRAM source table.

        Reads from ``dv_tram_contract_events_prod_v2``, filters to the six
        valid approval stages, deduplicates by ``(contract_id, contract_action)``
        keeping the latest timestamp, and tags each record with *geo*.

        Emits ``RecordsExtracted`` and ``ExtractionDuration`` metrics via EMF.

        Args:
            geo: Geographic region identifier to tag extracted records.
            request_id: Correlation ID for structured logging.

        Returns:
            Deduplicated list of :class:`ContractEvent` instances.
        """
        self.log.info(
            "extraction_started",
            geo=geo,
            request_id=request_id,
            source_table="dv_tram_contract_events_prod_v2",
        )
        start = time.monotonic()

        # Query: filter to valid stages, then pick latest timestamp per
        # (contract_id, contract_action) using a window function.
        latest_ts = (
            self.session.query(
                ContractEventRow.contract_id,
                ContractEventRow.contract_action,
                func.max(ContractEventRow.timestamp).label("max_ts"),
            )
            .filter(ContractEventRow.contract_action.in_(VALID_APPROVAL_STAGES))
            .group_by(
                ContractEventRow.contract_id,
                ContractEventRow.contract_action,
            )
            .subquery()
        )

        rows = (
            self.session.query(ContractEventRow)
            .join(
                latest_ts,
                (ContractEventRow.contract_id == latest_ts.c.contract_id)
                & (ContractEventRow.contract_action == latest_ts.c.contract_action)
                & (ContractEventRow.timestamp == latest_ts.c.max_ts),
            )
            .all()
        )

        events = [
            ContractEvent(
                contract_id=row.contract_id,
                timestamp=row.timestamp,
                username=row.username,
                contract_action=row.contract_action,
                geo=geo,
            )
            for row in rows
        ]

        duration_ms = (time.monotonic() - start) * 1000

        self.log.info(
            "extraction_completed",
            geo=geo,
            request_id=request_id,
            source_table="dv_tram_contract_events_prod_v2",
            records_extracted=len(events),
            duration_ms=round(duration_ms, 2),
        )

        self.metrics.emit(
            "RecordsExtracted",
            float(len(events)),
            unit="Count",
            dimensions={"Geo": geo, "Operation": "extract_contracts"},
        )
        self.metrics.emit(
            "ExtractionDuration",
            round(duration_ms, 2),
            unit="Milliseconds",
            dimensions={"Geo": geo, "Operation": "extract_contracts"},
        )

        return events

    @with_retry(max_retries=3)
    async def extract_licences(
        self, geo: str, request_id: str
    ) -> list[Licence]:
        """Extract licence records from the TRAM source table.

        Reads from ``dv-tram-licences-prod-v2``, deduplicates by
        ``contract_id`` keeping the latest ``contract_revision``.

        Emits ``RecordsExtracted`` and ``ExtractionDuration`` metrics via EMF.

        Args:
            geo: Geographic region identifier for metric dimensions.
            request_id: Correlation ID for structured logging.

        Returns:
            Deduplicated list of :class:`Licence` instances.
        """
        self.log.info(
            "extraction_started",
            geo=geo,
            request_id=request_id,
            source_table="dv-tram-licences-prod-v2",
        )
        start = time.monotonic()

        # Deduplicate by contract_id keeping the max contract_revision.
        latest_rev = (
            self.session.query(
                LicenceRow.contract_id,
                func.max(LicenceRow.contract_revision).label("max_rev"),
            )
            .group_by(LicenceRow.contract_id)
            .subquery()
        )

        rows = (
            self.session.query(LicenceRow)
            .join(
                latest_rev,
                (LicenceRow.contract_id == latest_rev.c.contract_id)
                & (LicenceRow.contract_revision == latest_rev.c.max_rev),
            )
            .all()
        )

        licences = [
            Licence(
                contract_id=row.contract_id,
                contract_revision=row.contract_revision,
            )
            for row in rows
        ]

        duration_ms = (time.monotonic() - start) * 1000

        self.log.info(
            "extraction_completed",
            geo=geo,
            request_id=request_id,
            source_table="dv-tram-licences-prod-v2",
            records_extracted=len(licences),
            duration_ms=round(duration_ms, 2),
        )

        self.metrics.emit(
            "RecordsExtracted",
            float(len(licences)),
            unit="Count",
            dimensions={"Geo": geo, "Operation": "extract_licences"},
        )
        self.metrics.emit(
            "ExtractionDuration",
            round(duration_ms, 2),
            unit="Milliseconds",
            dimensions={"Geo": geo, "Operation": "extract_licences"},
        )

        return licences
