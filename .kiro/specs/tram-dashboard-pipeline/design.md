# Design Document: TRAM Dashboard Data Pipeline

## Overview

The TRAM Dashboard Data Pipeline is a batch-and-streaming data platform that extracts contract approval events and licence data from TRAM source tables, enforces temporal ordering of the six-stage approval workflow, joins the datasets, and delivers the enriched data to PostgreSQL (OLTP), Kafka/Kinesis (streaming), and Redshift (warehouse) for QuickSight dashboards and REST API consumption.

The system is composed of three FastAPI microservices:

1. **Ingestion Service** — batch-extracts contract events and licences from TRAM source tables
2. **Processing Service** — validates temporal ordering, joins datasets, serializes to JSON, publishes to Kafka, and loads to Redshift
3. **API Gateway** — exposes REST endpoints for querying approval workflow summaries

```mermaid
flowchart LR
    subgraph Sources
        CE[dv_tram_contract_events_prod_v2]
        LIC[dv-tram-licences-prod-v2]
    end

    subgraph Ingestion Service
        EXT[Batch Extractor]
    end

    subgraph Processing Service
        ORD[Temporal Ordering Validator]
        JOIN[Contract-Licence Joiner]
        SER[JSON Serializer]
        PUB[Kafka Producer]
    end

    subgraph Storage
        PG[(PostgreSQL OLTP)]
        KAFKA[[Kafka / Kinesis]]
        RS[(Redshift Warehouse)]
    end

    subgraph API Gateway
        REST[FastAPI REST]
    end

    subgraph BI
        QS[QuickSight Dashboard]
    end

    CE --> EXT
    LIC --> EXT
    EXT --> ORD
    ORD --> JOIN
    JOIN --> PG
    JOIN --> SER
    SER --> PUB
    PUB --> KAFKA
    KAFKA --> RS
    RS --> QS
    PG --> REST
```

## Architecture

### Service Decomposition

| Service | Responsibility | Port | Key Dependencies |
|---------|---------------|------|-----------------|
| Ingestion Service | Batch extraction from TRAM sources | 8001 | SQLAlchemy, TRAM DB |
| Processing Service | Validation, joining, streaming, warehouse loading | 8002 | SQLAlchemy, PostgreSQL, Kafka, Redshift |
| API Gateway | REST API for dashboard queries | 8003 | SQLAlchemy, PostgreSQL |

### Data Flow

1. **Extract**: Ingestion Service reads from `dv_tram_contract_events_prod_v2` and `dv-tram-licences-prod-v2`, filtering to valid approval stages and deduplicating.
2. **Validate**: Processing Service enforces temporal ordering across the six approval stages: `camVerify → camApprove → accountingVerify → accountingApprove → financeApprove → approve`.
3. **Join**: Processing Service left-joins contract events with the latest licence record on `contract_id`.
4. **Store**: Joined records are upserted into PostgreSQL normalized tables.
5. **Publish**: Serialized JSON records are published to Kafka, partitioned by `contract_id`.
6. **Load**: Kafka consumer loads records into Redshift with upsert semantics.
7. **Serve**: API Gateway queries PostgreSQL to serve REST endpoints.

### Kafka Configuration

- **Producer**: Idempotent with transactional ID, `acks=all`, monotonic sequence numbers per `contract_id`
- **Consumer**: Sticky partition assignment, sequential per-partition processing, offset commit before rebalance
- **Dead-letter topic**: Failed records after 3 retries routed with original partition key, offset, and error details
- **Retention**: Minimum 24 hours

### Retry Strategy

All retryable operations (source extraction, OLTP writes, Kafka publishes, Redshift loads) use:
- Max 3 retries
- Exponential backoff (1s, 2s, 4s)
- Structured error logging with context (contract_id, table name, timestamp)


## Components and Interfaces

### 1. Ingestion Service (`ingestion_service/`)

```python
# ingestion_service/extractor.py

class ContractEventExtractor:
    """Extracts and deduplicates contract events from TRAM source."""

    def __init__(self, logger: structlog.BoundLogger, metrics: CloudWatchMetrics):
        self.log = logger
        self.metrics = metrics

    def extract_contract_events(self, geo: str, request_id: str) -> list[ContractEvent]:
        """
        Read from dv_tram_contract_events_prod_v2, filter to valid
        approval stages, deduplicate by (contract_id, contract_action)
        keeping latest timestamp.
        Emits RecordsExtracted and ExtractionDuration metrics via EMF.
        Logs extraction start/complete with geo, record count, and duration.
        """
        ...

    def extract_licences(self, geo: str, request_id: str) -> list[Licence]:
        """
        Read from dv-tram-licences-prod-v2, deduplicate by contract_id
        keeping latest contract_revision.
        Emits RecordsExtracted and ExtractionDuration metrics via EMF.
        """
        ...
```

```python
# ingestion_service/router.py

@router.post("/extract")
async def trigger_extraction(geo: str) -> ExtractionResult:
    """Trigger batch extraction for a given geo.
    Binds request_id to structlog context for correlation."""
    ...

@router.get("/health")
async def health() -> HealthResponse:
    ...
```

### 2. Processing Service (`processing_service/`)

```python
# processing_service/validator.py

APPROVAL_ORDER = [
    "camVerify", "camApprove", "accountingVerify",
    "accountingApprove", "financeApprove", "approve"
]

class TemporalOrderValidator:
    """Validates that approval stages are temporally ordered."""

    def __init__(self, logger: structlog.BoundLogger, metrics: CloudWatchMetrics):
        self.log = logger
        self.metrics = metrics

    def validate(self, events: list[ContractEvent]) -> ValidationResult:
        """
        Groups events by contract_id, checks each consecutive pair
        of approval stages has increasing timestamps.
        Returns (valid_contracts, excluded_contracts_with_reasons).
        Emits RecordsProcessed, RecordsExcluded, and ProcessingDuration metrics.
        Logs excluded contract_ids with violation details.
        """
        ...
```

```python
# processing_service/joiner.py

class ContractLicenceJoiner:
    """Left-joins validated contract events with licence data."""

    def __init__(self, logger: structlog.BoundLogger):
        self.log = logger

    def join(
        self,
        events: dict[str, list[ContractEvent]],
        licences: dict[str, Licence]
    ) -> list[ApprovalWorkflowSummary]:
        """
        For each contract_id, produce an ApprovalWorkflowSummary
        with licence fields (nullable if no licence match).
        Logs join statistics (matched, unmatched counts).
        """
        ...
```

```python
# processing_service/publisher.py

class StreamingPublisher:
    """Publishes serialized records to Kafka with ordering guarantees."""

    def __init__(self, producer: KafkaProducer, topic: str, logger: structlog.BoundLogger, metrics: CloudWatchMetrics):
        self.log = logger
        self.metrics = metrics
        ...

    def publish(self, summary: ApprovalWorkflowSummary) -> None:
        """
        Serialize to JSON, assign sequence number, publish with
        contract_id as partition key, acks=all.
        Emits KafkaPublishLatency metric. Logs publish with contract_id and partition.
        """
        ...
```

```python
# processing_service/warehouse_loader.py

class RedshiftLoader:
    """Loads records from Kafka into Redshift."""

    def __init__(self, logger: structlog.BoundLogger, metrics: CloudWatchMetrics):
        self.log = logger
        self.metrics = metrics

    def load_batch(self, records: list[ApprovalWorkflowSummary]) -> None:
        """Upsert records into Redshift on contract_id.
        Emits RedshiftLoadDuration metric. Logs batch size and duration."""
        ...
```

```python
# processing_service/serializer.py

class WorkflowSerializer:
    """JSON serialization/deserialization for ApprovalWorkflowSummary."""

    def serialize(self, summary: ApprovalWorkflowSummary) -> str:
        """Convert to JSON string."""
        ...

    def deserialize(self, json_str: str) -> ApprovalWorkflowSummary:
        """Parse JSON string back to object. Raises on malformed input."""
        ...
```

### 3. API Gateway (`api_gateway/`)

```python
# api_gateway/router.py

@router.get("/workflows", response_model=PaginatedResponse[ApprovalWorkflowSummary])
async def list_workflows(
    start_date: date | None = None,
    end_date: date | None = None,
    geo: list[str] | None = Query(None),
    page: int = 1,
    page_size: int = 50,
) -> PaginatedResponse:
    """
    List approval workflow summaries with optional date range and geo filters.
    Ordered by accounting_approve_timestamp DESC.
    Emits RequestLatency and RequestCount metrics via EMF.
    Logs request with query params, status code, and duration.
    """
    ...

@router.get("/workflows/{contract_id}", response_model=ApprovalWorkflowSummary)
async def get_workflow(contract_id: str) -> ApprovalWorkflowSummary:
    """Get a single workflow summary by contract_id.
    Emits RequestLatency metric. Logs request with contract_id and duration."""
    ...

@router.get("/health")
async def health() -> HealthResponse:
    ...
```

```python
# api_gateway/middleware.py

class ObservabilityMiddleware:
    """FastAPI middleware that binds request_id to structlog context,
    emits RequestLatency/RequestCount/ErrorCount metrics via EMF,
    and logs each request with method, path, status_code, and duration_ms."""

    def __init__(self, app, logger: structlog.BoundLogger, metrics: CloudWatchMetrics):
        ...

    async def __call__(self, scope, receive, send):
        ...
```

### 4. Kafka Consumer (`processing_service/consumer.py`)

```python
class StreamingConsumer:
    """
    Consumes from Kafka with sticky assignment, sequential processing,
    sequence gap detection, and dead-letter routing.
    """

    def __init__(self, logger: structlog.BoundLogger, metrics: CloudWatchMetrics):
        self.log = logger
        self.metrics = metrics

    def consume_loop(self) -> None:
        """
        Process records per-partition sequentially.
        Commit offset after each record.
        Route failures (after 3 retries) to dead-letter topic.
        Detect sequence number gaps per contract_id.
        Emits DeadLetterRouted and SequenceGapsDetected metrics.
        Logs each consumed record with partition, offset, and contract_id.
        """
        ...

    def on_rebalance(self, revoked, assigned) -> None:
        """Commit offsets before releasing partitions.
        Logs rebalance events with revoked/assigned partition lists."""
        ...
```


## Data Models

### Domain Models

```python
# models/domain.py
from dataclasses import dataclass
from datetime import datetime
from typing import Optional

VALID_APPROVAL_STAGES = [
    "camVerify", "camApprove", "accountingVerify",
    "accountingApprove", "financeApprove", "approve"
]

@dataclass
class ContractEvent:
    contract_id: str
    timestamp: datetime
    username: str
    contract_action: str  # one of VALID_APPROVAL_STAGES
    geo: str

@dataclass
class Licence:
    contract_id: str
    contract_revision: int

@dataclass
class ApprovalWorkflowSummary:
    contract_id: str
    contract_revision: Optional[int]  # null if no licence match
    geo: str
    cam_verify_username: Optional[str]
    cam_verify_timestamp: Optional[datetime]
    cam_approve_username: Optional[str]
    cam_approve_timestamp: Optional[datetime]
    accounting_verify_username: Optional[str]
    accounting_verify_timestamp: Optional[datetime]
    accounting_approve_username: Optional[str]
    accounting_approve_timestamp: Optional[datetime]
    finance_approve_username: Optional[str]
    finance_approve_timestamp: Optional[datetime]
    approve_username: Optional[str]
    approve_timestamp: Optional[datetime]
    sequence_number: int  # monotonically increasing per contract_id
```

### SQLAlchemy ORM Models (PostgreSQL)

```python
# models/orm.py
from sqlalchemy import Column, String, Integer, DateTime, Index
from sqlalchemy.orm import DeclarativeBase

class Base(DeclarativeBase):
    pass

class ContractEventRow(Base):
    __tablename__ = "contract_events"
    contract_id = Column(String, primary_key=True)
    contract_action = Column(String, primary_key=True)
    timestamp = Column(DateTime, nullable=False)
    username = Column(String, nullable=False)
    geo = Column(String, nullable=False)

    __table_args__ = (
        Index("ix_contract_events_cid_ts", "contract_id", "timestamp"),
    )

class LicenceRow(Base):
    __tablename__ = "licences"
    contract_id = Column(String, primary_key=True)
    contract_revision = Column(Integer, nullable=False)

class ApprovalWorkflowSummaryRow(Base):
    __tablename__ = "approval_workflow_summary"
    contract_id = Column(String, primary_key=True)
    contract_revision = Column(Integer, nullable=True)
    geo = Column(String, nullable=False)
    cam_verify_username = Column(String, nullable=True)
    cam_verify_timestamp = Column(DateTime, nullable=True)
    cam_approve_username = Column(String, nullable=True)
    cam_approve_timestamp = Column(DateTime, nullable=True)
    accounting_verify_username = Column(String, nullable=True)
    accounting_verify_timestamp = Column(DateTime, nullable=True)
    accounting_approve_username = Column(String, nullable=True)
    accounting_approve_timestamp = Column(DateTime, nullable=True)
    finance_approve_username = Column(String, nullable=True)
    finance_approve_timestamp = Column(DateTime, nullable=True)
    approve_username = Column(String, nullable=True)
    approve_timestamp = Column(DateTime, nullable=True)
    sequence_number = Column(Integer, nullable=False)

    __table_args__ = (
        Index("ix_aws_cid_accts", "contract_id", "accounting_approve_timestamp"),
    )
```

### Redshift DDL

```sql
CREATE TABLE approval_workflow_summary (
    contract_id       VARCHAR(256) NOT NULL,
    contract_revision INTEGER,
    geo               VARCHAR(64) NOT NULL,
    cam_verify_username       VARCHAR(256),
    cam_verify_timestamp      TIMESTAMP,
    cam_approve_username      VARCHAR(256),
    cam_approve_timestamp     TIMESTAMP,
    accounting_verify_username  VARCHAR(256),
    accounting_verify_timestamp TIMESTAMP,
    accounting_approve_username VARCHAR(256),
    accounting_approve_timestamp TIMESTAMP,
    finance_approve_username  VARCHAR(256),
    finance_approve_timestamp TIMESTAMP,
    approve_username          VARCHAR(256),
    approve_timestamp         TIMESTAMP,
    sequence_number           INTEGER NOT NULL,
    PRIMARY KEY (contract_id)
)
DISTKEY(contract_id)
SORTKEY(accounting_approve_timestamp);

CREATE TABLE licences (
    contract_id       VARCHAR(256) NOT NULL,
    contract_revision INTEGER NOT NULL,
    PRIMARY KEY (contract_id)
)
DISTKEY(contract_id);
```

### API Response Models

```python
# models/api.py
from pydantic import BaseModel
from typing import Generic, TypeVar, Optional
from datetime import datetime

T = TypeVar("T")

class PaginatedResponse(BaseModel, Generic[T]):
    items: list[T]
    total: int
    page: int
    page_size: int
    has_next: bool

class ApprovalWorkflowSummaryResponse(BaseModel):
    contract_id: str
    contract_revision: Optional[int]
    geo: str
    cam_verify_username: Optional[str]
    cam_verify_timestamp: Optional[datetime]
    cam_approve_username: Optional[str]
    cam_approve_timestamp: Optional[datetime]
    accounting_verify_username: Optional[str]
    accounting_verify_timestamp: Optional[datetime]
    accounting_approve_username: Optional[str]
    accounting_approve_timestamp: Optional[datetime]
    finance_approve_username: Optional[str]
    finance_approve_timestamp: Optional[datetime]
    approve_username: Optional[str]
    approve_timestamp: Optional[datetime]

class HealthResponse(BaseModel):
    status: str  # "ok" or "degraded"
    service: str
    dependencies: dict[str, str]  # dependency_name -> "ok" | error message

class ErrorResponse(BaseModel):
    detail: str
    error_code: str
```


## CloudWatch Observability

### Structured Logging

All microservices use `structlog` configured with a JSON renderer for CloudWatch Logs compatibility. Every log entry is a single-line JSON object parseable by CloudWatch Logs Insights.

```python
# shared/logging.py
import structlog

def configure_logging(service_name: str) -> None:
    """Configure structlog with JSON output for CloudWatch Logs."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
    )

def get_logger(service_name: str) -> structlog.BoundLogger:
    return structlog.get_logger(service=service_name)
```

**Standard log fields** (present on every entry):

| Field | Type | Description |
|-------|------|-------------|
| `timestamp` | ISO 8601 string | When the event occurred |
| `level` | string | Log level (info, warning, error) |
| `service` | string | Service name (ingestion_service, processing_service, api_gateway) |
| `request_id` | string | UUID correlation ID for the request |
| `event` | string | Human-readable event description |
| `duration_ms` | float | Processing duration in milliseconds (when applicable) |

**Additional contextual fields** per operation:

| Context | Extra Fields |
|---------|-------------|
| Batch extraction | `geo`, `source_table`, `records_extracted` |
| Temporal validation | `contract_id`, `violation_detail` |
| Kafka publish | `contract_id`, `partition`, `sequence_number` |
| Kafka consume | `partition`, `offset`, `contract_id` |
| Dead-letter routing | `contract_id`, `original_offset`, `error_message` |
| API request | `method`, `path`, `status_code`, `query_params` |
| Retry attempt | `attempt`, `max_retries`, `delay_seconds`, `operation` |

### Log Groups

Each service writes to a dedicated CloudWatch Log Group:

| Service | Log Group | Retention |
|---------|-----------|-----------|
| Ingestion Service | `/tram-pipeline/ingestion-service` | 30 days |
| Processing Service | `/tram-pipeline/processing-service` | 30 days |
| API Gateway | `/tram-pipeline/api-gateway` | 30 days |
| Kafka Consumer | `/tram-pipeline/kafka-consumer` | 30 days |

### CloudWatch Metrics (Embedded Metric Format)

Metrics are emitted using CloudWatch Embedded Metric Format (EMF) — structured JSON printed to stdout that CloudWatch automatically extracts as custom metrics. No boto3 `put_metric_data` calls needed.

```python
# shared/metrics.py
import json
import time
from typing import Any

class CloudWatchMetrics:
    """Emit metrics via CloudWatch Embedded Metric Format (EMF)."""

    def __init__(self, namespace: str, service: str):
        self.namespace = namespace
        self.service = service

    def emit(
        self,
        metric_name: str,
        value: float,
        unit: str = "None",
        dimensions: dict[str, str] | None = None,
    ) -> None:
        dims = {"Service": self.service}
        if dimensions:
            dims.update(dimensions)

        emf_payload = {
            "_aws": {
                "Timestamp": int(time.time() * 1000),
                "CloudWatchMetrics": [
                    {
                        "Namespace": self.namespace,
                        "Dimensions": [list(dims.keys())],
                        "Metrics": [{"Name": metric_name, "Unit": unit}],
                    }
                ],
            },
            **dims,
            metric_name: value,
        }
        print(json.dumps(emf_payload))

    def emit_batch(self, metrics: dict[str, tuple[float, str]], dimensions: dict[str, str] | None = None) -> None:
        """Emit multiple metrics in a single EMF blob."""
        dims = {"Service": self.service}
        if dimensions:
            dims.update(dimensions)

        metric_defs = [{"Name": name, "Unit": unit} for name, (_, unit) in metrics.items()]
        metric_values = {name: value for name, (value, _) in metrics.items()}

        emf_payload = {
            "_aws": {
                "Timestamp": int(time.time() * 1000),
                "CloudWatchMetrics": [
                    {
                        "Namespace": self.namespace,
                        "Dimensions": [list(dims.keys())],
                        "Metrics": metric_defs,
                    }
                ],
            },
            **dims,
            **metric_values,
        }
        print(json.dumps(emf_payload))
```

### Metric Namespaces and Key Metrics

| Namespace | Service | Metric | Unit | Description |
|-----------|---------|--------|------|-------------|
| `TRAMPipeline/IngestionService` | Ingestion Service | `RecordsExtracted` | Count | Records extracted per batch |
| `TRAMPipeline/IngestionService` | Ingestion Service | `ExtractionDuration` | Milliseconds | Time to complete batch extraction |
| `TRAMPipeline/IngestionService` | Ingestion Service | `ExtractionErrors` | Count | Failed extraction attempts |
| `TRAMPipeline/ProcessingService` | Processing Service | `RecordsProcessed` | Count | Records successfully processed per batch |
| `TRAMPipeline/ProcessingService` | Processing Service | `RecordsExcluded` | Count | Records excluded due to temporal ordering violations |
| `TRAMPipeline/ProcessingService` | Processing Service | `ProcessingDuration` | Milliseconds | Time to complete batch processing |
| `TRAMPipeline/ProcessingService` | Processing Service | `KafkaPublishLatency` | Milliseconds | Time to publish a record to Kafka |
| `TRAMPipeline/ProcessingService` | Processing Service | `KafkaPublishErrors` | Count | Failed Kafka publish attempts |
| `TRAMPipeline/ProcessingService` | Processing Service | `DeadLetterRouted` | Count | Records routed to dead-letter topic |
| `TRAMPipeline/ProcessingService` | Processing Service | `RedshiftLoadDuration` | Milliseconds | Time to load a batch into Redshift |
| `TRAMPipeline/ProcessingService` | Processing Service | `RedshiftLoadErrors` | Count | Failed Redshift load attempts |
| `TRAMPipeline/ProcessingService` | Processing Service | `SequenceGapsDetected` | Count | Sequence number gaps detected per contract_id |
| `TRAMPipeline/APIGateway` | API Gateway | `RequestLatency` | Milliseconds | End-to-end API request latency |
| `TRAMPipeline/APIGateway` | API Gateway | `RequestCount` | Count | Total API requests |
| `TRAMPipeline/APIGateway` | API Gateway | `ErrorCount` | Count | API requests returning 4xx/5xx |

**Dimensions** used across metrics: `Service`, `Geo`, `Endpoint` (API Gateway only), `Operation` (e.g., `extract_contracts`, `extract_licences`).

### CloudWatch Dashboard

A CloudWatch dashboard named `TRAMPipeline-Production` provides a single-pane view:

```mermaid
graph TD
    subgraph "TRAMPipeline-Production Dashboard"
        subgraph "Ingestion Service"
            A[Records Extracted / batch]
            B[Extraction Duration p50/p99]
            C[Extraction Errors]
        end
        subgraph "Processing Service"
            D[Records Processed vs Excluded]
            E[Processing Duration p50/p99]
            F[Kafka Publish Latency p50/p99]
            G[Dead Letter Count]
            H[Redshift Load Duration]
            I[Sequence Gaps Detected]
        end
        subgraph "API Gateway"
            J[Request Latency p50/p99]
            K[Request Count]
            L[Error Rate %]
        end
    end
```

**Dashboard widgets**:

| Widget | Type | Metric Source | Period |
|--------|------|--------------|--------|
| Extraction throughput | Number | `RecordsExtracted` SUM | 5 min |
| Extraction duration | Line | `ExtractionDuration` p50, p99 | 1 min |
| Processing throughput | Stacked area | `RecordsProcessed` + `RecordsExcluded` SUM | 5 min |
| Processing duration | Line | `ProcessingDuration` p50, p99 | 1 min |
| Kafka publish latency | Line | `KafkaPublishLatency` p50, p99 | 1 min |
| Dead-letter count | Number + alarm | `DeadLetterRouted` SUM | 5 min |
| Redshift load duration | Line | `RedshiftLoadDuration` p50, p99 | 5 min |
| API latency | Line | `RequestLatency` p50, p99 | 1 min |
| API error rate | Line | `ErrorCount / RequestCount * 100` | 1 min |
| Sequence gaps | Number + alarm | `SequenceGapsDetected` SUM | 5 min |

### CloudWatch Alarms

| Alarm | Metric | Condition | Period | Action |
|-------|--------|-----------|--------|--------|
| High extraction errors | `ExtractionErrors` | SUM > 5 in 5 min | 5 min | SNS → on-call |
| Extraction duration spike | `ExtractionDuration` | p99 > 60000 ms | 5 min | SNS → on-call |
| High dead-letter rate | `DeadLetterRouted` | SUM > 10 in 15 min | 15 min | SNS → on-call |
| Processing backlog | `RecordsExcluded` | SUM > 100 in 15 min | 15 min | SNS → team channel |
| API error rate | `ErrorCount` | SUM > 50 in 5 min | 5 min | SNS → on-call |
| API latency breach | `RequestLatency` | p99 > 2000 ms | 5 min | SNS → on-call |
| Kafka publish failures | `KafkaPublishErrors` | SUM > 5 in 5 min | 5 min | SNS → on-call |
| Redshift load failures | `RedshiftLoadErrors` | SUM > 3 in 15 min | 15 min | SNS → on-call |
| Sequence gap detected | `SequenceGapsDetected` | SUM > 0 in 5 min | 5 min | SNS → team channel |


## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: Extraction filters to valid approval stages only

*For any* set of source contract event records with arbitrary `contract_action` values, the extractor output shall contain only records whose `contract_action` is one of the six valid approval stages (`camVerify`, `camApprove`, `accountingVerify`, `accountingApprove`, `financeApprove`, `approve`), and every valid-stage record from the input shall appear in the output.

**Validates: Requirements 1.2**

### Property 2: Contract event deduplication keeps latest timestamp

*For any* set of contract event records containing duplicates on `(contract_id, contract_action)`, the extractor output shall contain exactly one record per `(contract_id, contract_action)` pair, and that record shall have the maximum timestamp among all duplicates for that pair.

**Validates: Requirements 1.3**

### Property 3: Licence deduplication keeps latest revision

*For any* set of licence records containing duplicates on `contract_id`, the extractor output shall contain exactly one record per `contract_id`, and that record shall have the maximum `contract_revision` among all duplicates for that `contract_id`.

**Validates: Requirements 2.2**

### Property 4: Temporal ordering validation and exclusion

*For any* set of contract events grouped by `contract_id`, if a contract has approval stage timestamps that are not strictly increasing in the order `camVerify < camApprove < accountingVerify < accountingApprove < financeApprove < approve`, then that contract shall be excluded from the valid output set. Conversely, if a contract's timestamps are strictly increasing in that order, it shall be included in the valid output set.

**Validates: Requirements 3.1, 3.2, 3.3, 3.4, 3.5, 3.6**

### Property 5: Left join preserves all valid contracts with correct licence data

*For any* set of temporally-valid contracts and any set of licences, the join output shall contain one record per valid `contract_id`. If a matching licence exists, the output record's `contract_revision` shall equal the licence's `contract_revision`. If no matching licence exists, the output record's licence fields shall be null. The output shall include `contract_id`, `contract_revision`, and for each approval stage the `username` and `timestamp`.

**Validates: Requirements 4.1, 4.2, 4.3**

### Property 6: OLTP upsert idempotence

*For any* `ApprovalWorkflowSummary` record, writing it to PostgreSQL twice with the same `contract_id` shall result in exactly one row in the table for that `contract_id`, and the row shall reflect the latest write.

**Validates: Requirements 5.5**

### Property 7: Published JSON contains all required fields

*For any* `ApprovalWorkflowSummary` record, the JSON payload published to the streaming buffer shall be valid JSON and shall contain `contract_id`, `contract_revision`, `geo`, and for each of the six approval stages the `username` and `timestamp` fields.

**Validates: Requirements 6.5**

### Property 8: Partition key equals contract_id

*For any* event published to the streaming buffer, the partition key used shall equal the `contract_id` of the record, ensuring all events for the same contract land on the same partition.

**Validates: Requirements 6.2, 12.1**

### Property 9: Warehouse upsert idempotence

*For any* `ApprovalWorkflowSummary` record, loading it into Redshift twice with the same `contract_id` shall result in exactly one row in the warehouse for that `contract_id`.

**Validates: Requirements 7.4**

### Property 10: Date range filter correctness

*For any* date range `[start_date, end_date]` and any set of workflow summaries in the database, the API response shall contain only records whose `accounting_approve_timestamp` falls within the specified range, and shall contain all such records (subject to pagination).

**Validates: Requirements 8.1**

### Property 11: Geo filter correctness

*For any* set of geo filter values and any set of workflow summaries in the database, the API response shall contain only records whose `geo` matches one of the filter values, and shall contain all such records (subject to pagination).

**Validates: Requirements 8.2, 9.3**

### Property 12: Default sort order

*For any* API response containing multiple workflow summaries, the records shall be ordered by `accounting_approve_timestamp` in descending (non-increasing) order.

**Validates: Requirements 8.4**

### Property 13: Pagination invariants

*For any* total result set and any `page_size > 0`, each page shall contain at most `page_size` records, the union of all pages shall equal the full result set, and no record shall appear on more than one page.

**Validates: Requirements 8.5**

### Property 14: Geo tagging matches source

*For any* processed record, the `geo` field shall be non-null and shall equal the geo identifier of the source from which the record was extracted.

**Validates: Requirements 9.2**

### Property 15: Structured log completeness

*For any* request processed by any microservice, the emitted structured log entry shall contain a `timestamp`, `service_name`, `request_id`, and `processing_duration_ms` field.

**Validates: Requirements 10.2**

### Property 16: Metric emission completeness

*For any* completed batch extraction by the Ingestion Service, a metric shall be emitted containing `records_extracted` and `extraction_duration_ms`. *For any* completed batch processing by the Processing Service, a metric shall be emitted containing `records_processed`, `records_excluded`, and `processing_duration_ms`.

**Validates: Requirements 10.3, 10.4**

### Property 17: JSON serialization round-trip

*For any* valid `ApprovalWorkflowSummary` object, serializing it to JSON and then deserializing the JSON back shall produce an object equivalent to the original.

**Validates: Requirements 11.3**

### Property 18: Monotonic sequence numbers and gap detection

*For any* sequence of events published for a given `contract_id`, the `sequence_number` values shall be strictly monotonically increasing. *For any* consumed sequence of events for a `contract_id` where a gap exists in the sequence numbers, the consumer shall detect and log the gap.

**Validates: Requirements 12.7**

### Property 19: Sequential per-partition processing

*For any* partition, the consumer shall process records in offset order, completing the offset commit for record N before beginning processing of record N+1.

**Validates: Requirements 12.4**

### Property 20: Structured log JSON validity

*For any* request processed by any microservice, the emitted structured log entry shall be valid JSON parseable without error, and shall contain the required fields (`timestamp`, `level`, `service`, `request_id`, `event`).

**Validates: Requirements 10.2**

### Property 21: EMF metric format and namespace correctness

*For any* metric emitted by any pipeline service, the output shall conform to CloudWatch Embedded Metric Format (containing an `_aws` key with a `CloudWatchMetrics` array), and the `Namespace` shall match the service-specific namespace (`TRAMPipeline/IngestionService`, `TRAMPipeline/ProcessingService`, or `TRAMPipeline/APIGateway` respectively).

**Validates: Requirements 10.3, 10.4**


## Error Handling

### Retry Strategy

All retryable operations follow a uniform pattern:

| Operation | Max Retries | Backoff | On Exhaustion |
|-----------|-------------|---------|---------------|
| TRAM source extraction | 3 | Exponential (1s, 2s, 4s) | Log error with source table name and timestamp, raise |
| PostgreSQL write | 3 | Exponential (1s, 2s, 4s) | Log error with contract_id and error details, raise |
| Kafka publish | 3 | Exponential (1s, 2s, 4s) | Log error with contract_id and error details, raise |
| Redshift load | 3 | Exponential (1s, 2s, 4s) | Log error with batch ID and record count, raise |
| Kafka consumer record processing | 3 | Exponential (1s, 2s, 4s) | Route to dead-letter topic, continue |

```python
# shared/retry.py
import asyncio
from functools import wraps

def with_retry(max_retries: int = 3, base_delay: float = 1.0):
    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            for attempt in range(max_retries + 1):
                try:
                    return await func(*args, **kwargs)
                except Exception as e:
                    if attempt == max_retries:
                        raise
                    delay = base_delay * (2 ** attempt)
                    await asyncio.sleep(delay)
        return wrapper
    return decorator
```

### Dead-Letter Handling

Records that fail processing after exhausting retries are routed to a dead-letter topic/queue:

- **Kafka dead-letter topic**: `tram-pipeline-dlq`
- **Payload**: Original message + `original_partition_key`, `original_offset`, `error_message`, `failure_timestamp`
- **Malformed JSON**: Records that fail deserialization are routed to the dead-letter queue with the raw message content logged

### Temporal Ordering Violations

Contracts with out-of-order approval timestamps are not retried — they are excluded from the output and logged with:
- `contract_id`
- The specific ordering constraint violated (e.g., "camApprove.timestamp <= camVerify.timestamp")
- All stage timestamps for debugging

### API Error Responses

| Condition | HTTP Status | Response Body |
|-----------|-------------|---------------|
| Invalid date range (start > end) | 400 | `{"detail": "start_date must be before end_date", "error_code": "INVALID_DATE_RANGE"}` |
| Unknown contract_id | 400 | `{"detail": "Contract not found: {id}", "error_code": "CONTRACT_NOT_FOUND"}` |
| Service dependency down | 503 | `{"status": "degraded", "service": "...", "dependencies": {"postgres": "connection refused"}}` |

## Testing Strategy

### Property-Based Testing

**Library**: [Hypothesis](https://hypothesis.readthedocs.io/) (Python property-based testing framework)

**Configuration**: Each property test runs a minimum of 100 iterations via `@settings(max_examples=100)`.

**Tagging**: Each test is annotated with a comment referencing the design property:
```python
# Feature: tram-dashboard-pipeline, Property 4: Temporal ordering validation and exclusion
```

Each correctness property from the design document maps to a single Hypothesis test:

| Property | Test Description | Key Generators |
|----------|-----------------|----------------|
| 1 | Filter to valid stages | `st.lists(st.builds(ContractEvent, contract_action=st.text()))` |
| 2 | Dedup contract events by latest timestamp | `st.lists(st.builds(ContractEvent))` with duplicate (contract_id, action) pairs |
| 3 | Dedup licences by latest revision | `st.lists(st.builds(Licence))` with duplicate contract_ids |
| 4 | Temporal ordering validation | `st.lists(st.builds(ContractEvent))` grouped by contract_id with varied timestamps |
| 5 | Left join correctness | `st.tuples(st.dictionaries(...), st.dictionaries(...))` for events and licences |
| 6 | OLTP upsert idempotence | `st.builds(ApprovalWorkflowSummary)` written twice |
| 7 | Published JSON field completeness | `st.builds(ApprovalWorkflowSummary)` |
| 8 | Partition key = contract_id | `st.builds(ApprovalWorkflowSummary)` |
| 9 | Warehouse upsert idempotence | `st.builds(ApprovalWorkflowSummary)` loaded twice |
| 10 | Date range filter | `st.tuples(st.datetimes(), st.datetimes())` for range + `st.lists(st.builds(...))` for data |
| 11 | Geo filter | `st.lists(st.text())` for geos + `st.lists(st.builds(...))` for data |
| 12 | Default sort order | `st.lists(st.builds(ApprovalWorkflowSummary))` |
| 13 | Pagination invariants | `st.lists(st.builds(...))` + `st.integers(min_value=1, max_value=100)` for page_size |
| 14 | Geo tagging | `st.builds(ContractEvent)` with known geo |
| 15 | Structured log completeness | `st.builds(Request)` |
| 16 | Metric emission | `st.lists(st.builds(ContractEvent))` for batch |
| 17 | JSON round-trip | `st.builds(ApprovalWorkflowSummary)` |
| 18 | Monotonic sequence numbers | `st.lists(st.builds(Event))` per contract_id |
| 19 | Sequential partition processing | `st.lists(st.builds(Record))` per partition |
| 20 | Structured log JSON validity | `st.builds(LogContext)` with random service, request_id, event |
| 21 | EMF metric format and namespace | `st.sampled_from(services)` + `st.builds(MetricPayload)` |

### Unit Testing

Unit tests complement property tests by covering specific examples, edge cases, and error conditions:

- **Retry behavior**: Verify 3 retries with exponential backoff for source extraction (Req 1.4, 2.3), OLTP writes (Req 5.6), Kafka publishes (Req 6.4), and Redshift loads (Req 7.5)
- **Dead-letter routing**: Verify malformed JSON routes to DLQ (Req 11.4), failed records after 3 retries route to DLQ with metadata (Req 12.5)
- **Health endpoints**: Verify HTTP 200 when healthy, HTTP 503 with dependency info when degraded (Req 10.1, 10.5)
- **API error responses**: Verify HTTP 400 for invalid date range and unknown contract_id (Req 8.6)
- **Rebalance handling**: Verify offsets committed before partition release (Req 12.3)
- **Left join null case**: Verify null licence fields when no licence match exists (Req 4.2)
- **CloudWatch log format**: Verify structlog JSON output contains all standard fields for a known request (Req 10.2)
- **EMF metric structure**: Verify a known metric emission produces valid EMF JSON with correct `_aws` structure (Req 10.3, 10.4)
- **Metric namespace mapping**: Verify each service emits metrics under its correct namespace (Req 10.3, 10.4)
- **Error metric increment**: Verify error count metrics are emitted on retry exhaustion (Req 10.3, 10.4)

### Test Organization

```
tests/
├── property/
│   ├── test_extraction_properties.py    # Properties 1, 2, 3
│   ├── test_validation_properties.py    # Property 4
│   ├── test_join_properties.py          # Property 5
│   ├── test_storage_properties.py       # Properties 6, 9
│   ├── test_streaming_properties.py     # Properties 7, 8, 18, 19
│   ├── test_api_properties.py           # Properties 10, 11, 12, 13
│   ├── test_observability_properties.py # Properties 15, 16, 20, 21
│   ├── test_geo_properties.py           # Property 14
│   └── test_serialization_properties.py # Property 17
├── unit/
│   ├── test_retry.py
│   ├── test_dead_letter.py
│   ├── test_health.py
│   ├── test_api_errors.py
│   ├── test_rebalance.py
│   ├── test_cloudwatch_logging.py
│   └── test_cloudwatch_metrics.py
└── conftest.py                          # Shared Hypothesis strategies and fixtures
```
