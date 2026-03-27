# Implementation Plan: TRAM Dashboard Data Pipeline

## Overview

Incremental implementation of the TRAM Dashboard Data Pipeline across three FastAPI microservices (Ingestion Service, Processing Service, API Gateway), shared infrastructure (models, logging, metrics, retry), Kafka streaming, Redshift warehouse loading, and observability. Each task builds on previous steps, wiring components together progressively.

## Tasks

- [x] 1. Set up project structure, shared modules, and data models
  - [x] 1.1 Create project directory structure and configuration files
    - Create top-level directories: `ingestion_service/`, `processing_service/`, `api_gateway/`, `shared/`, `models/`, `tests/property/`, `tests/unit/`
    - Add `pyproject.toml` or `requirements.txt` with dependencies: fastapi, uvicorn, sqlalchemy, structlog, hypothesis, kafka-python, psycopg2-binary, pydantic, boto3
    - Add `conftest.py` under `tests/` with shared Hypothesis strategies and fixtures
    - _Requirements: all_

  - [x] 1.2 Implement domain models (`models/domain.py`)
    - Define `ContractEvent`, `Licence`, and `ApprovalWorkflowSummary` dataclasses
    - Define `VALID_APPROVAL_STAGES` constant list
    - Include `sequence_number` field on `ApprovalWorkflowSummary`
    - _Requirements: 1.1, 1.2, 2.1, 4.3, 6.5, 12.7_

  - [x] 1.3 Implement SQLAlchemy ORM models (`models/orm.py`)
    - Define `ContractEventRow`, `LicenceRow`, `ApprovalWorkflowSummaryRow` with correct columns, primary keys, and indexes
    - `contract_events`: composite PK on `(contract_id, contract_action)`, index on `(contract_id, timestamp)`
    - `approval_workflow_summary`: PK on `contract_id`, index on `(contract_id, accounting_approve_timestamp)`
    - _Requirements: 5.1, 5.2, 5.3, 5.4_

  - [x] 1.4 Implement API response models (`models/api.py`)
    - Define Pydantic models: `PaginatedResponse`, `ApprovalWorkflowSummaryResponse`, `HealthResponse`, `ErrorResponse`
    - _Requirements: 8.1, 8.5, 10.1_

  - [x] 1.5 Implement shared retry utility (`shared/retry.py`)
    - Implement `with_retry` decorator with configurable `max_retries` (default 3) and exponential backoff (base 1s)
    - Log each retry attempt with `attempt`, `max_retries`, `delay_seconds`, and `operation`
    - _Requirements: 1.4, 2.3, 5.6, 6.4, 7.5_

  - [x] 1.6 Implement shared structured logging (`shared/logging.py`)
    - Configure `structlog` with JSON renderer, ISO timestamps, contextvars merging
    - Ensure every log entry includes `timestamp`, `level`, `service`, `request_id`, `event`
    - Provide `configure_logging(service_name)` and `get_logger(service_name)` functions
    - _Requirements: 10.2_

  - [x] 1.7 Implement shared CloudWatch EMF metrics (`shared/metrics.py`)
    - Implement `CloudWatchMetrics` class with `emit()` and `emit_batch()` methods
    - Emit valid EMF JSON with `_aws` key, `CloudWatchMetrics` array, correct namespace per service
    - _Requirements: 10.3, 10.4_

  - [ ]* 1.8 Write property tests for structured logging (Property 20)
    - **Property 20: Structured log JSON validity**
    - Verify emitted log entries are valid JSON containing `timestamp`, `level`, `service`, `request_id`, `event`
    - **Validates: Requirements 10.2**

  - [ ]* 1.9 Write property tests for EMF metric format (Property 21)
    - **Property 21: EMF metric format and namespace correctness**
    - Verify emitted metrics conform to EMF format with `_aws` key and correct service-specific namespace
    - **Validates: Requirements 10.3, 10.4**

- [x] 2. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [x] 3. Implement Ingestion Service
  - [x] 3.1 Implement contract event extractor (`ingestion_service/extractor.py`)
    - Implement `ContractEventExtractor.extract_contract_events(geo, request_id)`:
      - Read from `dv_tram_contract_events_prod_v2` source table
      - Filter to only the six valid `VALID_APPROVAL_STAGES`
      - Deduplicate by `(contract_id, contract_action)` keeping latest timestamp
      - Tag each record with the originating `geo`
      - Emit `RecordsExtracted` and `ExtractionDuration` metrics via EMF
    - Apply `@with_retry(max_retries=3)` for source unreachability
    - Log extraction start/complete with geo, record count, and duration
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 9.1, 10.3_

  - [x] 3.2 Implement licence extractor (`ingestion_service/extractor.py`)
    - Implement `ContractEventExtractor.extract_licences(geo, request_id)`:
      - Read from `dv-tram-licences-prod-v2` source table
      - Deduplicate by `contract_id` keeping latest `contract_revision`
    - Apply `@with_retry(max_retries=3)` for source unreachability
    - Emit `RecordsExtracted` and `ExtractionDuration` metrics via EMF
    - _Requirements: 2.1, 2.2, 2.3, 9.1, 10.3_

  - [x] 3.3 Implement Ingestion Service FastAPI router (`ingestion_service/router.py`)
    - `POST /extract` endpoint: trigger batch extraction for a given geo, bind `request_id` to structlog context
    - `GET /health` endpoint: return HTTP 200 when operational, HTTP 503 with dependency info when degraded
    - _Requirements: 10.1, 10.5_

  - [ ]* 3.4 Write property tests for extraction filtering (Property 1)
    - **Property 1: Extraction filters to valid approval stages only**
    - Generate arbitrary contract events with random `contract_action` values; verify output contains only valid stages
    - **Validates: Requirements 1.2**

  - [ ]* 3.5 Write property tests for contract event deduplication (Property 2)
    - **Property 2: Contract event deduplication keeps latest timestamp**
    - Generate duplicate `(contract_id, contract_action)` records; verify exactly one per pair with max timestamp
    - **Validates: Requirements 1.3**

  - [ ]* 3.6 Write property tests for licence deduplication (Property 3)
    - **Property 3: Licence deduplication keeps latest revision**
    - Generate duplicate `contract_id` licence records; verify exactly one per `contract_id` with max revision
    - **Validates: Requirements 2.2**

  - [ ]* 3.7 Write property test for geo tagging (Property 14)
    - **Property 14: Geo tagging matches source**
    - Verify every processed record has a non-null `geo` equal to the source geo identifier
    - **Validates: Requirements 9.2**

- [x] 4. Implement Processing Service - Validation and Joining
  - [x] 4.1 Implement temporal ordering validator (`processing_service/validator.py`)
    - Implement `TemporalOrderValidator.validate(events)`:
      - Group events by `contract_id`
      - Check each consecutive pair of approval stages has strictly increasing timestamps
      - Return `(valid_contracts, excluded_contracts_with_reasons)`
      - Emit `RecordsProcessed`, `RecordsExcluded`, and `ProcessingDuration` metrics
      - Log excluded contract_ids with violation details
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6, 10.4_

  - [x] 4.2 Implement contract-licence joiner (`processing_service/joiner.py`)
    - Implement `ContractLicenceJoiner.join(events, licences)`:
      - Left-join validated contract events with latest licence on `contract_id`
      - Include null licence fields when no match exists
      - Output `ApprovalWorkflowSummary` with all approval stage usernames and timestamps
      - Log join statistics (matched, unmatched counts)
    - _Requirements: 4.1, 4.2, 4.3_

  - [ ]* 4.3 Write property test for temporal ordering (Property 4)
    - **Property 4: Temporal ordering validation and exclusion**
    - Generate contract events with varied timestamps; verify contracts with non-increasing timestamps are excluded and valid ones are included
    - **Validates: Requirements 3.1, 3.2, 3.3, 3.4, 3.5, 3.6**

  - [ ]* 4.4 Write property test for left join correctness (Property 5)
    - **Property 5: Left join preserves all valid contracts with correct licence data**
    - Generate events and licences; verify output has one record per valid contract with correct licence data or nulls
    - **Validates: Requirements 4.1, 4.2, 4.3**

- [x] 5. Implement Processing Service - OLTP Storage
  - [x] 5.1 Implement PostgreSQL upsert logic (`processing_service/oltp_writer.py`)
    - Write joined `ApprovalWorkflowSummary` records to PostgreSQL using upsert on `contract_id`
    - Write to normalized `contract_events`, `licences`, and `approval_workflow_summary` tables
    - Apply `@with_retry(max_retries=3)` for write failures
    - Log failures with `contract_id` and error details
    - _Requirements: 5.1, 5.5, 5.6_

  - [ ]* 5.2 Write property test for OLTP upsert idempotence (Property 6)
    - **Property 6: OLTP upsert idempotence**
    - Write the same record twice; verify exactly one row per `contract_id` reflecting the latest write
    - **Validates: Requirements 5.5**

- [x] 6. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [x] 7. Implement Processing Service - Serialization and Streaming
  - [x] 7.1 Implement JSON serializer/deserializer (`processing_service/serializer.py`)
    - Implement `WorkflowSerializer.serialize(summary)` and `WorkflowSerializer.deserialize(json_str)`
    - Raise on malformed JSON input
    - _Requirements: 11.1, 11.2, 11.3_

  - [x] 7.2 Implement Kafka producer (`processing_service/publisher.py`)
    - Implement `StreamingPublisher.publish(summary)`:
      - Serialize to JSON, assign monotonically increasing `sequence_number` per `contract_id`
      - Publish with `contract_id` as partition key, `acks=all`
      - Configure idempotent producer with transactional ID
      - Apply `@with_retry(max_retries=3)` with exponential backoff
      - Emit `KafkaPublishLatency` metric; log publish with `contract_id` and partition
    - _Requirements: 6.1, 6.2, 6.4, 6.5, 12.1, 12.6, 12.7, 12.8_

  - [ ]* 7.3 Write property test for JSON round-trip (Property 17)
    - **Property 17: JSON serialization round-trip**
    - Serialize then deserialize arbitrary `ApprovalWorkflowSummary` objects; verify equivalence
    - **Validates: Requirements 11.3**

  - [ ]* 7.4 Write property test for published JSON fields (Property 7)
    - **Property 7: Published JSON contains all required fields**
    - Verify serialized JSON contains `contract_id`, `contract_revision`, `geo`, and all approval stage fields
    - **Validates: Requirements 6.5**

  - [ ]* 7.5 Write property test for partition key (Property 8)
    - **Property 8: Partition key equals contract_id**
    - Verify the partition key used for publishing equals the record's `contract_id`
    - **Validates: Requirements 6.2, 12.1**

  - [ ]* 7.6 Write property test for monotonic sequence numbers (Property 18)
    - **Property 18: Monotonic sequence numbers and gap detection**
    - Publish multiple events for the same `contract_id`; verify strictly increasing sequence numbers
    - **Validates: Requirements 12.7**

- [x] 8. Implement Kafka Consumer and Redshift Loader
  - [x] 8.1 Implement Kafka consumer (`processing_service/consumer.py`)
    - Implement `StreamingConsumer.consume_loop()`:
      - Sticky partition assignment strategy
      - Sequential per-partition processing with offset commit after each record
      - Detect and log sequence number gaps per `contract_id`
      - Route failed records (after 3 retries) to dead-letter topic `tram-pipeline-dlq` with original partition key, offset, and error details
      - Route malformed JSON to dead-letter queue and log raw message content
    - Implement `StreamingConsumer.on_rebalance(revoked, assigned)`:
      - Commit processed offsets before releasing partition ownership
    - Emit `DeadLetterRouted` and `SequenceGapsDetected` metrics
    - _Requirements: 12.2, 12.3, 12.4, 12.5, 12.7, 11.4_

  - [x] 8.2 Implement Redshift warehouse loader (`processing_service/warehouse_loader.py`)
    - Implement `RedshiftLoader.load_batch(records)`:
      - Upsert records into Redshift `approval_workflow_summary` and `licences` tables on `contract_id`
      - Apply `@with_retry(max_retries=3)` with exponential backoff
      - Emit `RedshiftLoadDuration` metric; log batch size and duration
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5_

  - [ ]* 8.3 Write property test for sequential partition processing (Property 19)
    - **Property 19: Sequential per-partition processing**
    - Verify records from each partition are processed in offset order with commit before next record
    - **Validates: Requirements 12.4**

  - [ ]* 8.4 Write property test for warehouse upsert idempotence (Property 9)
    - **Property 9: Warehouse upsert idempotence**
    - Load the same record twice; verify exactly one row per `contract_id` in Redshift
    - **Validates: Requirements 7.4**

- [x] 9. Checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

- [x] 10. Implement API Gateway
  - [x] 10.1 Implement API Gateway router (`api_gateway/router.py`)
    - `GET /workflows`: list approval workflow summaries filtered by date range and/or geo, ordered by `accounting_approve_timestamp` DESC, with pagination (default page_size=50)
    - `GET /workflows/{contract_id}`: return single workflow summary by `contract_id`
    - `GET /health`: return HTTP 200 when operational, HTTP 503 with dependency info when degraded
    - Return HTTP 400 with descriptive error for invalid date range or unknown `contract_id`
    - _Requirements: 8.1, 8.2, 8.3, 8.4, 8.5, 8.6, 9.3, 10.1, 10.5_

  - [x] 10.2 Implement observability middleware (`api_gateway/middleware.py`)
    - Implement `ObservabilityMiddleware`:
      - Bind `request_id` to structlog context per request
      - Emit `RequestLatency`, `RequestCount`, `ErrorCount` metrics via EMF
      - Log each request with `method`, `path`, `status_code`, `duration_ms`
    - _Requirements: 10.2, 10.3_

  - [ ]* 10.3 Write property test for date range filter (Property 10)
    - **Property 10: Date range filter correctness**
    - Generate workflow summaries and date ranges; verify response contains only records within range
    - **Validates: Requirements 8.1**

  - [ ]* 10.4 Write property test for geo filter (Property 11)
    - **Property 11: Geo filter correctness**
    - Generate workflow summaries and geo filter values; verify response contains only matching records
    - **Validates: Requirements 8.2, 9.3**

  - [ ]* 10.5 Write property test for default sort order (Property 12)
    - **Property 12: Default sort order**
    - Verify API responses are ordered by `accounting_approve_timestamp` descending
    - **Validates: Requirements 8.4**

  - [ ]* 10.6 Write property test for pagination invariants (Property 13)
    - **Property 13: Pagination invariants**
    - Verify each page has at most `page_size` records, union of all pages equals full result set, no duplicates across pages
    - **Validates: Requirements 8.5**

- [x] 11. Implement Observability - Metrics, Logging, and Health
  - [x] 11.1 Implement structured log completeness across all services
    - Ensure every request handler in Ingestion Service, Processing Service, and API Gateway emits structured log entries with `timestamp`, `service_name`, `request_id`, and `processing_duration_ms`
    - Add contextual fields per operation (geo, contract_id, partition, offset, etc.)
    - _Requirements: 10.2_

  - [x] 11.2 Implement metric emission for batch operations
    - Ingestion Service: emit `RecordsExtracted` and `ExtractionDuration` after each batch extraction
    - Processing Service: emit `RecordsProcessed`, `RecordsExcluded`, and `ProcessingDuration` after each batch
    - Emit error metrics (`ExtractionErrors`, `KafkaPublishErrors`, `RedshiftLoadErrors`) on retry exhaustion
    - _Requirements: 10.3, 10.4_

  - [ ]* 11.3 Write property test for structured log completeness (Property 15)
    - **Property 15: Structured log completeness**
    - Verify every request emits a log entry containing `timestamp`, `service_name`, `request_id`, `processing_duration_ms`
    - **Validates: Requirements 10.2**

  - [ ]* 11.4 Write property test for metric emission completeness (Property 16)
    - **Property 16: Metric emission completeness**
    - Verify batch extraction emits `records_extracted` and `extraction_duration_ms`; batch processing emits `records_processed`, `records_excluded`, `processing_duration_ms`
    - **Validates: Requirements 10.3, 10.4**

- [x] 12. Wire end-to-end pipeline and Processing Service router
  - [x] 12.1 Implement Processing Service FastAPI router (`processing_service/router.py`)
    - `POST /process` endpoint: accept extracted events and licences, run validation → join → OLTP write → publish to Kafka
    - `GET /health` endpoint: return HTTP 200 when operational, HTTP 503 with dependency info when degraded
    - Bind `request_id` to structlog context
    - _Requirements: 10.1, 10.5_

  - [x] 12.2 Wire Ingestion → Processing → Storage → Streaming → Warehouse flow
    - Ensure `POST /extract` triggers extraction, passes results to Processing Service
    - Processing Service validates, joins, writes to PostgreSQL, serializes, publishes to Kafka
    - Kafka consumer deserializes and loads into Redshift
    - Verify all retry and dead-letter paths are connected
    - _Requirements: 1.1, 2.1, 3.1, 4.1, 5.1, 6.1, 7.1, 11.1, 12.1_

  - [x] 12.3 Create Redshift DDL migration script
    - Create `approval_workflow_summary` table with `DISTKEY(contract_id)` and `SORTKEY(accounting_approve_timestamp)`
    - Create `licences` dimension table with `DISTKEY(contract_id)`
    - _Requirements: 7.2, 7.3_

  - [ ]* 12.4 Write unit tests for retry behavior
    - Verify 3 retries with exponential backoff for source extraction, OLTP writes, Kafka publishes, and Redshift loads
    - _Requirements: 1.4, 2.3, 5.6, 6.4, 7.5_

  - [ ]* 12.5 Write unit tests for dead-letter routing
    - Verify malformed JSON routes to DLQ; failed records after 3 retries route to DLQ with metadata
    - _Requirements: 11.4, 12.5_

  - [ ]* 12.6 Write unit tests for health endpoints
    - Verify HTTP 200 when healthy, HTTP 503 with dependency info when degraded for all three services
    - _Requirements: 10.1, 10.5_

  - [ ]* 12.7 Write unit tests for API error responses
    - Verify HTTP 400 for invalid date range and unknown contract_id
    - _Requirements: 8.6_

- [x] 13. Final checkpoint - Ensure all tests pass
  - Ensure all tests pass, ask the user if questions arise.

## Notes

- Tasks marked with `*` are optional and can be skipped for faster MVP
- Each task references specific requirements for traceability
- Checkpoints ensure incremental validation
- Property tests validate universal correctness properties from the design document
- Unit tests validate specific examples, edge cases, and error conditions
- All code uses Python with FastAPI, SQLAlchemy, structlog, Hypothesis, and CloudWatch EMF
