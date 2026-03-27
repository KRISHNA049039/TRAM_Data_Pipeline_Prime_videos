# Requirements Document

## Introduction

This document defines the requirements for the TRAM Dashboard Data Pipeline, a batch and streaming data platform that extracts Amazon Prime subscription licence and contract data, processes TRAM approval workflow events, and makes the data available for BI analytics. The pipeline spans from OLTP extraction (PostgreSQL) through streaming microservices (FastAPI, Kafka/Kinesis) to an analytical data warehouse (Redshift) powering QuickSight dashboards.

## Glossary

- **TRAM**: The system that manages contracts, licences, and approval workflows for Amazon Prime subscriptions
- **Pipeline**: The end-to-end data platform comprising ingestion, processing, streaming, and warehousing components
- **Contract_Event**: A record in the TRAM system representing an approval action taken on a contract (e.g., camVerify, camApprove, accountingVerify, accountingApprove, financeApprove, approve)
- **Licence**: A record in the TRAM system representing a licence tied to a contract, including contract revision information
- **Approval_Stage**: One of six ordered steps in the contract approval workflow: camVerify, camApprove, accountingVerify, accountingApprove, financeApprove, approve
- **CAM**: Content Acquisition Manager, the first approver role in the TRAM workflow
- **OLTP_Store**: The PostgreSQL database used for transactional extraction and clickstream analysis
- **Streaming_Buffer**: A Kafka or Kinesis topic used to decouple producers from consumers in near-real-time
- **Warehouse**: The Amazon Redshift cluster used for BI and analytical queries
- **Dashboard**: The Amazon QuickSight interface that visualizes TRAM contract and approval data
- **Ingestion_Service**: The FastAPI microservice responsible for extracting data from TRAM source tables
- **Processing_Service**: The FastAPI microservice responsible for transforming and enriching TRAM data
- **API_Gateway**: The FastAPI service that exposes REST endpoints for querying pipeline data
- **Geo**: A geographic region in which Amazon Prime subscriptions and contracts operate

## Requirements

### Requirement 1: Extract Contract Events from TRAM Source

**User Story:** As a data engineer, I want to extract contract event records from the TRAM source tables, so that approval workflow data is available for downstream processing.

#### Acceptance Criteria

1. WHEN the Ingestion_Service executes a batch extraction, THE Ingestion_Service SHALL read all records from the `dv_tram_contract_events_prod_v2` source table including contract_id, timestamp, username, and contract_action fields.
2. WHEN the Ingestion_Service extracts contract events, THE Ingestion_Service SHALL filter records to include only the six valid Approval_Stage actions: camVerify, camApprove, accountingVerify, accountingApprove, financeApprove, and approve.
3. WHEN multiple Contract_Event records exist for the same contract_id and Approval_Stage, THE Ingestion_Service SHALL retain only the record with the latest timestamp.
4. IF the TRAM source table is unreachable during extraction, THEN THE Ingestion_Service SHALL log the error with source table name and timestamp, and retry the extraction up to 3 times with exponential backoff.

### Requirement 2: Extract Licence Data from TRAM Source

**User Story:** As a data engineer, I want to extract licence records from the TRAM source, so that contract revision data can be joined with approval events.

#### Acceptance Criteria

1. WHEN the Ingestion_Service executes a batch extraction, THE Ingestion_Service SHALL read all records from the `dv-tram-licences-prod-v2` source table including contract_id and contract_revision fields.
2. WHEN multiple Licence records exist for the same contract_id, THE Ingestion_Service SHALL retain only the record with the latest contract_revision.
3. IF the licence source table is unreachable during extraction, THEN THE Ingestion_Service SHALL log the error with source table name and timestamp, and retry the extraction up to 3 times with exponential backoff.

### Requirement 3: Enforce Temporal Ordering of Approval Stages

**User Story:** As a data analyst, I want approval stages to be temporally ordered, so that the dashboard only shows contracts with a valid approval sequence.

#### Acceptance Criteria

1. THE Processing_Service SHALL enforce that the timestamp of camApprove occurs after the timestamp of camVerify for the same contract_id.
2. THE Processing_Service SHALL enforce that the timestamp of accountingVerify occurs after the timestamp of camApprove for the same contract_id.
3. THE Processing_Service SHALL enforce that the timestamp of accountingApprove occurs after the timestamp of accountingVerify for the same contract_id.
4. THE Processing_Service SHALL enforce that the timestamp of financeApprove occurs after the timestamp of accountingApprove for the same contract_id.
5. THE Processing_Service SHALL enforce that the timestamp of approve occurs after the timestamp of financeApprove for the same contract_id.
6. WHEN a contract_id has Approval_Stage records that violate temporal ordering, THE Processing_Service SHALL exclude that contract_id from the output dataset and log the contract_id with the violated ordering constraint.

### Requirement 4: Join Contract Events with Licence Data

**User Story:** As a data analyst, I want contract approval events joined with licence revision data, so that I can see the full contract context in the dashboard.

#### Acceptance Criteria

1. THE Processing_Service SHALL join the temporally-ordered contract approval events with the latest Licence record on contract_id.
2. WHEN a contract_id exists in contract events but has no matching Licence record, THE Processing_Service SHALL include the contract in the output with null values for licence fields.
3. THE Processing_Service SHALL include in the joined output: contract_id, contract_revision, and for each Approval_Stage the username and timestamp.

### Requirement 5: Store Extracted Data in PostgreSQL OLTP Store

**User Story:** As a data engineer, I want extracted and processed TRAM data stored in PostgreSQL, so that it supports transactional queries and clickstream analysis for the recommendation engine.

#### Acceptance Criteria

1. THE OLTP_Store SHALL contain separate normalized tables for contract_events, licences, and approval_workflow_summary.
2. THE OLTP_Store SHALL distribute the contract_events table using contract_id as the distribution key.
3. THE OLTP_Store SHALL index the contract_events table on contract_id and timestamp columns.
4. THE OLTP_Store SHALL index the approval_workflow_summary table on contract_id and accounting_approve_timestamp columns.
5. WHEN the Processing_Service writes to the OLTP_Store, THE Processing_Service SHALL use upsert semantics on contract_id to avoid duplicate records.
6. IF a write to the OLTP_Store fails, THEN THE Processing_Service SHALL retry the write up to 3 times and log the failure with contract_id and error details.

### Requirement 6: Publish Events to Streaming Buffer

**User Story:** As a data engineer, I want processed TRAM events published to a streaming buffer, so that downstream consumers receive near-real-time updates.

#### Acceptance Criteria

1. WHEN the Processing_Service completes processing a batch of contract events, THE Processing_Service SHALL publish each processed record to the Streaming_Buffer.
2. THE Processing_Service SHALL use contract_id as the partition key when publishing to the Streaming_Buffer.
3. THE Streaming_Buffer SHALL retain messages for a minimum of 24 hours.
4. IF publishing to the Streaming_Buffer fails, THEN THE Processing_Service SHALL retry up to 3 times with exponential backoff and log the failure with contract_id and error details.
5. THE Processing_Service SHALL publish events in a JSON format that includes contract_id, contract_revision, Geo, and all Approval_Stage usernames and timestamps.

### Requirement 7: Load Data into Redshift Warehouse

**User Story:** As a BI analyst, I want TRAM data loaded into Redshift, so that I can build QuickSight dashboards for analytics.

#### Acceptance Criteria

1. WHEN the Streaming_Buffer consumer receives processed records, THE Pipeline SHALL load the records into the Warehouse.
2. THE Warehouse SHALL store the approval_workflow_summary table with contract_id as the distribution key and accounting_approve_timestamp as the sort key.
3. THE Warehouse SHALL store a licences dimension table with contract_id as the distribution key.
4. WHEN loading data into the Warehouse, THE Pipeline SHALL use upsert semantics on contract_id to maintain idempotent loads.
5. IF a load to the Warehouse fails, THEN THE Pipeline SHALL log the error with batch identifier and record count, and retry up to 3 times.

### Requirement 8: Expose REST API for Pipeline Data

**User Story:** As a dashboard developer, I want REST API endpoints to query TRAM approval data, so that the dashboard can retrieve data on demand.

#### Acceptance Criteria

1. THE API_Gateway SHALL expose a GET endpoint that returns approval workflow summaries filtered by date range.
2. THE API_Gateway SHALL expose a GET endpoint that returns approval workflow summaries filtered by Geo.
3. THE API_Gateway SHALL expose a GET endpoint that returns the approval workflow summary for a specific contract_id.
4. THE API_Gateway SHALL return results ordered by accounting_approve_timestamp in descending order by default.
5. THE API_Gateway SHALL support pagination with configurable page size, defaulting to 50 records per page.
6. WHEN a request includes an invalid date range or unknown contract_id, THE API_Gateway SHALL return an HTTP 400 response with a descriptive error message.
7. THE API_Gateway SHALL respond to queries within 2 seconds for result sets of up to 1000 records.

### Requirement 9: Support Multi-Geo Contract Data

**User Story:** As a business analyst, I want to view TRAM data across all geographic regions, so that I can compare Prime subscription contracts globally.

#### Acceptance Criteria

1. THE Ingestion_Service SHALL extract contract events and licences from all configured Geo sources.
2. THE Processing_Service SHALL tag each processed record with the originating Geo identifier.
3. THE API_Gateway SHALL support filtering approval workflow summaries by one or more Geo values.
4. THE Warehouse SHALL include Geo as a column in the approval_workflow_summary table to enable geo-based partitioning in QuickSight.

### Requirement 10: Implement Microservice Health and Observability

**User Story:** As a platform engineer, I want health checks and observability for all pipeline microservices, so that I can monitor and troubleshoot the system.

#### Acceptance Criteria

1. THE Ingestion_Service, Processing_Service, and API_Gateway SHALL each expose a `/health` endpoint that returns HTTP 200 when the service is operational.
2. WHEN any microservice processes a request, THE microservice SHALL emit structured log entries including timestamp, service name, request identifier, and processing duration.
3. WHEN the Ingestion_Service completes a batch extraction, THE Ingestion_Service SHALL emit a metric recording the number of records extracted and the extraction duration.
4. WHEN the Processing_Service completes processing a batch, THE Processing_Service SHALL emit a metric recording the number of records processed, the number of records excluded due to temporal ordering violations, and the processing duration.
5. IF any microservice health check fails, THEN THE microservice SHALL return HTTP 503 with a JSON body describing the failing dependency.

### Requirement 11: Serialize and Deserialize Pipeline Records

**User Story:** As a data engineer, I want pipeline records serialized to JSON for streaming and deserialized back for processing, so that data integrity is maintained across pipeline stages.

#### Acceptance Criteria

1. THE Processing_Service SHALL serialize approval workflow summary records to JSON format before publishing to the Streaming_Buffer.
2. THE Processing_Service SHALL deserialize JSON records from the Streaming_Buffer back into approval workflow summary objects for Warehouse loading.
3. FOR ALL valid approval workflow summary objects, serializing to JSON then deserializing back SHALL produce an object equivalent to the original (round-trip property).
4. WHEN the Processing_Service receives a malformed JSON record from the Streaming_Buffer, THE Processing_Service SHALL route the record to a dead-letter queue and log the error with the raw message content.

### Requirement 12: Guarantee Message Ordering in Distributed Streaming Buffer

**User Story:** As a data engineer, I want message ordering guaranteed per contract within the distributed Streaming_Buffer, so that approval events are consumed and processed in the correct temporal sequence.

#### Acceptance Criteria

1. THE Processing_Service SHALL publish all events for the same contract_id to the same Streaming_Buffer partition by using contract_id as the partition key.
2. THE Pipeline SHALL configure the Streaming_Buffer consumer group to use a sticky partition assignment strategy to minimize partition reassignment during consumer group rebalancing.
3. WHEN a consumer group rebalance occurs, THE Streaming_Buffer consumer SHALL commit processed offsets before releasing partition ownership to prevent duplicate or out-of-order processing.
4. THE Streaming_Buffer consumer SHALL process records from each partition sequentially, completing offset commit for a record before processing the next record in the same partition.
5. IF a record fails processing after 3 retries, THEN THE Streaming_Buffer consumer SHALL route the record to a dead-letter topic with the original partition key, offset, and error details, and continue processing subsequent records in the partition.
6. THE Processing_Service SHALL set the Streaming_Buffer producer acknowledgment mode to "all" to ensure records are durably written to all in-sync replicas before considering a publish successful.
7. THE Processing_Service SHALL assign a monotonically increasing sequence number per contract_id in each published event, and THE Streaming_Buffer consumer SHALL detect and log any gap or reordering in the sequence for a given contract_id.
8. THE Pipeline SHALL enable exactly-once semantics on the Streaming_Buffer producer by configuring an idempotent producer with a transactional identifier, ensuring no duplicate messages are written on retries.
