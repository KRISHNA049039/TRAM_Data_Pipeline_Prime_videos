-- Redshift DDL migration for TRAM Dashboard Data Pipeline
-- Creates the approval_workflow_summary fact table and licences dimension table.

CREATE TABLE IF NOT EXISTS approval_workflow_summary (
    contract_id                  VARCHAR(256) NOT NULL,
    contract_revision            INTEGER,
    geo                          VARCHAR(64)  NOT NULL,
    cam_verify_username          VARCHAR(256),
    cam_verify_timestamp         TIMESTAMP,
    cam_approve_username         VARCHAR(256),
    cam_approve_timestamp        TIMESTAMP,
    accounting_verify_username   VARCHAR(256),
    accounting_verify_timestamp  TIMESTAMP,
    accounting_approve_username  VARCHAR(256),
    accounting_approve_timestamp TIMESTAMP,
    finance_approve_username     VARCHAR(256),
    finance_approve_timestamp    TIMESTAMP,
    approve_username             VARCHAR(256),
    approve_timestamp            TIMESTAMP,
    sequence_number              INTEGER NOT NULL,
    PRIMARY KEY (contract_id)
)
DISTKEY(contract_id)
SORTKEY(accounting_approve_timestamp);

CREATE TABLE IF NOT EXISTS licences (
    contract_id       VARCHAR(256) NOT NULL,
    contract_revision INTEGER      NOT NULL,
    PRIMARY KEY (contract_id)
)
DISTKEY(contract_id);
