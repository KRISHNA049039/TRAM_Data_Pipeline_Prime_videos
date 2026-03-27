"""Unit tests for SQLAlchemy ORM models."""

from sqlalchemy import inspect

from models.orm import (
    ApprovalWorkflowSummaryRow,
    Base,
    ContractEventRow,
    LicenceRow,
)


class TestContractEventRow:
    def test_tablename(self):
        assert ContractEventRow.__tablename__ == "contract_events"

    def test_composite_primary_key(self):
        pk_cols = [
            col.name
            for col in inspect(ContractEventRow).mapper.columns
            if col.primary_key
        ]
        assert sorted(pk_cols) == ["contract_action", "contract_id"]

    def test_columns_exist(self):
        col_names = {col.name for col in inspect(ContractEventRow).mapper.columns}
        assert col_names == {
            "contract_id",
            "contract_action",
            "timestamp",
            "username",
            "geo",
        }

    def test_index_on_contract_id_timestamp(self):
        indexes = {idx.name for idx in ContractEventRow.__table__.indexes}
        assert "ix_contract_events_cid_ts" in indexes

    def test_non_nullable_columns(self):
        table = ContractEventRow.__table__
        for col_name in ("timestamp", "username", "geo"):
            assert table.c[col_name].nullable is False


class TestLicenceRow:
    def test_tablename(self):
        assert LicenceRow.__tablename__ == "licences"

    def test_primary_key(self):
        pk_cols = [
            col.name
            for col in inspect(LicenceRow).mapper.columns
            if col.primary_key
        ]
        assert pk_cols == ["contract_id"]

    def test_columns_exist(self):
        col_names = {col.name for col in inspect(LicenceRow).mapper.columns}
        assert col_names == {"contract_id", "contract_revision"}

    def test_contract_revision_not_nullable(self):
        assert LicenceRow.__table__.c["contract_revision"].nullable is False


class TestApprovalWorkflowSummaryRow:
    def test_tablename(self):
        assert ApprovalWorkflowSummaryRow.__tablename__ == "approval_workflow_summary"

    def test_primary_key(self):
        pk_cols = [
            col.name
            for col in inspect(ApprovalWorkflowSummaryRow).mapper.columns
            if col.primary_key
        ]
        assert pk_cols == ["contract_id"]

    def test_index_on_contract_id_accounting_approve_timestamp(self):
        indexes = {
            idx.name for idx in ApprovalWorkflowSummaryRow.__table__.indexes
        }
        assert "ix_aws_cid_accts" in indexes

    def test_nullable_approval_fields(self):
        table = ApprovalWorkflowSummaryRow.__table__
        nullable_cols = [
            "contract_revision",
            "cam_verify_username",
            "cam_verify_timestamp",
            "cam_approve_username",
            "cam_approve_timestamp",
            "accounting_verify_username",
            "accounting_verify_timestamp",
            "accounting_approve_username",
            "accounting_approve_timestamp",
            "finance_approve_username",
            "finance_approve_timestamp",
            "approve_username",
            "approve_timestamp",
        ]
        for col_name in nullable_cols:
            assert table.c[col_name].nullable is True, f"{col_name} should be nullable"

    def test_non_nullable_fields(self):
        table = ApprovalWorkflowSummaryRow.__table__
        for col_name in ("geo", "sequence_number"):
            assert table.c[col_name].nullable is False, f"{col_name} should not be nullable"

    def test_all_columns_present(self):
        col_names = {
            col.name
            for col in inspect(ApprovalWorkflowSummaryRow).mapper.columns
        }
        expected = {
            "contract_id",
            "contract_revision",
            "geo",
            "cam_verify_username",
            "cam_verify_timestamp",
            "cam_approve_username",
            "cam_approve_timestamp",
            "accounting_verify_username",
            "accounting_verify_timestamp",
            "accounting_approve_username",
            "accounting_approve_timestamp",
            "finance_approve_username",
            "finance_approve_timestamp",
            "approve_username",
            "approve_timestamp",
            "sequence_number",
        }
        assert col_names == expected


class TestBaseDeclarative:
    def test_base_has_metadata(self):
        assert Base.metadata is not None

    def test_all_tables_registered(self):
        table_names = set(Base.metadata.tables.keys())
        assert "contract_events" in table_names
        assert "licences" in table_names
        assert "approval_workflow_summary" in table_names
