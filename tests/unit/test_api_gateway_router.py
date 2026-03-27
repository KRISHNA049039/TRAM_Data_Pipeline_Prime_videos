"""Unit tests for the API Gateway router."""
from datetime import datetime
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from api_gateway.router import configure_router, router
from models.orm import ApprovalWorkflowSummaryRow, Base

@pytest.fixture
def db():
    eng = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(eng)
    sf = sessionmaker(bind=eng)
    return eng, sf

@pytest.fixture
def client(db):
    _, sf = db
    configure_router(sf)
    app = FastAPI()
    app.include_router(router)
    return TestClient(app)

@pytest.fixture
def session_factory(db):
    return db[1]

def _make_row(cid, geo="US", aat=None, **kw):
    return ApprovalWorkflowSummaryRow(
        contract_id=cid, contract_revision=kw.get("cr"), geo=geo,
        cam_verify_username=None, cam_verify_timestamp=None,
        cam_approve_username=None, cam_approve_timestamp=None,
        accounting_verify_username=None, accounting_verify_timestamp=None,
        accounting_approve_username=None, accounting_approve_timestamp=aat,
        finance_approve_username=None, finance_approve_timestamp=None,
        approve_username=None, approve_timestamp=None, sequence_number=0)

def _seed(sf, rows):
    s = sf()
    for r in rows:
        s.add(r)
    s.commit()
    s.close()

class TestHealth:
    def test_ok(self, client):
        r = client.get("/health")
        assert r.status_code == 200
        assert r.json()["status"] == "ok"

    def test_degraded(self):
        configure_router(lambda: (_ for _ in ()).throw(ConnectionError("x")))
        a = FastAPI()
        a.include_router(router)
        assert TestClient(a).get("/health").status_code == 503

class TestListWorkflows:
    def test_empty(self, client):
        r = client.get("/workflows")
        assert r.status_code == 200
        assert r.json()["total"] == 0

    def test_records(self, client, session_factory):
        _seed(session_factory, [_make_row("C1", aat=datetime(2024, 6, 1)), _make_row("C2", aat=datetime(2024, 7, 1))])
        assert client.get("/workflows").json()["total"] == 2

    def test_order_desc(self, client, session_factory):
        _seed(session_factory, [_make_row("C1", aat=datetime(2024, 1, 1)), _make_row("C2", aat=datetime(2024, 6, 1)), _make_row("C3", aat=datetime(2024, 3, 1))])
        ids = [i["contract_id"] for i in client.get("/workflows").json()["items"]]
        assert ids == ["C2", "C3", "C1"]

    def test_date_filter(self, client, session_factory):
        _seed(session_factory, [_make_row("C1", aat=datetime(2024, 1, 15)), _make_row("C2", aat=datetime(2024, 6, 15)), _make_row("C3", aat=datetime(2024, 12, 15))])
        b = client.get("/workflows?start_date=2024-03-01&end_date=2024-09-01").json()
        assert b["total"] == 1

    def test_geo_filter(self, client, session_factory):
        _seed(session_factory, [_make_row("C1", geo="US", aat=datetime(2024, 1, 1)), _make_row("C2", geo="EU", aat=datetime(2024, 2, 1))])
        assert client.get("/workflows?geo=US").json()["total"] == 1

    def test_pagination(self, client, session_factory):
        _seed(session_factory, [_make_row("C" + str(i), aat=datetime(2024, 1, 1, i)) for i in range(5)])
        b = client.get("/workflows?page=1&page_size=2").json()
        assert len(b["items"]) == 2
        assert b["has_next"] is True

    def test_invalid_date_range(self, client):
        assert client.get("/workflows?start_date=2024-12-01&end_date=2024-01-01").status_code == 400

    def test_default_page_size(self, client):
        assert client.get("/workflows").json()["page_size"] == 50

class TestGetWorkflow:
    def test_existing(self, client, session_factory):
        _seed(session_factory, [_make_row("C1", cr=5)])
        assert client.get("/workflows/C1").json()["contract_id"] == "C1"

    def test_unknown_400(self, client):
        assert client.get("/workflows/UNKNOWN").status_code == 400
