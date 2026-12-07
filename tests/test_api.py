"""FastAPI 接口测试（TestClient + 假 K8s 源 + 临时 SQLite）。"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.config import Settings
from app.db import ReportStore
from app.k8s_client import ControlPlaneUnavailable
from app.main import create_app

from .factories import FakeK8s, make_job, make_pod


@pytest.fixture()
def client_factory(tmp_path):
    created: list[TestClient] = []

    def _factory(k8s: FakeK8s | None = None, db_name: str = "api.db") -> TestClient:
        settings = Settings(db_path=str(tmp_path / db_name))
        store = ReportStore(settings.db_path)
        store.init_schema()
        k8s = k8s or FakeK8s(job=make_job(), pods=[make_pod(uid="p0", index=0)])
        app = create_app(settings, store=store, k8s=k8s)
        client = TestClient(app)
        created.append(client)
        return client

    yield _factory
    for c in created:
        c.close()


def test_health_and_meta(client_factory):
    client = client_factory()
    r = client.get("/healthz")
    assert r.status_code == 200 and r.json()["status"] == "ok"
    meta = client.get("/api/v1/meta").json()
    assert "rules" in meta and len(meta["rules"]) >= 4
    assert meta["k8s_api_base"] == "http://127.0.0.1:8080"


def test_submit_list_and_verify_happy(client_factory):
    pods = [make_pod(uid="p0", index=0), make_pod(uid="p1", index=1)]
    job = make_job(completions=2)
    client = client_factory(FakeK8s(job=job, pods=pods))

    payload = {
        "namespace": "ns", "job_name": "j", "job_uid": "job-uid-1",
        "pod_name": "pod-p0", "pod_uid": "p0", "index": 0,
        "summary_digest": "sha256:" + "0" * 64,
    }
    r = client.post("/api/v1/reports", json=payload)
    assert r.status_code == 201, r.text
    assert r.json()["staged"] is True
    assert r.json()["report"]["event_id"] == 1

    # 索引 1 还没报 -> incomplete
    r = client.get("/api/v1/jobs/ns/j/verification")
    assert r.status_code == 200
    body = r.json()
    assert body["verification_status"] == "incomplete"
    assert [m["pod_uid"] for m in body["missing_report_pods"]] == ["p1"]

    # 补齐索引 1
    payload2 = dict(payload, pod_uid="p1", pod_name="pod-p1", index=1,
                    summary_digest="sha256:" + "1" * 64)
    assert client.post("/api/v1/reports", json=payload2).status_code == 201
    r = client.post("/api/v1/verify", json={"namespace": "ns", "job_name": "j"})
    assert r.json()["verification_status"] == "complete_consistent"
    assert r.json()["gate_decision"] == "RELEASE_ALLOWED"

    listed = client.get("/api/v1/reports?namespace=ns&job_name=j").json()
    assert listed["count"] == 2


def test_validation_error(client_factory):
    client = client_factory()
    r = client.post("/api/v1/reports", json={"namespace": "ns", "index": -1})
    assert r.status_code == 422


def test_verify_pending_when_control_plane_down(client_factory):
    k8s = FakeK8s(error=ControlPlaneUnavailable("connect refused", error_type="connect"))
    client = client_factory(k8s)
    # 失联期间上报仍被接收
    r = client.post("/api/v1/reports", json={
        "namespace": "ns", "job_name": "j", "job_uid": "job-uid-1",
        "pod_name": "pod-p0", "pod_uid": "p0", "index": 0,
        "summary_digest": "sha256:" + "a" * 64,
    })
    assert r.status_code == 201
    r = client.get("/api/v1/jobs/ns/j/verification")
    assert r.status_code == 200
    body = r.json()
    assert body["verification_status"] == "pending_verification"
    assert body["gate_decision"] == "UNVERIFIED"
    assert body["control_plane"]["reachable"] is False
    assert body["staged_report_count"] == 1


def test_verify_job_not_found_404(client_factory):
    from app.k8s_client import JobNotFound
    k8s = FakeK8s(error=JobNotFound("nope"))
    client = client_factory(k8s)
    r = client.get("/api/v1/jobs/ns/nope/verification")
    assert r.status_code == 404
    assert r.json()["detail"]["verification_status"] == "job_not_found"


def test_admin_reset(client_factory):
    client = client_factory()
    client.post("/api/v1/reports", json={
        "namespace": "ns", "job_name": "j", "job_uid": "job-uid-1",
        "pod_name": "p", "pod_uid": "p0", "index": 0,
        "summary_digest": "sha256:" + "a" * 64,
    })
    r = client.post("/api/v1/admin/reports/reset")
    assert r.status_code == 200 and r.json()["deleted_reports"] == 1
    assert client.get("/api/v1/reports").json()["count"] == 0
