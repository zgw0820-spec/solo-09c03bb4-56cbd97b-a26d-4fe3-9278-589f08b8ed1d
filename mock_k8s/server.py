"""Mock Kubernetes API 服务器。

路由与真实 K8s 保持同构，核对服务无需任何 mock 专用适配：
  GET  /version
  GET  /healthz
  GET  /apis/batch/v1/namespaces/{ns}/jobs/{name}
  GET  /api/v1/namespaces/{ns}/pods?labelSelector=job-name=<name>
演示控制面（不属于 K8s API，仅样例端使用）：
  POST /_mock/reset?scenario=all|late|retry|gap
  POST /_mock/outage  {"outage": true|false}
  GET  /_mock/state
"""

from __future__ import annotations

import threading
from typing import Any
from urllib.parse import parse_qs, urlparse

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse

from .seeds import SCENARIO_BUILDERS, build_state

_LOCK = threading.Lock()
STATE: dict[str, Any] = build_state("all")


def k8s_status(code: int, reason: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=code,
        content={
            "apiVersion": "v1",
            "kind": "Status",
            "metadata": {},
            "status": "Failure",
            "code": code,
            "reason": reason,
            "message": message,
        },
    )


def _summary() -> dict[str, Any]:
    with _LOCK:
        return {
            "scenario": STATE["scenario"],
            "outage": STATE["outage"],
            "jobs": [
                {
                    "namespace": j["metadata"]["namespace"],
                    "name": j["metadata"]["name"],
                    "uid": j["metadata"]["uid"],
                    "completionMode": j["spec"].get("completionMode"),
                    "completions": j["spec"].get("completions"),
                    "status": j.get("status"),
                }
                for j in STATE["jobs"]
            ],
            "pods": [
                {
                    "namespace": p["metadata"]["namespace"],
                    "name": p["metadata"]["name"],
                    "uid": p["metadata"]["uid"],
                    "job_name": p["metadata"]["labels"].get("job-name"),
                    "index": (p["metadata"].get("annotations") or {}).get(
                        "batch.kubernetes.io/job-completion-index"
                    ),
                    "phase": p["status"]["phase"],
                    "succeeded": p["status"]["phase"] == "Succeeded",
                }
                for p in STATE["pods"]
            ],
        }


app = FastAPI(title="Local Kubernetes Sample Endpoint", version="1.0.0")


@app.get("/healthz", tags=["mock"])
def healthz() -> dict[str, str]:
    # 进程存活探针不受模拟失联开关影响（失联模拟的是 K8s API 不可用/5xx）。
    return {"status": "ok", "service": "k8s-sample"}


@app.get("/version", tags=["k8s"])
def version() -> dict[str, str]:
    return {
        "major": "1",
        "minor": "30",
        "gitVersion": "v1.30.0-shard-sample",
        "gitCommit": "sample",
        "gitTreeState": "clean",
        "buildDate": "2026-12-07T00:00:00Z",
        "goVersion": "go1.22",
        "compiler": "gc",
        "platform": "linux/amd64",
    }


@app.get("/_mock/state", tags=["mock-control"])
def mock_state() -> dict[str, Any]:
    return _summary()


@app.post("/_mock/reset", tags=["mock-control"])
def mock_reset(scenario: str = Query("all")):
    if scenario not in ("all", *SCENARIO_BUILDERS.keys()):
        return k8s_status(400, "BadRequest", f"unknown scenario '{scenario}'")  # type: ignore[return-value]
    global STATE
    with _LOCK:
        STATE = build_state(scenario)
    return {"reset": scenario, **_summary()}


@app.post("/_mock/outage", tags=["mock-control"])
async def mock_outage(request: Request) -> dict[str, Any]:
    try:
        body = await request.json()
    except Exception:
        body = {}
    outage = bool(body.get("outage", True))
    with _LOCK:
        STATE["outage"] = outage
    return {"outage": outage, "message": "mock Kubernetes API outage " + ("enabled" if outage else "disabled")}


def _outage_response() -> JSONResponse | None:
    if STATE.get("outage"):
        return k8s_status(
            503,
            "ServiceUnavailable",
            "the local sample Kubernetes API is in simulated outage; control plane unreachable",
        )
    return None


@app.get("/apis/batch/v1/namespaces/{namespace}/jobs/{job_name}", tags=["k8s"])
def get_job(namespace: str, job_name: str):
    outage = _outage_response()
    if outage is not None:
        return outage
    with _LOCK:
        for job in STATE["jobs"]:
            meta = job["metadata"]
            if meta["namespace"] == namespace and meta["name"] == job_name:
                return job
    return k8s_status(404, "NotFound", f"jobs.batch \"{job_name}\" not found in namespace \"{namespace}\"")


@app.get("/api/v1/namespaces/{namespace}/pods", tags=["k8s"])
def list_pods(namespace: str, request: Request):
    outage = _outage_response()
    if outage is not None:
        return outage

    query = parse_qs(urlparse(str(request.url)).query)
    selector_raw = query.get("labelSelector", [""])[0]
    required_labels: dict[str, str] = {}
    for clause in selector_raw.split(","):
        clause = clause.strip()
        if not clause:
            continue
        for op in ("==", "="):
            if op in clause:
                key, value = clause.split(op, 1)
                required_labels[key.strip()] = value.strip()
                break

    items: list[dict[str, Any]] = []
    with _LOCK:
        for pod in STATE["pods"]:
            meta = pod["metadata"]
            if meta["namespace"] != namespace:
                continue
            labels = meta.get("labels") or {}
            if all(labels.get(k) == v for k, v in required_labels.items()):
                items.append(pod)

    return {
        "apiVersion": "v1",
        "kind": "PodList",
        "metadata": {"resourceVersion": "3001"},
        "items": items,
    }


@app.get("/api/v1/namespaces/{namespace}/pods/{pod_name}", tags=["k8s"])
def get_pod(namespace: str, pod_name: str):
    outage = _outage_response()
    if outage is not None:
        return outage
    with _LOCK:
        for pod in STATE["pods"]:
            meta = pod["metadata"]
            if meta["namespace"] == namespace and meta["name"] == pod_name:
                return pod
    return k8s_status(404, "NotFound", f"pods \"{pod_name}\" not found in namespace \"{namespace}\"")
