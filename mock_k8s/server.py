"""Mock Kubernetes API 服务器。

路由与真实 K8s 保持同构，核对/交接服务无需任何 mock 专用适配：
  GET   /version
  GET   /healthz
  GET   /apis/batch/v1/namespaces/{ns}/jobs/{name}
  PATCH /apis/batch/v1/namespaces/{ns}/jobs/{name}      （spec.parallelism + UID/RV 前置条件）
  GET   /api/v1/namespaces/{ns}/pods?labelSelector=job-name=<name>
  GET   /api/v1/namespaces/{ns}/pods/{pod_name}
演示控制面（不属于 K8s API，仅样例端使用）：
  POST /_mock/reset?scenario=all|late|retry|gap|handover
  POST /_mock/outage  {"outage": true|false}
  GET  /_mock/state
  POST /_mock/faults/patch-delay  {namespace,name,delay_seconds,once}  提额回包延迟（写入已生效）
  POST /_mock/jobs/{ns}/{name}/swap-uid                               模拟 Job 换 UID（删除重建）
  POST /_mock/jobs/{ns}/{name}/delete                                模拟 Job 消失
  POST /_mock/pods/{ns}/{name}/terminate {delay_seconds?}             置退出中（可选延迟结束）
  POST /_mock/pods/{ns}/{name}/finish                                立即结束退出中的 Pod
"""

from __future__ import annotations

import threading
import time
import uuid
from copy import deepcopy
from typing import Any
from urllib.parse import parse_qs, urlparse

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from .seeds import SCENARIO_BUILDERS, build_state

_LOCK = threading.Lock()
STATE: dict[str, Any] = build_state("all")

# PATCH 回包延迟故障：key="{ns}/{name}" -> {"seconds": float, "once": bool}
PATCH_DELAYS: dict[str, dict[str, Any]] = {}
# Pod 延迟退出定时器：key="{ns}/{pod}" -> threading.Timer
POD_TIMERS: dict[str, threading.Timer] = {}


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


def _pod_is_terminating(p: dict[str, Any]) -> bool:
    phase = (p.get("status") or {}).get("phase")
    return bool((p.get("metadata") or {}).get("deletionTimestamp")) and phase not in (
        "Succeeded",
        "Failed",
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
                    "resourceVersion": j["metadata"].get("resourceVersion"),
                    "completionMode": j["spec"].get("completionMode"),
                    "completions": j["spec"].get("completions"),
                    "parallelism": j["spec"].get("parallelism"),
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
                    "terminating": _pod_is_terminating(p),
                    "deletion_timestamp": p["metadata"].get("deletionTimestamp"),
                }
                for p in STATE["pods"]
            ],
            "patch_delays": dict(PATCH_DELAYS),
        }


app = FastAPI(title="Local Kubernetes Sample Endpoint", version="1.1.0")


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


def _cancel_pod_timers() -> None:
    for timer in POD_TIMERS.values():
        timer.cancel()
    POD_TIMERS.clear()


@app.post("/_mock/reset", tags=["mock-control"])
def mock_reset(scenario: str = Query("all")):
    if scenario not in ("all", *SCENARIO_BUILDERS.keys()):
        return k8s_status(400, "BadRequest", f"unknown scenario '{scenario}'")  # type: ignore[return-value]
    global STATE
    _cancel_pod_timers()
    with _LOCK:
        PATCH_DELAYS.clear()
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


@app.post("/_mock/faults/patch-delay", tags=["mock-control"])
async def mock_patch_delay(request: Request) -> dict[str, Any]:
    """让指定 Job 的下一次（或持续）PATCH 在“已应用修改之后”延迟回包。

    用于演示“目标提额后回包超时 -> 交接标待确认 -> 续办对账确认”。
    """
    try:
        body = await request.json()
    except Exception:
        body = {}
    namespace = body.get("namespace")
    name = body.get("name")
    if not namespace or not name:
        return k8s_status(400, "BadRequest", "namespace and name are required")  # type: ignore[return-value]
    delay = float(body.get("delay_seconds", 5))
    once = bool(body.get("once", True))
    key = f"{namespace}/{name}"
    with _LOCK:
        PATCH_DELAYS[key] = {"seconds": max(0.0, delay), "once": once}
    return {"patch_delay": key, "delay_seconds": delay, "once": once,
            "message": "下一次 PATCH 将在应用 parallelism 变更后延迟回包"}


@app.post("/_mock/jobs/{namespace}/{job_name}/swap-uid", tags=["mock-control"])
def mock_swap_job_uid(namespace: str, job_name: str) -> dict[str, Any]:
    """模拟 Job 被删除并以同名重建：UID 变化（并同步 Pod 的归属引用）。"""
    new_uid = "99999999-" + str(uuid.uuid4())[9:]
    with _LOCK:
        job = next(
            (j for j in STATE["jobs"]
             if j["metadata"]["namespace"] == namespace and j["metadata"]["name"] == job_name),
            None,
        )
        if job is None:
            return k8s_status(404, "NotFound", f"jobs.batch \"{job_name}\" not found")  # type: ignore[return-value]
        old_uid = job["metadata"]["uid"]
        job["metadata"]["uid"] = new_uid
        try:
            rv = int(job["metadata"].get("resourceVersion", "1001"))
            job["metadata"]["resourceVersion"] = str(rv + 1)
        except (TypeError, ValueError):
            job["metadata"]["resourceVersion"] = "1002"
        for pod in STATE["pods"]:
            meta = pod["metadata"]
            if meta["namespace"] != namespace or (meta.get("labels") or {}).get("job-name") != job_name:
                continue
            meta["labels"]["controller-uid"] = new_uid
            meta["labels"]["batch.kubernetes.io/controller-uid"] = new_uid
            for ref in meta.get("ownerReferences") or []:
                if ref.get("kind") == "Job" and ref.get("name") == job_name:
                    ref["uid"] = new_uid
    return {"namespace": namespace, "name": job_name, "old_uid": old_uid, "new_uid": new_uid}


@app.post("/_mock/jobs/{namespace}/{job_name}/delete", tags=["mock-control"])
def mock_delete_job(namespace: str, job_name: str) -> dict[str, Any]:
    """模拟 Job 从 Kubernetes 消失（删除；Pod 数据保留以便观察）。"""
    with _LOCK:
        before = len(STATE["jobs"])
        STATE["jobs"] = [
            j for j in STATE["jobs"]
            if not (j["metadata"]["namespace"] == namespace and j["metadata"]["name"] == job_name)
        ]
        removed = len(STATE["jobs"]) < before
    if not removed:
        return k8s_status(404, "NotFound", f"jobs.batch \"{job_name}\" not found")  # type: ignore[return-value]
    return {"deleted": True, "namespace": namespace, "name": job_name}


def _finish_pod_locked(namespace: str, pod_name: str, phase: str = "Succeeded") -> bool:
    """把退出中的 Pod 推进到终态（模拟宽限期结束、容器退出）。调用方需持锁或自行加锁。"""
    for pod in STATE["pods"]:
        meta = pod["metadata"]
        if meta["namespace"] != namespace or meta["name"] != pod_name:
            continue
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        pod["status"]["phase"] = phase
        pod["status"].setdefault("containerStatuses", [{}])[0]["state"] = {
            "terminated": {"exitCode": 0 if phase == "Succeeded" else 1, "reason": phase,
                           "startedAt": meta.get("creationTimestamp"), "finishedAt": now}
        }
        pod["status"]["containerStatuses"][0]["ready"] = False
        pod["status"]["completionTime"] = now
        # 退出完成后删除删除时间戳（样例中保留为终态 Pod 供占用口径核对）。
        meta.pop("deletionTimestamp", None)
        meta.pop("deletionGracePeriodSeconds", None)
        return True
    return False


@app.post("/_mock/pods/{namespace}/{pod_name}/terminate", tags=["mock-control"])
async def mock_terminate_pod(namespace: str, pod_name: str, request: Request) -> dict[str, Any]:
    """把 Pod 置为“退出中”：设置 deletionTimestamp（phase 仍 Running，仍计占用）。

    body 可选 ``delay_seconds``：>0 时后台定时器在延迟后自动结束 Pod；
    也可随后显式调用 ``/finish`` 立即结束（并取消定时器）。
    """
    try:
        body = await request.json()
    except Exception:
        body = {}
    delay = float(body.get("delay_seconds", 0) or 0)
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    key = f"{namespace}/{pod_name}"
    with _LOCK:
        pod = next(
            (p for p in STATE["pods"]
             if p["metadata"]["namespace"] == namespace and p["metadata"]["name"] == pod_name),
            None,
        )
        if pod is None:
            return k8s_status(404, "NotFound", f"pods \"{pod_name}\" not found")  # type: ignore[return-value]
        pod["metadata"]["deletionTimestamp"] = now
        pod["metadata"]["deletionGracePeriodSeconds"] = 30
        # 退出中容器仍在运行：保持 Running 相位与 running 状态。
        pod["status"]["phase"] = "Running"
        pod["status"].setdefault("containerStatuses", [{}])[0]["state"] = {
            "running": {"startedAt": pod["metadata"].get("creationTimestamp")}
        }
        old_timer = POD_TIMERS.pop(key, None)
        if old_timer is not None:
            old_timer.cancel()
        if delay > 0:
            timer = threading.Timer(delay, _timer_finish_pod, args=(namespace, pod_name))
            timer.daemon = True
            POD_TIMERS[key] = timer
            timer.start()
    return {"terminating": True, "namespace": namespace, "name": pod_name,
            "deletion_timestamp": now, "auto_finish_delay_seconds": delay}


def _timer_finish_pod(namespace: str, pod_name: str) -> None:
    with _LOCK:
        _finish_pod_locked(namespace, pod_name)
    POD_TIMERS.pop(f"{namespace}/{pod_name}", None)


@app.post("/_mock/pods/{namespace}/{pod_name}/finish", tags=["mock-control"])
def mock_finish_pod(namespace: str, pod_name: str) -> dict[str, Any]:
    """立即结束退出中的 Pod（取消自动定时器）。"""
    key = f"{namespace}/{pod_name}"
    timer = POD_TIMERS.pop(key, None)
    if timer is not None:
        timer.cancel()
    with _LOCK:
        ok = _finish_pod_locked(namespace, pod_name)
    if not ok:
        return k8s_status(404, "NotFound", f"pods \"{pod_name}\" not found")  # type: ignore[return-value]
    return {"finished": True, "namespace": namespace, "name": pod_name, "phase": "Succeeded"}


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


class PatchJobBody(BaseModel):
    """交接服务发出的 merge-patch 体（metadata 前置条件 + spec.parallelism）。"""

    metadata: dict[str, Any] | None = None
    spec: dict[str, Any] | None = None


@app.patch("/apis/batch/v1/namespaces/{namespace}/jobs/{job_name}", tags=["k8s"])
def patch_job(namespace: str, job_name: str, body: PatchJobBody):
    """修改 Job parallelism；强制执行 UID/resourceVersion 前置条件。

    同步 def 运行在 FastAPI 线程池，故障延迟 sleep 不会阻塞事件循环，
    因此“回包延迟但写入已生效”期间其他 GET 仍可被处理（对账演示依赖这一点）。
    """
    outage = _outage_response()
    if outage is not None:
        return outage

    delay = 0.0
    with _LOCK:
        job = next(
            (j for j in STATE["jobs"]
             if j["metadata"]["namespace"] == namespace and j["metadata"]["name"] == job_name),
            None,
        )
        if job is None:
            return k8s_status(
                404, "NotFound",
                f"jobs.batch \"{job_name}\" not found in namespace \"{namespace}\"",
            )

        meta = job["metadata"]
        pre_meta = body.metadata or {}
        expected_uid = pre_meta.get("uid")
        expected_rv = pre_meta.get("resourceVersion")
        if expected_uid is not None and str(expected_uid) != str(meta.get("uid")):
            return k8s_status(
                409,
                "UIDPreconditionFailed",
                f"UID 前置条件失败：写入要求 Job UID={expected_uid}，"
                f"集群当前 UID={meta.get('uid')}（Job 可能已消失并以同名重建）",
            )
        if expected_rv is not None and str(expected_rv) != str(meta.get("resourceVersion")):
            return k8s_status(
                409,
                "ResourceVersionConflict",
                f"resourceVersion 前置条件失败：写入基于 RV={expected_rv}，"
                f"集群当前 RV={meta.get('resourceVersion')}",
            )

        patch_spec = body.spec or {}
        if "parallelism" in patch_spec:
            parallelism = patch_spec["parallelism"]
            if isinstance(parallelism, bool) or not isinstance(parallelism, int) or parallelism < 1:
                return k8s_status(422, "Invalid", "spec.parallelism 必须是 >= 1 的整数")
            job["spec"]["parallelism"] = parallelism
            try:
                current_rv = int(meta.get("resourceVersion", "1001"))
            except (TypeError, ValueError):
                current_rv = 1001
            meta["resourceVersion"] = str(current_rv + 1)

        key = f"{namespace}/{job_name}"
        fault = PATCH_DELAYS.pop(key, None)
        if fault is not None:
            if not fault.get("once", True):
                PATCH_DELAYS[key] = fault
            delay = float(fault.get("seconds", 0))

        response_job = deepcopy(job)

    # 写入已生效后再延迟回包：模拟“目标提额成功但响应超时”。
    if delay > 0:
        time.sleep(delay)
    return response_job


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
