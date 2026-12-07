"""核对编排：从 Kubernetes 取 Job/Pod，从暂存库取摘要，执行纯逻辑核对。"""

from __future__ import annotations

from typing import Any, Protocol

from .db import ReportStore
from .k8s_client import ControlPlaneUnavailable, JobNotFound
from .reconcile import (
    GATE_UNVERIFIED,
    STATUS_PENDING,
    reconcile,
    utc_now_iso,
)


class K8sSource(Protocol):
    def get_job(self, namespace: str, job_name: str) -> dict[str, Any]: ...

    def list_pods_for_job(self, namespace: str, job_name: str) -> list[dict[str, Any]]: ...


def pending_result(
    namespace: str,
    job_name: str,
    *,
    endpoint: str,
    error: ControlPlaneUnavailable,
    staged_report_count: int,
) -> dict[str, Any]:
    """控制面失联时的“待核实”响应；摘要暂存不受影响。"""
    return {
        "schema_version": "1",
        "generated_at": utc_now_iso(),
        "namespace": namespace,
        "job_name": job_name,
        "verification_status": STATUS_PENDING,
        "gate_decision": GATE_UNVERIFIED,
        "pending": True,
        "message": (
            "控制面失联，无法获取 Kubernetes Job/Pod 状态，本次结果为待核实；"
            "Pod 摘要仍可正常接收并暂存，控制面恢复后重新调用核对即可。"
        ),
        "control_plane": {
            "reachable": False,
            "endpoint": endpoint,
            "checked_at": utc_now_iso(),
            "error_type": error.error_type,
            "error": str(error),
        },
        # 保持与正常核对结果相同的字段形状，失联时这些集合为空/未知，
        # 调用方只需先判断 verification_status == pending_verification。
        "expected_indices": [],
        "expected_indices_count": 0,
        "indices": [],
        "missing_result_indices": [],
        "missing_report_pods": [],
        "summary_conflicts": [],
        "conflicting_pods": [],
        "unmatched_reports": [],
        "unexpected_indices": [],
        "warnings": [],
        "counts": {
            "expected_indices": 0,
            "ok_indices": 0,
            "missing_result_indices": 0,
            "missing_report_pods": 0,
            "conflicting_pods": 0,
            "summary_conflict_indices": 0,
            "unmatched_reports": 0,
            "staged_reports_scanned": staged_report_count,
            "kubernetes_pods_scanned": 0,
        },
        "staged_report_count": staged_report_count,
        "retry_hint": "控制面恢复后重新请求 GET /api/v1/jobs/{namespace}/{job_name}/verification",
    }


def run_verification(
    store: ReportStore,
    k8s: K8sSource,
    namespace: str,
    job_name: str,
    *,
    k8s_endpoint: str = "",
) -> tuple[dict[str, Any], int]:
    """执行核对。返回 (结果字典, HTTP 状态码)。

    - Job 不存在：404
    - 控制面失联：200 + pending_verification（待核实是一种核对结论，不是服务错误）
    - 正常：200 + 齐/不齐/冲突结论
    """
    staged = store.list_reports(namespace=namespace, job_name=job_name)

    try:
        job = k8s.get_job(namespace, job_name)
        pods = k8s.list_pods_for_job(namespace, job_name)
    except JobNotFound as exc:
        return (
            {
                "schema_version": "1",
                "generated_at": utc_now_iso(),
                "namespace": namespace,
                "job_name": job_name,
                "verification_status": "job_not_found",
                "gate_decision": GATE_UNVERIFIED,
                "message": str(exc),
                "control_plane": {"reachable": True, "endpoint": k8s_endpoint, "checked_at": utc_now_iso()},
            },
            404,
        )
    except ControlPlaneUnavailable as exc:
        return pending_result(
            namespace,
            job_name,
            endpoint=k8s_endpoint,
            error=exc,
            staged_report_count=len(staged),
        ), 200

    result = reconcile(job, pods, staged)
    result["control_plane"] = {
        "reachable": True,
        "endpoint": k8s_endpoint,
        "source": "kubernetes_api",
        "checked_at": utc_now_iso(),
        "job_uid": (job.get("metadata") or {}).get("uid"),
        "pods_returned": len(pods),
    }
    result["staged_report_count"] = len(staged)
    return result, 200
