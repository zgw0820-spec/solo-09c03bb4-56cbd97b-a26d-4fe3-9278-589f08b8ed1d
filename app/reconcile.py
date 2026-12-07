"""Indexed Job 分片核对的纯逻辑层。

规则（与需求逐条对应）：
1. 预期索引来自 Job spec（Indexed 模式下为 0 .. spec.completions-1）；
2. 只统计同时满足以下条件的 Pod：
   - Pod UID 与上报摘要中的 pod_uid 一致；
   - Pod 归属当前 Job（ownerReferences.uid == job.uid，或 controller-uid
     标签 + job-name 标签匹配），且上报携带的 job_uid 与 Job UID 一致；
   - Pod 的完成索引注解（batch.kubernetes.io/job-completion-index）与索引相符；
   - Pod 状态为 Succeeded（容器退出码均为 0）；
3. 即使 Job 已标记 Complete，每个预期索引仍必须至少有一个成功 Pod；
4. 同一索引下的所有成功 Pod 都必须有暂存摘要，且摘要 digest 全部一致，
   该索引才算“齐且一致”；
5. 输出缺结果的索引、缺报的 Pod、摘要冲突的 Pod，以及无法参与核对的上报。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable

INDEX_ANNOTATION_KEYS = (
    "batch.kubernetes.io/job-completion-index",
    "batch.alpha.kubernetes.io/job-completion-index",
)
CONTROLLER_UID_LABEL_KEYS = (
    "batch.kubernetes.io/controller-uid",
    "controller-uid",
)

STATUS_COMPLETE_CONSISTENT = "complete_consistent"
STATUS_INCOMPLETE = "incomplete"
STATUS_CONFLICT = "conflict"
STATUS_PENDING = "pending_verification"

GATE_ALLOW = "RELEASE_ALLOWED"
GATE_BLOCK = "RELEASE_BLOCKED"
GATE_UNVERIFIED = "UNVERIFIED"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


# --------------------------------------------------------------------------- #
# Kubernetes 对象解析辅助
# --------------------------------------------------------------------------- #

def _metadata(obj: dict[str, Any]) -> dict[str, Any]:
    return obj.get("metadata") or {}


def parse_pod_index(pod: dict[str, Any]) -> int | None:
    """读取 Pod 的 Job 完成索引注解；缺失或非法时返回 None。"""
    annotations = _metadata(pod).get("annotations") or {}
    for key in INDEX_ANNOTATION_KEYS:
        raw = annotations.get(key)
        if raw is None:
            continue
        try:
            return int(str(raw).strip())
        except (TypeError, ValueError):
            return None
    return None


def pod_belongs_to_job(pod: dict[str, Any], job: dict[str, Any]) -> tuple[bool, str | None]:
    """判断 Pod 是否归属该 Job，并返回匹配依据。"""
    pod_meta = _metadata(pod)
    job_meta = _metadata(job)
    job_uid = job_meta.get("uid")
    job_name = job_meta.get("name")
    job_ns = job_meta.get("namespace")

    for ref in pod_meta.get("ownerReferences") or []:
        if ref.get("kind") == "Job" and ref.get("uid") == job_uid:
            api_version = str(ref.get("apiVersion", ""))
            if api_version.startswith("batch/") or api_version == "batch/v1":
                return True, "ownerReference"

    labels = pod_meta.get("labels") or {}
    if labels.get("job-name") == job_name and pod_meta.get("namespace") == job_ns:
        for key in CONTROLLER_UID_LABEL_KEYS:
            if job_uid and labels.get(key) == job_uid:
                return True, f"label:{key}"

    return False, None


def is_succeeded_pod(pod: dict[str, Any]) -> bool:
    """Pod 达到 Succeeded 且所有容器以 0 退出。"""
    status = pod.get("status") or {}
    if status.get("phase") != "Succeeded":
        return False
    for cs in status.get("containerStatuses") or []:
        terminated = (cs.get("state") or {}).get("terminated")
        if terminated is not None and terminated.get("exitCode") != 0:
            return False
    return True


def pod_brief(pod: dict[str, Any], job: dict[str, Any]) -> dict[str, Any]:
    meta = _metadata(pod)
    status = pod.get("status") or {}
    belongs, match_by = pod_belongs_to_job(pod, job)
    return {
        "namespace": meta.get("namespace"),
        "name": meta.get("name"),
        "uid": meta.get("uid"),
        "index": parse_pod_index(pod),
        "phase": status.get("phase"),
        "reason": status.get("reason"),
        "message": status.get("message"),
        "succeeded": is_succeeded_pod(pod),
        "belongs_to_job": belongs,
        "ownership_match": match_by,
        "finish_time": (status.get("completionTime") or (status.get("containerStatuses") or [{}])[0]
                        .get("state", {}).get("terminated", {}).get("finishedAt") if status.get("containerStatuses") else None),
    }


def expected_indices(job: dict[str, Any]) -> tuple[list[int], str, str]:
    """返回 (预期索引列表, completionMode, 索引来源说明)。"""
    spec = job.get("spec") or {}
    mode = spec.get("completionMode", "NonIndexed")
    completions = spec.get("completions")
    source = "spec.completions"
    if completions is None:
        completions = spec.get("parallelism")
        source = "spec.parallelism(fallback)"
    if completions is None:
        completions = 1
        source = "default(1)"
    completions = max(1, int(completions))
    return list(range(completions)), str(mode), source


def job_is_marked_complete(job: dict[str, Any]) -> bool:
    for cond in (job.get("status") or {}).get("conditions") or []:
        if cond.get("type") == "Complete" and cond.get("status") == "True":
            return True
    return False


# --------------------------------------------------------------------------- #
# 主核对
# --------------------------------------------------------------------------- #

def _report_matches_successful_pod(
    report: dict[str, Any], pod: dict[str, Any], job: dict[str, Any], index: int
) -> bool:
    job_meta = _metadata(job)
    return (
        str(report.get("pod_uid") or "") == str(_metadata(pod).get("uid") or "")
        and str(report.get("job_uid") or "") == str(job_meta.get("uid") or "")
        and str(report.get("namespace") or "") == str(job_meta.get("namespace") or "")
        and str(report.get("job_name") or "") == str(job_meta.get("name") or "")
        and int(report.get("index", -1)) == index
    )


def reconcile(
    job: dict[str, Any],
    pods: Iterable[dict[str, Any]],
    reports: Iterable[dict[str, Any]],
    *,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """对单个 Job 做完整核对，返回可直接序列化的结果字典。"""
    pods = list(pods)
    reports = list(reports)
    job_meta = _metadata(job)
    namespace = job_meta.get("namespace")
    job_name = job_meta.get("name")
    job_uid = job_meta.get("uid")

    indices, completion_mode, indices_source = expected_indices(job)
    expected_set = set(indices)
    warnings: list[str] = []
    if completion_mode != "Indexed":
        warnings.append(
            f"Job completionMode={completion_mode}，非 Indexed 模式通常没有完成索引注解，"
            "本结果按 0..completions-1 与索引注解核对，请确认目标确实是 Indexed Job。"
        )
    if job_is_marked_complete(job):
        warnings.append("Kubernetes Job 已标记 Complete；本核对仍独立校验每个预期索引的成功 Pod 与上报。")

    pods_by_uid: dict[str, dict[str, Any]] = {str(_metadata(p).get("uid")): p for p in pods if _metadata(p).get("uid")}

    index_results: list[dict[str, Any]] = []
    missing_result_indices: list[int] = []
    missing_report_pods: list[dict[str, Any]] = []
    conflicting_pods: list[dict[str, Any]] = []
    summary_conflicts: list[dict[str, Any]] = []
    # reports 是 dict 列表，单次核对内用对象 id 标记已被成功 Pod 匹配消费的上报。
    consumed_report_refs: set[int] = set()

    for index in indices:
        index_pods = [
            p for p in pods
            if pod_belongs_to_job(p, job)[0] and parse_pod_index(p) == index
        ]
        successful_pods = [p for p in index_pods if is_succeeded_pod(p)]
        pod_infos = [pod_brief(p, job) for p in index_pods]

        entry: dict[str, Any] = {
            "index": index,
            "state": "ok",
            "issues": [],
            "expected": True,
            "pods": pod_infos,
            "successful_pod_count": len(successful_pods),
            "reported_pod_count": 0,
            "summary_digest": None,
            "digest_groups": [],
        }

        if not successful_pods:
            entry["state"] = "missing_result"
            entry["issues"].append("no_successful_pod_at_index")
            missing_result_indices.append(index)
            index_results.append(entry)
            continue

        # 为每个成功 Pod 找唯一匹配的暂存摘要（当前态）。
        matched: list[tuple[dict[str, Any], dict[str, Any]]] = []
        for pod in successful_pods:
            pod_uid = str(_metadata(pod).get("uid"))
            match = None
            for report in reports:
                if _report_matches_successful_pod(report, pod, job, index):
                    match = report
                    break
            if match is None:
                missing_report_pods.append(
                    {
                        "index": index,
                        "pod_uid": pod_uid,
                        "pod_name": _metadata(pod).get("name"),
                        "reason": "no_staged_report",
                        "message": "该成功 Pod 没有匹配 UID/Job 归属/索引的上报摘要",
                    }
                )
                entry["issues"].append("missing_report")
            else:
                matched.append((pod, match))
                consumed_report_refs.add(id(match))

        entry["reported_pod_count"] = len(matched)

        # 按摘要分组，判断同索引摘要是否一致。
        groups: dict[str, list[dict[str, Any]]] = {}
        for pod, report in matched:
            digest = str(report.get("summary_digest") or "")
            groups.setdefault(digest, []).append(
                {
                    "pod_uid": _metadata(pod).get("uid"),
                    "pod_name": _metadata(pod).get("name"),
                    "report_id": report.get("event_id") or report.get("id"),
                    "last_received_at": report.get("last_received_at") or report.get("received_at"),
                }
            )
        entry["digest_groups"] = [
            {"digest": digest, "pods": group_pods} for digest, group_pods in groups.items()
        ]

        if len(groups) > 1:
            entry["state"] = "conflict" if not entry["issues"] else "missing_reports_and_conflict"
            entry["issues"].append("summary_digest_conflict")
            conflict_groups = []
            for group_idx, (digest, group_pods) in enumerate(groups.items()):
                conflict_groups.append(
                    {
                        "digest": digest,
                        "group": f"index-{index}-digest-{group_idx}",
                        "pods": group_pods,
                    }
                )
                for gp in group_pods:
                    conflicting_pods.append(
                        {
                            "index": index,
                            "pod_uid": gp["pod_uid"],
                            "pod_name": gp["pod_name"],
                            "reported_digest": digest,
                            "conflict_group": f"index-{index}-digest-{group_idx}",
                        }
                    )
            summary_conflicts.append({"index": index, "digest_groups": conflict_groups})
        elif len(groups) == 1:
            only_digest = next(iter(groups))
            entry["summary_digest"] = only_digest
            if entry["state"] != "missing_reports_and_conflict":
                entry["state"] = "ok" if "missing_report" not in entry["issues"] else "missing_reports"
        else:
            entry["state"] = "missing_reports"

        index_results.append(entry)

    # 预期之外的索引（样例数据漂移/多余分片），仅作异常提示。
    unexpected_indices = sorted(
        {
            parse_pod_index(p)
            for p in pods
            if pod_belongs_to_job(p, job)[0]
            and parse_pod_index(p) is not None
            and parse_pod_index(p) not in expected_set
        }
    )
    if unexpected_indices:
        warnings.append(f"发现 Job 预期范围之外的索引 Pod: {unexpected_indices}")

    # 未被成功 Pod 消费的上报，逐条给出原因，便于发布工程师追查。
    unmatched_reports: list[dict[str, Any]] = []
    for report in reports:
        if id(report) in consumed_report_refs:
            continue

        r_pod_uid = str(report.get("pod_uid") or "")
        r_index = report.get("index")
        pod = pods_by_uid.get(r_pod_uid)
        reason: str
        if pod is None:
            reason = "pod_uid_not_found"
            detail = "上报 Pod UID 不在 Kubernetes 返回的 Pod 列表中"
        elif not pod_belongs_to_job(pod, job)[0]:
            reason = "job_ownership_mismatch"
            detail = "该 Pod 的 ownerReferences/controller-uid 与当前 Job UID 不符"
        elif str(report.get("job_uid") or "") != str(job_uid or ""):
            reason = "job_uid_mismatch"
            detail = f"上报 job_uid={report.get('job_uid')} 与 Job UID={job_uid} 不符"
        else:
            pod_index = parse_pod_index(pod)
            if pod_index is None:
                reason = "index_annotation_missing"
                detail = "Kubernetes Pod 缺少完成索引注解"
            elif pod_index != int(r_index or -1):
                reason = "index_mismatch"
                detail = f"上报索引 {r_index} 与 Pod 注解索引 {pod_index} 不一致"
            elif int(r_index or -1) not in expected_set:
                reason = "index_outside_expected_range"
                detail = f"索引 {r_index} 不在 Job 预期索引 {indices} 内"
            elif not is_succeeded_pod(pod):
                reason = "pod_not_successful"
                detail = f"Pod 状态为 {(pod.get('status') or {}).get('phase')}，非 Succeeded"
            else:
                reason = "not_counted"
                detail = "报告未被计入（请检查匹配条件）"
        unmatched_reports.append(
            {
                "report_id": report.get("event_id") or report.get("id"),
                "event_count": report.get("event_count"),
                "namespace": report.get("namespace"),
                "job_name": report.get("job_name"),
                "job_uid": report.get("job_uid"),
                "pod_name": report.get("pod_name"),
                "pod_uid": r_pod_uid,
                "index": r_index,
                "reported_digest": report.get("summary_digest"),
                "reason": reason,
                "message": detail,
            }
        )

    has_missing_result = bool(missing_result_indices)
    has_missing_reports = bool(missing_report_pods)
    has_conflict = bool(conflicting_pods)

    if has_conflict:
        status = STATUS_CONFLICT
        gate = GATE_BLOCK
        message = (
            f"索引 {sorted({c['index'] for c in summary_conflicts})} 存在同索引摘要冲突，"
            "结果不一致，禁止放行；请核对重试/重复成功 Pod 的摘要来源。"
        )
    elif has_missing_result or has_missing_reports:
        status = STATUS_INCOMPLETE
        gate = GATE_BLOCK
        parts = []
        if has_missing_result:
            parts.append(f"缺成功 Pod 的索引 {missing_result_indices}")
        if has_missing_reports:
            parts.append(f"{len(missing_report_pods)} 个成功 Pod 缺报摘要")
        message = "分片结果不齐：" + "；".join(parts) + "。"
    else:
        status = STATUS_COMPLETE_CONSISTENT
        gate = GATE_ALLOW
        message = (
            f"全部 {len(indices)} 个预期索引均有成功 Pod，且所有成功 Pod 报齐、摘要一致，"
            "结果齐且一致，可放行。"
        )

    ok_indices = sum(1 for e in index_results if e["state"] == "ok")
    return {
        "schema_version": "1",
        "generated_at": generated_at or utc_now_iso(),
        "namespace": namespace,
        "job_name": job_name,
        "job_uid": job_uid,
        "completion_mode": completion_mode,
        "expected_indices_source": indices_source,
        "job_marked_complete": job_is_marked_complete(job),
        "verification_status": status,
        "gate_decision": gate,
        "message": message,
        "expected_indices": indices,
        "expected_indices_count": len(indices),
        "ok_index_count": ok_indices,
        "indices": index_results,
        "missing_result_indices": missing_result_indices,
        "missing_report_pods": missing_report_pods,
        "summary_conflicts": summary_conflicts,
        "conflicting_pods": conflicting_pods,
        "unmatched_reports": unmatched_reports,
        "unexpected_indices": unexpected_indices,
        "warnings": warnings,
        "counts": {
            "expected_indices": len(indices),
            "ok_indices": ok_indices,
            "missing_result_indices": len(missing_result_indices),
            "missing_report_pods": len(missing_report_pods),
            "conflicting_pods": len(conflicting_pods),
            "summary_conflict_indices": len(summary_conflicts),
            "unmatched_reports": len(unmatched_reports),
            "staged_reports_scanned": len(reports),
            "kubernetes_pods_scanned": len(pods),
        },
    }
