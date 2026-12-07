"""核对纯逻辑与编排层测试。"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.k8s_client import ControlPlaneUnavailable, JobNotFound
from app.reconcile import (
    GATE_ALLOW,
    GATE_BLOCK,
    GATE_UNVERIFIED,
    STATUS_COMPLETE_CONSISTENT,
    STATUS_CONFLICT,
    STATUS_INCOMPLETE,
    STATUS_PENDING,
    reconcile,
)
from app.service import run_verification
from mock_k8s.seeds import build_state

from .factories import FakeK8s, make_job, make_pod, make_report

D0 = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
D1 = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
D2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
DA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
DB = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
D9 = "sha256:9999999999999999999999999999999999999999999999999999999999999999"


def _three_good_pods() -> list[dict]:
    return [
        make_pod(uid="p0", index=0),
        make_pod(uid="p1", index=1),
        make_pod(uid="p2", index=2),
    ]


def _three_good_reports() -> list[dict]:
    return [
        make_report(pod_uid="p0", index=0, digest=D0),
        make_report(pod_uid="p1", index=1, digest=D1),
        make_report(pod_uid="p2", index=2, digest=D2),
    ]


def test_all_complete_and_consistent():
    result = reconcile(make_job(), _three_good_pods(), _three_good_reports())
    assert result["verification_status"] == STATUS_COMPLETE_CONSISTENT
    assert result["gate_decision"] == GATE_ALLOW
    assert result["missing_result_indices"] == []
    assert result["missing_report_pods"] == []
    assert result["conflicting_pods"] == []
    assert all(e["state"] == "ok" for e in result["indices"])
    assert result["counts"]["ok_indices"] == 3


def test_missing_result_index_even_when_job_complete():
    job = make_job(complete=True)  # Job 已 Complete
    pods = [
        make_pod(uid="p0", index=0),
        make_pod(uid="p1", index=1),
        make_pod(uid="p2", index=2, phase="Failed", exit_code=2),
    ]
    reports = [
        make_report(pod_uid="p0", index=0, digest=D0),
        make_report(pod_uid="p1", index=1, digest=D1),
        # 失败 Pod 不应有成功计数；即使有上报也不会把索引 2 变成满足
        make_report(pod_uid="p2", index=2, digest=D2),
    ]
    result = reconcile(job, pods, reports)
    assert result["verification_status"] == STATUS_INCOMPLETE
    assert result["gate_decision"] == GATE_BLOCK
    assert result["missing_result_indices"] == [2]
    assert result["job_marked_complete"] is True
    # 失败 Pod 的上报归类为 pod_not_successful，而不是补全索引
    reasons = {(u["pod_uid"], u["reason"]) for u in result["unmatched_reports"]}
    assert ("p2", "pod_not_successful") in reasons


def test_missing_report_for_successful_pod():
    result = reconcile(make_job(), _three_good_pods(), _three_good_reports()[:2])
    assert result["verification_status"] == STATUS_INCOMPLETE
    assert len(result["missing_report_pods"]) == 1
    miss = result["missing_report_pods"][0]
    assert miss["index"] == 2 and miss["pod_uid"] == "p2"
    assert result["indices"][2]["state"] == "missing_reports"


def test_same_index_two_success_conflict():
    job = make_job(completions=2)
    pods = [
        make_pod(uid="a", name="j-0-a", index=0),
        make_pod(uid="b", name="j-0-b", index=0),
        make_pod(uid="p1", index=1),
    ]
    reports = [
        make_report(pod_uid="a", index=0, digest=DA, pod_name="j-0-a"),
        make_report(pod_uid="b", index=0, digest=DB, pod_name="j-0-b"),
        make_report(pod_uid="p1", index=1, digest=D1),
    ]
    result = reconcile(job, pods, reports)
    assert result["verification_status"] == STATUS_CONFLICT
    assert result["gate_decision"] == GATE_BLOCK
    assert {c["pod_uid"] for c in result["conflicting_pods"]} == {"a", "b"}
    conflict = result["summary_conflicts"][0]
    assert conflict["index"] == 0 and len(conflict["digest_groups"]) == 2
    assert result["indices"][0]["state"] == "conflict"


def test_same_index_two_success_same_digest_is_ok():
    """同索引多个成功 Pod（重试重复成功）只要全部报齐且摘要一致，即通过。"""
    job = make_job(completions=2)
    pods = [
        make_pod(uid="a", name="j-0-a", index=0),
        make_pod(uid="b", name="j-0-b", index=0),
        make_pod(uid="p1", index=1),
    ]
    reports = [
        make_report(pod_uid="a", index=0, digest=DA),
        make_report(pod_uid="b", index=0, digest=DA),
        make_report(pod_uid="p1", index=1, digest=D1),
    ]
    result = reconcile(job, pods, reports)
    assert result["verification_status"] == STATUS_COMPLETE_CONSISTENT
    assert result["indices"][0]["reported_pod_count"] == 2
    assert result["indices"][0]["summary_digest"] == DA


def test_failed_retry_pod_is_ignored_for_completeness():
    job = make_job(completions=1)
    pods = [
        make_pod(uid="failed", name="j-0-failed", index=0, phase="Failed", exit_code=1),
        make_pod(uid="ok", name="j-0-retry", index=0, phase="Succeeded"),
    ]
    reports = [make_report(pod_uid="ok", index=0, digest=DA)]
    result = reconcile(job, pods, reports)
    assert result["verification_status"] == STATUS_COMPLETE_CONSISTENT
    assert result["missing_report_pods"] == []
    assert result["counts"]["kubernetes_pods_scanned"] == 2


def test_report_with_unknown_pod_uid_is_unmatched():
    pods = _three_good_pods()
    reports = _three_good_reports() + [make_report(pod_uid="ghost", index=0, digest=DA)]
    result = reconcile(make_job(), pods, reports)
    assert result["verification_status"] == STATUS_COMPLETE_CONSISTENT
    unmatched = result["unmatched_reports"]
    assert any(u["pod_uid"] == "ghost" and u["reason"] == "pod_uid_not_found" for u in unmatched)


def test_pod_owned_by_other_job_not_counted():
    job = make_job(uid="current-job")
    pods = [
        make_pod(uid="p0", index=0, job_uid="other-job"),
        make_pod(uid="p1", index=1, job_uid="other-job"),
        make_pod(uid="p2", index=2, job_uid="other-job"),
    ]
    reports = _three_good_reports()
    result = reconcile(job, pods, reports)
    assert result["missing_result_indices"] == [0, 1, 2]
    assert result["verification_status"] == STATUS_INCOMPLETE


def test_report_job_uid_mismatch():
    pods = _three_good_pods()
    reports = [
        make_report(pod_uid="p0", index=0, digest=D0, job_uid="stale-job"),
        make_report(pod_uid="p1", index=1, digest=D1),
        make_report(pod_uid="p2", index=2, digest=D2),
    ]
    result = reconcile(make_job(uid="job-uid-1"), pods, reports)
    # p0 的报告因 job_uid 不符不能匹配；索引 0 的成功 Pod 变成缺报
    assert any(m["pod_uid"] == "p0" for m in result["missing_report_pods"])
    assert any(u["pod_uid"] == "p0" and u["reason"] == "job_uid_mismatch" for u in result["unmatched_reports"])


def test_index_annotation_mismatch():
    pods = [make_pod(uid="p0", index=1)]  # Pod 注解实际是索引 1
    reports = [make_report(pod_uid="p0", index=0, digest=D0)]  # 上报声称索引 0
    job = make_job(completions=1)
    result = reconcile(job, pods, reports)
    assert result["missing_result_indices"] == [0]
    assert any(u["reason"] == "index_mismatch" for u in result["unmatched_reports"])


def test_legacy_alpha_index_annotation_supported():
    pod = make_pod(uid="p0", index=0, annotation_key="batch.alpha.kubernetes.io/job-completion-index")
    result = reconcile(make_job(completions=1), [pod], [make_report(pod_uid="p0", index=0, digest=D0)])
    assert result["verification_status"] == STATUS_COMPLETE_CONSISTENT


def test_index_outside_expected_range_flagged():
    job = make_job(completions=1)
    pods = [
        make_pod(uid="p0", index=0),
        make_pod(uid="p9", index=9),
    ]
    reports = [
        make_report(pod_uid="p0", index=0, digest=D0),
        make_report(pod_uid="p9", index=9, digest=D9),
    ]
    result = reconcile(job, pods, reports)
    assert result["verification_status"] == STATUS_COMPLETE_CONSISTENT
    assert result["unexpected_indices"] == [9]
    assert any(u["reason"] == "index_outside_expected_range" and u["pod_uid"] == "p9"
               for u in result["unmatched_reports"])


def test_non_indexed_job_warns():
    job = make_job(mode="NonIndexed", completions=1)
    pod = make_pod(uid="p0", index=None, with_index_annotation=False)
    result = reconcile(job, [pod], [])
    assert any("NonIndexed" in w for w in result["warnings"])
    assert result["missing_result_indices"] == [0]


# --------------------------------------------------------------------------- #
# 编排层：失联 -> pending；Job 不存在 -> 404
# --------------------------------------------------------------------------- #

def test_service_pending_when_control_plane_unavailable(tmp_path):
    from app.db import ReportStore

    store = ReportStore(str(tmp_path / "t.db"))
    store.init_schema()
    k8s = FakeK8s(error=ControlPlaneUnavailable("connection refused", error_type="connect"))
    result, status = run_verification(store, k8s, "ns", "j", k8s_endpoint="http://k8s:8080")
    assert status == 200
    assert result["verification_status"] == STATUS_PENDING
    assert result["gate_decision"] == GATE_UNVERIFIED
    assert result["pending"] is True
    assert result["control_plane"]["reachable"] is False
    assert "失联" in result["message"]


def test_service_job_not_found_returns_404(tmp_path):
    from app.db import ReportStore

    store = ReportStore(str(tmp_path / "t.db"))
    store.init_schema()
    k8s = FakeK8s(job=None)
    result, status = run_verification(store, k8s, "ns", "missing", k8s_endpoint="http://k8s:8080")
    assert status == 404
    assert result["verification_status"] == "job_not_found"


def test_service_happy_path(tmp_path):
    from app.db import ReportStore

    store = ReportStore(str(tmp_path / "t.db"))
    store.init_schema()
    for r in _three_good_reports():
        from app.models import PodSummaryReportIn
        store.add_report(PodSummaryReportIn(
            namespace=r["namespace"], job_name=r["job_name"], job_uid=r["job_uid"],
            pod_name=r["pod_name"], pod_uid=r["pod_uid"], index=r["index"],
            summary_digest=r["summary_digest"],
        ))
    k8s = FakeK8s(job=make_job(), pods=_three_good_pods())
    result, status = run_verification(store, k8s, "ns", "j", k8s_endpoint="http://k8s:8080")
    assert status == 200
    assert result["verification_status"] == STATUS_COMPLETE_CONSISTENT
    assert result["staged_report_count"] == 3
    assert result["control_plane"]["reachable"] is True


# --------------------------------------------------------------------------- #
# 用 mock_k8s.seeds 的真实样例数据做集成核对
# --------------------------------------------------------------------------- #

def _reports_from_state(state: dict, scenario_job: str, digest_for) -> list[dict]:
    job = next(j for j in state["jobs"] if j["metadata"]["name"] == scenario_job)
    job_uid = job["metadata"]["uid"]
    reports = []
    for p in state["pods"]:
        if p["metadata"]["labels"].get("job-name") != scenario_job:
            continue
        if p["status"]["phase"] != "Succeeded":
            continue
        idx = int(p["metadata"]["annotations"]["batch.kubernetes.io/job-completion-index"])
        reports.append(make_report(
            pod_uid=p["metadata"]["uid"], index=idx,
            digest=digest_for(scenario_job, idx, p["metadata"]["name"]),
            job_uid=job_uid, job_name=scenario_job,
            namespace=p["metadata"]["namespace"], pod_name=p["metadata"]["name"],
        ))
    return reports


def test_seed_late_scenario_completes_after_all_reports():
    state = build_state("late")
    job = state["jobs"][0]
    pods = state["pods"]
    reports = _reports_from_state(state, "shard-late", lambda job, idx, name: f"digest-{idx}")
    result = reconcile(job, pods, reports)
    assert result["verification_status"] == STATUS_COMPLETE_CONSISTENT


def test_seed_retry_conflict_and_consistent_variants():
    state = build_state("retry")
    job = state["jobs"][0]
    pods = state["pods"]

    # 变体 A：两个同索引成功 Pod 摘要不同 -> 冲突
    conflict_reports = _reports_from_state(
        state, "shard-retry",
        lambda job, idx, name: f"digest-{name}",  # 每个 Pod 摘要不同
    )
    result = reconcile(job, pods, conflict_reports)
    assert result["verification_status"] == STATUS_CONFLICT
    assert len(result["conflicting_pods"]) == 2

    # 变体 B：同索引所有成功 Pod 摘要一致 -> 通过
    consistent_reports = _reports_from_state(
        state, "shard-retry",
        lambda job, idx, name: f"digest-index-{idx}",  # 同索引共享摘要
    )
    result2 = reconcile(job, pods, consistent_reports)
    assert result2["verification_status"] == STATUS_COMPLETE_CONSISTENT
    assert result2["indices"][0]["reported_pod_count"] == 2


def test_seed_gap_scenario_reports_missing_index_two():
    state = build_state("gap")
    job = state["jobs"][0]
    pods = state["pods"]
    # 只给索引 0/1 的成功 Pod 上报
    reports = [
        r for r in _reports_from_state(state, "shard-gap", lambda job, idx, name: f"g-{idx}")
        if r["index"] in (0, 1)
    ]
    result = reconcile(job, pods, reports)
    assert result["missing_result_indices"] == [2]
    assert result["job_marked_complete"] is True
    assert result["verification_status"] == STATUS_INCOMPLETE
