#!/usr/bin/env python3
"""分片核对服务的 API 请求演示 + 自测脚本（仅使用 Python 标准库）。

覆盖三个要求的场景：
  1. 迟报补齐：Job 已完成、Pod 全部成功，摘要分批上报，最后一个索引补齐后放行；
  2. 同索引重试冲突：同一索引两个成功 Pod 上报不同摘要，门禁检出冲突；
     随后同一 Pod UID 以修正摘要重新上报（upsert + 事件留痕），核对转为一致；
  3. 断连恢复：样例 K8s 端模拟失联，核对返回 pending_verification，
     失联期间摘要仍被接收暂存；恢复后重新核对即齐且一致。
另附“Job 虽 Complete 但索引缺成功 Pod”和“伪造 UID 上报不计入”的严格性检查。

环境变量：
  SHARD_API_BASE  默认 http://127.0.0.1:8000
  MOCK_BASE       默认 http://127.0.0.1:8080

退出码：0 全部断言通过；1 有断言失败或服务不可达。
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any

API_BASE = os.environ.get("SHARD_API_BASE", "http://127.0.0.1:8000").rstrip("/")
MOCK_BASE = os.environ.get("MOCK_BASE", "http://127.0.0.1:8080").rstrip("/")
NS = "release-demo"

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(condition), detail))
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {name}" + (f" -- {detail}" if detail and not condition else ""))


def digest(seed: str) -> str:
    return "sha256:" + hashlib.sha256(seed.encode("utf-8")).hexdigest()


def http_request(method: str, url: str, payload: dict[str, Any] | None = None,
                 timeout: float = 15.0) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return resp.status, json.loads(body) if body else None
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"raw": body}
    except urllib.error.URLError as exc:
        return 0, {"_transport_error": str(exc.reason)}


def wait_for(url: str, label: str, attempts: int = 60) -> None:
    print(f"等待 {label} 就绪: {url}")
    for i in range(attempts):
        status, body = http_request("GET", url, timeout=3)
        if status == 200 and isinstance(body, dict) and body.get("status") == "ok":
            print(f"  {label} 已就绪（第 {i + 1} 次探测）\n")
            return
        time.sleep(1)
    raise SystemExit(f"{label} 在 {attempts}s 内未就绪: {url}")


def banner(title: str) -> None:
    line = "=" * 78
    print(f"\n{line}\n{title}\n{line}")


def show_json(label: str, value: Any, limit: int | None = None) -> None:
    text = json.dumps(value, ensure_ascii=False, indent=2)
    if limit and len(text) > limit:
        text = text[:limit] + "\n...(输出已截断)..."
    print(f"--- {label} ---")
    print(text)
    print()


def api_post_report(report: dict[str, Any]) -> dict[str, Any]:
    print(f"-> POST {API_BASE}/api/v1/reports")
    print(f"   pod={report['pod_name']} uid={report['pod_uid']} index={report['index']} "
          f"digest={report['summary_digest'][:24]}...")
    status, body = http_request("POST", f"{API_BASE}/api/v1/reports", report)
    check("上报接收返回 201", status == 201, f"status={status} body={body}")
    if status != 201:
        show_json("上报失败响应", body)
        raise SystemExit(1)
    return body["report"]


def api_verify(job_name: str, *, verbose: bool = True) -> dict[str, Any]:
    url = f"{API_BASE}/api/v1/jobs/{NS}/{job_name}/verification"
    print(f"-> GET {url}")
    status, body = http_request("GET", url)
    check("核对请求返回 HTTP 200（待核实也是 200 业务结论）", status == 200, f"status={status}")
    if verbose:
        show_json("核对响应（关键字段）", summarize_verification(body))
    return body


def summarize_verification(v: dict[str, Any]) -> dict[str, Any]:
    """抽取核对响应的关键字段，避免演示输出过长。"""
    return {
        "verification_status": v.get("verification_status"),
        "gate_decision": v.get("gate_decision"),
        "message": v.get("message"),
        "control_plane": v.get("control_plane"),
        "expected_indices": v.get("expected_indices"),
        "missing_result_indices": v.get("missing_result_indices"),
        "missing_report_pods": v.get("missing_report_pods"),
        "summary_conflicts": v.get("summary_conflicts"),
        "conflicting_pods": v.get("conflicting_pods"),
        "unmatched_reports": v.get("unmatched_reports"),
        "indices": [
            {
                "index": e.get("index"),
                "state": e.get("state"),
                "issues": e.get("issues"),
                "successful_pod_count": e.get("successful_pod_count"),
                "reported_pod_count": e.get("reported_pod_count"),
                "summary_digest": e.get("summary_digest"),
                "digest_groups": [
                    {"digest": g["digest"], "pods": [p["pod_name"] for p in g["pods"]]}
                    for g in e.get("digest_groups", [])
                ],
            }
            for e in v.get("indices", [])
        ],
        "counts": v.get("counts"),
        "staged_report_count": v.get("staged_report_count"),
    }


def reset_scenario(scenario: str) -> dict[str, Any]:
    print(f"-> POST {MOCK_BASE}/_mock/reset?scenario={scenario}")
    status, body = http_request("POST", f"{MOCK_BASE}/_mock/reset?scenario={scenario}")
    check("样例端场景重置成功", status == 200 and body.get("reset") == scenario, f"status={status}")
    status2, _ = http_request("POST", f"{API_BASE}/api/v1/admin/reports/reset")
    check("核对服务暂存区清空成功", status2 == 200, f"status={status2}")
    return body


def state_maps(state: dict[str, Any]) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    jobs = {j["name"]: j for j in state["jobs"]}
    pods_by_job_index: dict[tuple[str, int], list[dict[str, Any]]] = {}
    for p in state["pods"]:
        idx = int(p["index"]) if p.get("index") is not None else -1
        pods_by_job_index.setdefault((p["job_name"], idx), []).append(p)
    return jobs, pods_by_job_index


def make_report(pod: dict[str, Any], job_uid: str, digest_value: str) -> dict[str, Any]:
    return {
        "namespace": pod["namespace"],
        "job_name": pod["job_name"],
        "job_uid": job_uid,
        "pod_name": pod["name"],
        "pod_uid": pod["uid"],
        "index": int(pod["index"]),
        "summary_digest": digest_value,
        "summary": {"shard": int(pod["index"]), "bytes": 1024 * (int(pod["index"]) + 1), "demo": True},
        "source": "shard-worker",
    }


# --------------------------------------------------------------------------- #
# 场景 1：迟报补齐
# --------------------------------------------------------------------------- #

def scenario_late() -> None:
    banner("场景 1 / 3：迟报补齐（Job 已 Complete，摘要分批到达）")
    state = reset_scenario("late")
    jobs, pods_idx = state_maps(state)
    job_uid = jobs["shard-late"]["uid"]

    d0 = digest("shard-late:index-0:output-v1")
    d1 = digest("shard-late:index-1:output-v1")
    d2 = digest("shard-late:index-2:output-v1")

    p0 = pods_idx[("shard-late", 0)][0]
    p1 = pods_idx[("shard-late", 1)][0]
    p2 = pods_idx[("shard-late", 2)][0]
    check("样例数据：late 三个索引均有 Succeeded Pod",
          all(pods_idx[("shard-late", i)][0]["phase"] == "Succeeded" for i in range(3)))
    check("样例数据：late Job 已标记 Complete", jobs["shard-late"]["status"]["conditions"][0]["status"] == "True")

    print("\n-- 第一批：只上报索引 0、1 的摘要（索引 2 的 Pod 已成功但摘要迟报）--")
    api_post_report(make_report(p0, job_uid, d0))
    api_post_report(make_report(p1, job_uid, d1))

    v = api_verify("shard-late")
    check("迟报阶段结论为 incomplete", v.get("verification_status") == "incomplete",
          f"got {v.get('verification_status')}")
    check("三个预期索引都有成功 Pod，故无缺结果索引", v.get("missing_result_indices") == [])
    missing_uids = [p["pod_uid"] for p in v.get("missing_report_pods", [])]
    check("缺报 Pod 恰好是索引 2 的成功 Pod", missing_uids == [p2["uid"]], f"missing={missing_uids}")
    check("门禁决定 RELEASE_BLOCKED", v.get("gate_decision") == "RELEASE_BLOCKED")

    print("\n-- 第二批：索引 2 摘要补齐 --")
    api_post_report(make_report(p2, job_uid, d2))
    v2 = api_verify("shard-late")
    check("补齐后结论为 complete_consistent", v2.get("verification_status") == "complete_consistent",
          f"got {v2.get('verification_status')}")
    check("补齐后门禁 RELEASE_ALLOWED", v2.get("gate_decision") == "RELEASE_ALLOWED")
    digests = {e["index"]: e.get("summary_digest") for e in v2.get("indices", [])}
    check("各索引摘要与上报一致", digests == {0: d0, 1: d1, 2: d2}, f"digests={digests}")
    check("无缺报/冲突/未匹配",
          v2.get("counts", {}).get("missing_report_pods") == 0
          and v2.get("counts", {}).get("conflicting_pods") == 0
          and v2.get("counts", {}).get("unmatched_reports") == 0)


# --------------------------------------------------------------------------- #
# 场景 2：同索引重试冲突
# --------------------------------------------------------------------------- #

def scenario_retry_conflict() -> None:
    banner("场景 2 / 3：同索引重试冲突（索引 0 两个成功 Pod 摘要不一致）")
    state = reset_scenario("retry")
    jobs, pods_idx = state_maps(state)
    job_uid = jobs["shard-retry"]["uid"]

    idx0_pods = sorted(pods_idx[("shard-retry", 0)], key=lambda p: p["name"])
    success_0 = [p for p in idx0_pods if p["phase"] == "Succeeded"]
    failed_0 = [p for p in idx0_pods if p["phase"] == "Failed"]
    p1 = pods_idx[("shard-retry", 1)][0]
    check("样例数据：索引 0 有两个 Succeeded Pod（a/b）和一个 Failed Pod",
          len(success_0) == 2 and len(failed_0) == 1,
          f"success={[p['name'] for p in success_0]} failed={[p['name'] for p in failed_0]}")
    pa, pb = success_0  # shard-retry-0-a, shard-retry-0-b

    da = digest("shard-retry-0:attempt-a:canonical-output")
    db_conflict = digest("shard-retry-0:attempt-b:stale-different-output")
    d1 = digest("shard-retry-1:output-v1")

    print("\n-- 两个同索引成功 Pod 分别上报不同摘要，索引 1 正常上报 --")
    api_post_report(make_report(pa, job_uid, da))
    api_post_report(make_report(pb, job_uid, db_conflict))
    api_post_report(make_report(p1, job_uid, d1))

    v = api_verify("shard-retry")
    check("冲突阶段结论为 conflict", v.get("verification_status") == "conflict",
          f"got {v.get('verification_status')}")
    check("门禁 RELEASE_BLOCKED", v.get("gate_decision") == "RELEASE_BLOCKED")
    conflict_uids = {c["pod_uid"] for c in v.get("conflicting_pods", [])}
    check("冲突 Pod 恰好是同索引的 a/b 两个成功 Pod",
          conflict_uids == {pa["uid"], pb["uid"]}, f"uids={conflict_uids}")
    conflicts = v.get("summary_conflicts", [])
    check("冲突定位到索引 0 且有两个摘要分组",
          len(conflicts) == 1 and conflicts[0]["index"] == 0
          and len(conflicts[0]["digest_groups"]) == 2,
          f"conflicts={conflicts}")
    check("Failed 重试 Pod 不计入、也不产生缺报",
          all(m["pod_uid"] != failed_0[0]["uid"] for m in v.get("missing_report_pods", []))
          and v.get("counts", {}).get("missing_report_pods") == 0)

    print("\n-- 处置：重试 Pod(b) 以同一 pod_uid 重新上报修正摘要（upsert，事件留痕）--")
    corrected = make_report(pb, job_uid, da)
    stored = api_post_report(corrected)
    check("重复上报后 event_count 累计为 2", stored.get("event_count") == 2,
          f"event_count={stored.get('event_count')}")

    status, events = http_request("GET", f"{API_BASE}/api/v1/report-events?pod_uid={pb['uid']}")
    check("上报事件历史保留 2 条", status == 200 and events.get("count") == 2,
          f"events={events.get('count') if isinstance(events, dict) else events}")

    v2 = api_verify("shard-retry")
    check("修正后结论转为 complete_consistent", v2.get("verification_status") == "complete_consistent",
          f"got {v2.get('verification_status')}")
    idx0 = next(e for e in v2["indices"] if e["index"] == 0)
    check("索引 0 摘要统一为修正后的 da", idx0.get("summary_digest") == da,
          f"digest={idx0.get('summary_digest')}")
    check("修正后门禁 RELEASE_ALLOWED", v2.get("gate_decision") == "RELEASE_ALLOWED")


# --------------------------------------------------------------------------- #
# 场景 3：断连恢复
# --------------------------------------------------------------------------- #

def scenario_disconnect_recovery() -> None:
    banner("场景 3 / 3：控制面断连 -> 待核实且仍可接收摘要 -> 恢复后核对一致")
    state = reset_scenario("late")
    jobs, pods_idx = state_maps(state)
    job_uid = jobs["shard-late"]["uid"]
    p0 = pods_idx[("shard-late", 0)][0]
    p1 = pods_idx[("shard-late", 1)][0]
    p2 = pods_idx[("shard-late", 2)][0]
    d0 = digest("shard-late:index-0:output-v1")
    d1 = digest("shard-late:index-1:output-v1")
    d2 = digest("shard-late:index-2:output-v1")

    print("\n-- 断连前先暂存索引 0 的摘要 --")
    api_post_report(make_report(p0, job_uid, d0))

    print(f"\n-> POST {MOCK_BASE}/_mock/outage {{\"outage\": true}}  （模拟 K8s 控制面失联）")
    status, body = http_request("POST", f"{MOCK_BASE}/_mock/outage", {"outage": True})
    check("样例端进入 outage", status == 200 and body.get("outage") is True, f"status={status} body={body}")
    time.sleep(0.5)

    v = api_verify("shard-late", verbose=True)
    check("失联时核对结论为 pending_verification", v.get("verification_status") == "pending_verification",
          f"got {v.get('verification_status')}")
    check("失联时门禁为 UNVERIFIED（不放行也不误判）", v.get("gate_decision") == "UNVERIFIED")
    cp = v.get("control_plane") or {}
    check("响应标明 control_plane.reachable=false 并给出错误", cp.get("reachable") is False and bool(cp.get("error")),
          f"control_plane={cp}")
    check("待核实响应仍带回已暂存报告数", v.get("staged_report_count") == 1,
          f"staged={v.get('staged_report_count')}")

    print("\n-- 失联期间 Pod 继续上报索引 1、2 的摘要，服务仍须接收并暂存 --")
    api_post_report(make_report(p1, job_uid, d1))
    api_post_report(make_report(p2, job_uid, d2))
    status, listed = http_request(
        "GET", f"{API_BASE}/api/v1/reports?namespace={NS}&job_name=shard-late"
    )
    check("失联期间暂存区累计 3 条摘要", status == 200 and listed.get("count") == 3,
          f"count={listed.get('count') if isinstance(listed, dict) else listed}")

    print(f"\n-> POST {MOCK_BASE}/_mock/outage {{\"outage\": false}}  （控制面恢复）")
    status, body = http_request("POST", f"{MOCK_BASE}/_mock/outage", {"outage": False})
    check("样例端退出 outage", status == 200 and body.get("outage") is False, f"body={body}")

    v2 = api_verify("shard-late")
    check("恢复后核对为 complete_consistent", v2.get("verification_status") == "complete_consistent",
          f"got {v2.get('verification_status')}")
    check("恢复后门禁 RELEASE_ALLOWED", v2.get("gate_decision") == "RELEASE_ALLOWED")
    check("失联期间暂存的 3 条摘要全部参与核对", v2.get("counts", {}).get("staged_reports_scanned") == 3)
    check("控制面状态恢复 reachable=true", (v2.get("control_plane") or {}).get("reachable") is True)


# --------------------------------------------------------------------------- #
# 附加规则检查：Job Complete 但索引缺成功 Pod；伪造 UID 不计入
# --------------------------------------------------------------------------- #

def scenario_extra_rules() -> None:
    banner("附加检查：Job 已 Complete 仍逐索引核验；UID/归属不符的上报不计入")
    state = reset_scenario("gap")
    jobs, pods_idx = state_maps(state)
    job_uid = jobs["shard-gap"]["uid"]
    check("样例数据：gap Job 状态为 Complete", jobs["shard-gap"]["status"]["conditions"][0]["status"] == "True")
    check("样例数据：gap 索引 2 的 Pod 为 Failed", pods_idx[("shard-gap", 2)][0]["phase"] == "Failed")

    api_post_report(make_report(pods_idx[("shard-gap", 0)][0], job_uid, digest("gap:0")))
    api_post_report(make_report(pods_idx[("shard-gap", 1)][0], job_uid, digest("gap:1")))

    print("\n-- 伪造一条 pod_uid 在 K8s 中不存在、却声称索引 2 的上报 --")
    ghost = make_report(pods_idx[("shard-gap", 2)][0], job_uid, digest("gap:2:ghost"))
    ghost["pod_uid"] = "ffffffff-0000-4000-8000-ffffffffffff"
    ghost["pod_name"] = "shard-gap-2-ghost"
    api_post_report(ghost)

    v = api_verify("shard-gap")
    check("结论 incomplete", v.get("verification_status") == "incomplete", f"got {v.get('verification_status')}")
    check("即使 Job Complete，缺成功 Pod 的索引 2 仍被列出",
          v.get("missing_result_indices") == [2], f"missing={v.get('missing_result_indices')}")
    check("索引 2 没有成功 Pod，因此不存在缺报 Pod 条目", v.get("missing_report_pods") == [])
    unmatched = v.get("unmatched_reports", [])
    check("伪造 UID 上报被列为 unmatched_reports 且原因 pod_uid_not_found",
          any(u.get("pod_uid") == ghost["pod_uid"] and u.get("reason") == "pod_uid_not_found" for u in unmatched),
          f"unmatched={unmatched}")
    check("伪造上报没有让索引 2 变成已满足", 2 in v.get("missing_result_indices", []))


def main() -> int:
    print("Shard Gate 分片核对演示")
    print(f"  API  : {API_BASE}")
    print(f"  Mock : {MOCK_BASE}")
    wait_for(f"{API_BASE}/healthz", "核对服务 FastAPI")
    wait_for(f"{MOCK_BASE}/healthz", "本地 Kubernetes 样例端")

    status, meta = http_request("GET", f"{API_BASE}/api/v1/meta")
    if status == 200:
        print("服务规则元数据:")
        for rule in meta.get("rules", []):
            print(f"  - {rule}")
        print()

    try:
        scenario_late()
        scenario_retry_conflict()
        scenario_disconnect_recovery()
        scenario_extra_rules()
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 - 演示脚本需要汇总所有失败
        print(f"\n演示脚本异常: {type(exc).__name__}: {exc}")
        CHECKS.append(("演示脚本无异常", False, repr(exc)))

    banner("演示断言汇总")
    passed = sum(1 for _, ok, _ in CHECKS if ok)
    failed = sum(1 for _, ok, _ in CHECKS if not ok)
    for name, ok, detail in CHECKS:
        if not ok:
            print(f"  FAIL: {name} {detail}")
    print(f"\n合计 {len(CHECKS)} 项断言：通过 {passed}，失败 {failed}")
    if failed == 0:
        print("ALL DEMO CHECKS PASSED ✅  （迟报补齐 / 重试冲突 / 断连恢复 均符合预期）")
        return 0
    print("DEMO CHECKS FAILED ❌")
    return 1


if __name__ == "__main__":
    sys.exit(main())
