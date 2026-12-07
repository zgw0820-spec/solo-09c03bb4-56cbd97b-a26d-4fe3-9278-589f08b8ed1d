#!/usr/bin/env python3
"""并行名额交接 API 的端到端演示 + 断言脚本（仅使用 Python 标准库）。

围绕紧急发版场景演示新交接能力的完整规则：

  第一幕（规定动作）：
    1. handover 样例场景：源 low-priority-build（parallelism=6，5 个 Running Pod，
       其中两个被置为“退出中”延迟退出）与目标 artifact-check（parallelism=2）；
    2. POST /api/v1/handovers 提交操作号 HO-DEMO-001、名额数 4、batch_size=1
       及源/目标 ns/name/UID，首批立即转入 1 个名额；
    3. 注入“目标提额 PATCH 回包延迟 8s（写入已生效）”故障，下一批目标写入
       触发客户端回包超时 -> 响应 status=awaiting_confirmation、已转不计数；
    4. 再次 advance：服务按集群实况对账，发现目标已提额，确认该批且只计一次；
    5. 观察“退出中的 Pod 也算占用”：源降到 parallelism=3 时未结束 Pod 仍有 5 个，
       occupied_slots=max(3,5)=5；两个 Pod 延迟退出完成后占用回落；
    6. 最后一批转完：已转 4/4、待转 0，源 6->2（始终 >=1），目标 2->6；
    7. 同号同参重放不重复计数；同号换参数 409 拒绝。

  第二幕（互斥与停止）：
    8. 活动交接持有 Job 锁时，另一操作号对同一源 Job 发起交接 -> 409；
    9. 样例端把源 Job 换 UID（删除重建模拟）后 advance -> status=stopped、
       stop_reason=source_uid_changed，锁释放；
    10. 用新 UID 建立新交接成功（停止后可在新对象上继续）。

环境变量：
  SHARD_API_BASE          默认 http://127.0.0.1:8000
  MOCK_BASE               默认 http://127.0.0.1:8080
  HANDOVER_FAULT_DELAY    目标 PATCH 回包延迟秒数（默认按 API 写超时自动取 >=8）

退出码：0 全部断言通过；1 有断言失败或服务不可达。
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any

API_BASE = os.environ.get("SHARD_API_BASE", "http://127.0.0.1:8000").rstrip("/")
MOCK_BASE = os.environ.get("MOCK_BASE", "http://127.0.0.1:8080").rstrip("/")
FAULT_DELAY_ENV = os.environ.get("HANDOVER_FAULT_DELAY")
NS = "release-demo"
SRC_NAME = "low-priority-build"
TGT_NAME = "artifact-check"
OP_MAIN = "HO-DEMO-001"
OP_LOCK = "HO-DEMO-LOCK-001"
OP_OTHER = "HO-DEMO-LOCK-002"
OP_NEW = "HO-DEMO-NEW-UID"

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(condition), detail))
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {name}" + (f" -- {detail}" if detail and not condition else ""))


def http_request(
    method: str, url: str, payload: dict[str, Any] | None = None, timeout: float = 30.0
) -> tuple[int, Any]:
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
    print("\n" + "=" * 80 + f"\n{title}\n" + "=" * 80)


def show(label: str, value: Any, limit: int = 2200) -> None:
    text = json.dumps(value, ensure_ascii=False, indent=2)
    if len(text) > limit:
        text = text[:limit] + "\n...(输出已截断)..."
    print(f"--- {label} ---\n{text}\n")


def brief(snap: dict[str, Any]) -> dict[str, Any]:
    return {
        "operation_id": snap.get("operation_id"),
        "status": snap.get("status"),
        "amount": snap.get("amount"),
        "transferred": snap.get("transferred"),
        "pending": snap.get("pending"),
        "confirmation_pending": snap.get("confirmation_pending"),
        "source": snap.get("source"),
        "target": snap.get("target"),
        "stop_reason": snap.get("stop_reason"),
        "last_error": (snap.get("last_error") or "")[:160],
        "steps": [
            {
                "seq": s["seq"], "slots": s["slots"], "status": s["status"],
                "source_leg": s.get("source_leg"), "target_leg": s.get("target_leg"),
            }
            for s in snap.get("steps", [])
        ],
        "message": snap.get("message"),
    }


def reset_environment() -> dict[str, Any]:
    print(f"-> POST {MOCK_BASE}/_mock/reset?scenario=handover")
    status, body = http_request("POST", f"{MOCK_BASE}/_mock/reset?scenario=handover")
    check("样例端重置 handover 场景成功", status == 200 and body.get("reset") == "handover",
          f"status={status} body={str(body)[:200]}")
    status2, body2 = http_request("POST", f"{API_BASE}/api/v1/admin/handovers/reset")
    check("交接单管理重置成功", status2 == 200 and isinstance(body2, dict)
          and body2.get("deleted_handovers", 0) >= 0, f"status={status2} body={body2}")
    status3, state = http_request("GET", f"{MOCK_BASE}/_mock/state")
    check("样例状态可读", status3 == 200 and isinstance(state, dict), f"status={status3}")
    return state


def job_ref(state: dict[str, Any], name: str) -> dict[str, Any]:
    job = next(j for j in state["jobs"] if j["name"] == name)
    return {"namespace": job["namespace"], "name": job["name"], "uid": job["uid"],
            "parallelism": job["parallelism"], "resourceVersion": job.get("resourceVersion")}


def post_handover(payload: dict[str, Any], timeout: float = 30.0) -> tuple[int, dict[str, Any]]:
    print(f"-> POST {API_BASE}/api/v1/handovers  op={payload.get('operation_id')} "
          f"amount={payload.get('amount')} batch={payload.get('batch_size')}")
    return http_request("POST", f"{API_BASE}/api/v1/handovers", payload, timeout=timeout)


def advance(op: str, payload: dict[str, Any] | None = None, timeout: float = 30.0) -> tuple[int, dict[str, Any]]:
    print(f"-> POST {API_BASE}/api/v1/handovers/{op}/advance")
    return http_request("POST", f"{API_BASE}/api/v1/handovers/{op}/advance",
                        payload if payload is not None else {}, timeout=timeout)


def main() -> int:
    print("Shard Gate 并行名额交接演示")
    print(f"  API  : {API_BASE}")
    print(f"  Mock : {MOCK_BASE}")
    wait_for(f"{API_BASE}/healthz", "核对服务 FastAPI")
    wait_for(f"{MOCK_BASE}/healthz", "本地 Kubernetes 样例端")

    status, meta = http_request("GET", f"{API_BASE}/api/v1/meta")
    write_timeout = float((meta or {}).get("k8s_write_timeout_seconds", 4.0)) if status == 200 else 4.0
    print(f"API 写超时 K8S_WRITE_TIMEOUT_SECONDS={write_timeout}s")
    if FAULT_DELAY_ENV:
        fault_delay = float(FAULT_DELAY_ENV)
    else:
        # 保证客户端一定先超时，同时故障线程不会拖太久。
        fault_delay = min(20.0, max(8.0, write_timeout + 3.0))
    print(f"目标 PATCH 回包延迟故障设置为 {fault_delay}s（写入先生效、回包后延迟）\n")

    # =================================================================== #
    # 第一幕：延迟退出 + 目标提额回包超时 + 分批对账
    # =================================================================== #
    banner("第一幕：4 个名额分 4 批调拨；演示 Pod 延迟退出占用口径与目标提额回包超时待确认")
    state = reset_environment()
    src = job_ref(state, SRC_NAME)
    tgt = job_ref(state, TGT_NAME)
    print(f"源 Job: {src}")
    print(f"目标 Job: {tgt}")
    check("初始源 parallelism=6", src["parallelism"] == 6, f"cap={src['parallelism']}")
    check("初始目标 parallelism=2", tgt["parallelism"] == 2, f"cap={tgt['parallelism']}")
    src_job_state = next(j for j in state["jobs"] if j["name"] == SRC_NAME)
    tgt_job_state = next(j for j in state["jobs"] if j["name"] == TGT_NAME)
    check("源/目标 Job 均无 Complete/Failed 终态条件（在运行）",
          not any(c.get("type") in ("Complete", "Failed") and str(c.get("status")).lower() == "true"
                  for j in (src_job_state, tgt_job_state) for c in (j.get("status") or {}).get("conditions") or []))

    # -- 把源的 low-build-3 / low-build-4 置为退出中（延迟退出窗口）--
    for pod_name in ("low-build-3", "low-build-4"):
        st, body = http_request("POST",
                                f"{MOCK_BASE}/_mock/pods/{NS}/{pod_name}/terminate",
                                {"delay_seconds": 0})
        check(f"触发 {pod_name} 延迟退出（terminating）", st == 200 and body.get("terminating") is True,
              f"status={st} body={body}")
    state = http_request("GET", f"{MOCK_BASE}/_mock/state")[1]
    term_pods = [p for p in state["pods"] if p["job_name"] == SRC_NAME and p.get("terminating")]
    check("样例状态中恰有 2 个源 Pod 处于退出中且相位仍 Running",
          len(term_pods) == 2 and all(p["phase"] == "Running" and p.get("deletion_timestamp")
                                      for p in term_pods),
          f"terminating={[(p['name'], p['phase']) for p in term_pods]}")

    payload = {
        "operation_id": OP_MAIN,
        "amount": 4,
        "batch_size": 1,
        "source": {"namespace": NS, "name": SRC_NAME, "uid": src["uid"]},
        "target": {"namespace": NS, "name": TGT_NAME, "uid": tgt["uid"]},
    }

    print("\n-- 批次 1：创建交接单并立即转 1 个名额 --")
    st, snap = post_handover(payload)
    check("创建交接返回 HTTP 200", st == 200, f"status={st} body={str(snap)[:300]}")
    check("首批后状态 in_progress", snap.get("status") == "in_progress", f"status={snap.get('status')}")
    check("响应列出已转=1、待转=3", snap.get("transferred") == 1 and snap.get("pending") == 3,
          f"transferred={snap.get('transferred')} pending={snap.get('pending')}")
    check("源上限 6->5（按批降限，未破保底）", snap["source"]["parallelism"] == 5,
          f"src cap={snap['source']['parallelism']}")
    check("目标上限 2->3（接收源腾出的名额）", snap["target"]["parallelism"] == 3,
          f"tgt cap={snap['target']['parallelism']}")
    occ1 = snap["source"].get("occupancy") or {}
    check("批次1占用快照：未结束 Pod=5、退出中=2、occupied=max(5,5)=5",
          occ1.get("non_terminated_pod_count") == 5 and occ1.get("terminating_pod_count") == 2
          and occ1.get("occupied_slots") == 5, f"occupancy={occ1}")
    check("首批步骤 committed 且双腿 applied",
          len(snap.get("steps", [])) == 1 and snap["steps"][0]["status"] == "committed"
          and snap["steps"][0]["source_leg"].get("state") == "applied"
          and snap["steps"][0]["target_leg"].get("state") == "applied")
    show("批次1响应（关键字段）", brief(snap))

    print(f"\n-- 注入故障：目标 Job 下一次 PATCH 应用后延迟 {fault_delay}s 回包 --")
    st, fault = http_request("POST", f"{MOCK_BASE}/_mock/faults/patch-delay", {
        "namespace": NS, "name": TGT_NAME, "delay_seconds": fault_delay, "once": True,
    })
    check("PATCH 延迟故障已注入", st == 200 and fault.get("patch_delay") == f"{NS}/{TGT_NAME}",
          f"status={st} body={fault}")

    print("-- 批次 2：目标提额写入回包超时 -> 必须标为待确认、已转不计数 --")
    t0 = time.monotonic()
    st, snap2 = advance(OP_MAIN, {})
    elapsed = time.monotonic() - t0
    check("超时批次请求仍返回 HTTP 200（业务状态在 body）", st == 200, f"status={st}")
    check(f"客户端在故障回包前超时返回（elapsed={elapsed:.1f}s < delay={fault_delay}s）",
          elapsed < fault_delay - 0.5, f"elapsed={elapsed:.1f}")
    check("交接状态=awaiting_confirmation（待确认）",
          snap2.get("status") == "awaiting_confirmation" and snap2.get("confirmation_pending") is True,
          f"status={snap2.get('status')} pending_flag={snap2.get('confirmation_pending')}")
    check("超时批次未计数：已转仍为 1、待转仍为 3",
          snap2.get("transferred") == 1 and snap2.get("pending") == 3,
          f"transferred={snap2.get('transferred')}")
    step2 = snap2["steps"][-1]
    check("批次2步骤状态 uncertain，目标腿 error_type=write_timeout",
          step2["status"] == "uncertain"
          and step2["target_leg"].get("state") == "uncertain"
          and step2["target_leg"].get("error_type") == "write_timeout",
          f"step={step2}")
    check("批次2源腿已确认 applied（源已 5->4）",
          step2["source_leg"].get("state") == "applied" and snap2["source"]["parallelism"] == 4,
          f"source={snap2['source']}")
    # 关键：mock 在延迟回包前已经应用了目标提额
    st, state_now = http_request("GET", f"{MOCK_BASE}/_mock/state")
    tgt_now = next(j for j in state_now["jobs"] if j["name"] == TGT_NAME)
    check("集群侧目标 parallelism 实际已为 4（写入生效、仅回包超时）",
          tgt_now["parallelism"] == 4, f"tgt cap={tgt_now['parallelism']}")
    show("超时待确认响应（关键字段）", brief(snap2))

    print("-- 续办对账：再次 advance，服务读集群确认目标已提额，批次2只计一次 --")
    st, snap3 = advance(OP_MAIN, {})
    check("对账推进返回 200", st == 200, f"status={st}")
    check("批次2对账后 committed，目标腿 via=observed_reconcile（未重复写入）",
          snap3["steps"][-1]["status"] == "committed"
          and snap3["steps"][-1]["target_leg"].get("via") == "observed_reconcile",
          f"last_step={snap3['steps'][-1]}")
    check("计数恰好 +1：已转=2、待转=2（超时名额只算一次）",
          snap3.get("transferred") == 2 and snap3.get("pending") == 2,
          f"transferred={snap3.get('transferred')} pending={snap3.get('pending')}")
    check("源/目标上限均为 4",
          snap3["source"]["parallelism"] == 4 and snap3["target"]["parallelism"] == 4,
          f"src={snap3['source']['parallelism']} tgt={snap3['target']['parallelism']}")

    print("-- 批次 3：两个 Pod 仍在退出中，占用数按 max(上限, 未结束 Pod) 取 5 --")
    st, snap4 = advance(OP_MAIN, {})
    check("批次3后已转=3、待转=1", snap4.get("transferred") == 3 and snap4.get("pending") == 1,
          f"transferred={snap4.get('transferred')}")
    occ3 = snap4["source"].get("occupancy") or {}
    check("源上限降到 3", snap4["source"]["parallelism"] == 3,
          f"src cap={snap4['source']['parallelism']}")
    check("退出中 Pod 仍计入：未结束=5、退出中=2",
          occ3.get("non_terminated_pod_count") == 5 and occ3.get("terminating_pod_count") == 2,
          f"occupancy={occ3}")
    check("占用数=max(3,5)=5（大于当前上限，真实占用尚未随降限消失）",
          occ3.get("occupied_slots") == 5 and occ3.get("occupied_slots") > occ3.get("parallelism_cap", 0),
          f"occupancy={occ3}")
    check("目标上限 4->5", snap4["target"]["parallelism"] == 5,
          f"tgt cap={snap4['target']['parallelism']}")
    show("批次3占用快照", {"source": snap4["source"], "message": snap4["message"]}, limit=1200)

    print("-- 等待/触发两个延迟退出 Pod 真正结束（调用 finish 控制）--")
    for pod_name in ("low-build-3", "low-build-4"):
        st, body = http_request("POST", f"{MOCK_BASE}/_mock/pods/{NS}/{pod_name}/finish")
        check(f"{pod_name} 退出完成", st == 200 and body.get("finished") is True, f"status={st} body={body}")

    print("-- 批次 4：最后一批转完，源 6->2、目标 2->6 --")
    st, snap5 = advance(OP_MAIN, {})
    check("最终状态 completed", snap5.get("status") == "completed", f"status={snap5.get('status')}")
    check("响应列出已转=4、待转=0", snap5.get("transferred") == 4 and snap5.get("pending") == 0,
          f"transferred={snap5.get('transferred')} pending={snap5.get('pending')}")
    check("源最终 parallelism=2（申请降 4，原 6，始终 >=1 保底）",
          snap5["source"]["parallelism"] == 2, f"src={snap5['source']['parallelism']}")
    check("目标最终 parallelism=6（原 2 + 接收 4）",
          snap5["target"]["parallelism"] == 6, f"tgt={snap5['target']['parallelism']}")
    occ5 = snap5["source"].get("occupancy") or {}
    check("Pod 退出后占用回落：未结束=3（low-build-0/1/2）、occupied=max(2,3)=3",
          occ5.get("non_terminated_pod_count") == 3 and occ5.get("terminating_pod_count") == 0
          and occ5.get("occupied_slots") == 3, f"occupancy={occ5}")
    st, state_final = http_request("GET", f"{MOCK_BASE}/_mock/state")
    src_final = next(j for j in state_final["jobs"] if j["name"] == SRC_NAME)
    tgt_final = next(j for j in state_final["jobs"] if j["name"] == TGT_NAME)
    check("集群最终值与交接一致：源=2、目标=6",
          src_final["parallelism"] == 2 and tgt_final["parallelism"] == 6,
          f"src={src_final['parallelism']} tgt={tgt_final['parallelism']}")
    check("4 个批次全部 committed",
          len(snap5["steps"]) == 4 and all(s["status"] == "committed" for s in snap5["steps"]),
          f"steps={[s['status'] for s in snap5['steps']]}")
    show("完成响应（关键字段）", brief(snap5))

    print("-- 幂等：同号同参重放 -> 仍 completed、计数不变、集群不变 --")
    st, replay = post_handover(payload)
    check("同号同参重放 200", st == 200, f"status={st}")
    check("重放不重复计数（transferred 仍=4）", replay.get("transferred") == 4
          and replay.get("status") == "completed", f"replay={brief(replay)}")
    st, state_after_replay = http_request("GET", f"{MOCK_BASE}/_mock/state")
    src_r = next(j for j in state_after_replay["jobs"] if j["name"] == SRC_NAME)
    tgt_r = next(j for j in state_after_replay["jobs"] if j["name"] == TGT_NAME)
    check("重放后集群上限仍为 2/6（无额外写入效果）",
          src_r["parallelism"] == 2 and tgt_r["parallelism"] == 6,
          f"src={src_r['parallelism']} tgt={tgt_r['parallelism']}")

    print("-- 同号换参数（amount=3）必须拒绝 --")
    st, mismatch = post_handover({**payload, "amount": 3})
    check("同号换参数返回 409", st == 409, f"status={st} body={str(mismatch)[:200]}")
    check("错误码 operation_id_param_mismatch",
          isinstance(mismatch, dict) and mismatch.get("detail", {}).get("code")
          == "operation_id_param_mismatch", f"body={mismatch}")

    # =================================================================== #
    # 第二幕：Job 互斥锁 + 换 UID 停止 + 锁释放后新交接
    # =================================================================== #
    banner("第二幕：每个 Job 同时只能参加一笔交接；换 UID 即停止并释放锁")
    reset_environment()
    state = http_request("GET", f"{MOCK_BASE}/_mock/state")[1]
    src = job_ref(state, SRC_NAME)
    tgt = job_ref(state, TGT_NAME)

    lock_payload = {
        "operation_id": OP_LOCK, "amount": 2, "batch_size": 1,
        "source": {"namespace": NS, "name": SRC_NAME, "uid": src["uid"]},
        "target": {"namespace": NS, "name": TGT_NAME, "uid": tgt["uid"]},
    }
    st, lock_snap = post_handover(lock_payload)
    check("锁交接首批成功（in_progress，持有两把 Job 锁）",
          st == 200 and lock_snap.get("status") == "in_progress"
          and lock_snap.get("transferred") == 1, f"status={st} snap={brief(lock_snap)}")

    other_payload = {
        "operation_id": OP_OTHER, "amount": 1,
        "source": {"namespace": NS, "name": SRC_NAME, "uid": src["uid"]},
        "target": {"namespace": NS, "name": TGT_NAME, "uid": tgt["uid"]},
    }
    st, conflict = post_handover(other_payload)
    check("同一源 Job 参加第二笔交接 -> 409 job_already_in_handover",
          st == 409 and conflict.get("detail", {}).get("code") == "job_already_in_handover"
          and conflict["detail"].get("locked_by") == OP_LOCK,
          f"status={st} body={conflict}")

    print(f"\n-> POST {MOCK_BASE}/_mock/jobs/{NS}/{SRC_NAME}/swap-uid  （模拟源 Job 消失并同名重建）")
    st, swapped = http_request("POST", f"{MOCK_BASE}/_mock/jobs/{NS}/{SRC_NAME}/swap-uid")
    check("样例端换 UID 控制成功", st == 200 and bool(swapped.get("new_uid"))
          and swapped["new_uid"] != src["uid"], f"status={st} body={swapped}")
    new_src_uid = swapped["new_uid"]

    st, stopped = advance(OP_LOCK, {})
    check("换 UID 后推进 -> HTTP 200 业务结论 stopped", st == 200, f"status={st}")
    check("stop_reason=source_uid_changed", stopped.get("status") == "stopped"
          and stopped.get("stop_reason") == "source_uid_changed",
          f"snap={brief(stopped)}")
    check("停止明细携带前置 UID 与实际 UID",
          (stopped.get("stop_detail") or {}).get("expected_uid") == src["uid"]
          and (stopped.get("stop_detail") or {}).get("actual_uid") == new_src_uid,
          f"stop_detail={stopped.get('stop_detail')}")

    st, stopped_again = advance(OP_LOCK, {})
    check("停止后再次推进仍为 stopped 且不产生新动作",
          st == 200 and stopped_again.get("status") == "stopped", f"status={st}")

    print("-- 锁已释放：用新 UID 对同名源 Job 建立新交接 --")
    new_payload = {
        "operation_id": OP_NEW, "amount": 1,
        "source": {"namespace": NS, "name": SRC_NAME, "uid": new_src_uid},
        "target": {"namespace": NS, "name": TGT_NAME, "uid": tgt["uid"]},
    }
    st, new_snap = post_handover(new_payload)
    check("新 UID 上的新交接创建并完成",
          st == 200 and new_snap.get("status") == "completed" and new_snap.get("transferred") == 1,
          f"status={st} snap={brief(new_snap)}")
    check("新交接的源 UID 记录为新 UID",
          new_snap["source"]["uid"] == new_src_uid, f"source={new_snap.get('source')}")

    banner("交接演示断言汇总")
    passed = sum(1 for _, ok, _ in CHECKS if ok)
    failed = sum(1 for _, ok, _ in CHECKS if not ok)
    for name, ok, detail in CHECKS:
        if not ok:
            print(f"  FAIL: {name} {detail}")
    print(f"\n合计 {len(CHECKS)} 项断言：通过 {passed}，失败 {failed}")
    if failed == 0:
        print("ALL HANDOVER DEMO CHECKS PASSED ✅  "
              "（分批调拨 / 延迟退出占用 / 超时待确认对账 / 幂等续办 / 锁互斥 / UID 停止 均符合预期）")
        return 0
    print("HANDOVER DEMO CHECKS FAILED ❌")
    return 1


if __name__ == "__main__":
    sys.exit(main())
