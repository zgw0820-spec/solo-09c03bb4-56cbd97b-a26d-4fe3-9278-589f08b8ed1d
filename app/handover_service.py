"""并行名额交接编排：创建/幂等续办、分批调拨、UID 前置条件、超时待确认。

状态机（持久化在 ``handover_store``，重启后凭 operation_id + 同参数续办）：

    in_progress ──批次写入回包未知──> awaiting_confirmation ──对账确认──> in_progress
        │                                                              │
        └──────────── 全部名额确认转入 ──> completed（释放 Job 锁）
        └──────── 任一 Job 消失 / 换 UID / 结束 / 前置条件破坏 ──> stopped（释放锁）

关键正确性约定：

1. 操作号幂等：同号 + 业务参数指纹一致 => 续办（对账未决批次并推进一批）；
   同号 + 参数不同 => ``operation_id_param_mismatch``（409）。
2. 计数一次：每批在单个 SQLite 事务内把 step 置 committed 并
   ``transferred += slots``；重复/并发续办遇到已 committed 的步骤不再累加。
3. 写入顺序：先把源 Job parallelism 降下来（腾出名额），再给目标 Job 提额；
   目标最多拿到源从“原上限”腾出的名额（累计 transferred <= amount <= 源原上限-1）。
4. 每次写入前实时读取两个 Job/Pod 并复核 UID 与运行态；PATCH 体另带 UID/RV
   前置条件，样例端/真实 API 的乐观并发会二次拦截。
5. 写请求超时/传输错误不假定失败：批次落 ``uncertain``、交接单
   ``awaiting_confirmation``（待确认）；下次 advance 先读集群实况对账——
   若写入已落地则直接确认计数，否则用新 resourceVersion 重试。
"""

from __future__ import annotations

import hashlib
import threading
from typing import Any, Protocol

from .handover_rules import (
    compute_occupancy,
    is_indexed_job,
    job_run_state,
    validate_batch_size,
)
from .handover_store import (
    STATUS_AWAITING_CONFIRMATION,
    STATUS_COMPLETED,
    STATUS_IN_PROGRESS,
    STATUS_STOPPED,
    STEP_COMMITTED,
    HandoverStore,
    HandoverLockConflict,
)
from .k8s_client import ControlPlaneUnavailable, JobNotFound, K8sAPIError, PreconditionFailed
from .models import HandoverCreateIn, HandoverJobRefIn
from .reconcile import utc_now_iso


class HandoverHTTPError(Exception):
    """路由层映射为 HTTP 响应的业务错误。"""

    def __init__(self, code: str, message: str, http_status: int = 409, **details: Any):
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = http_status
        self.details = details

    def to_detail(self) -> dict[str, Any]:
        detail: dict[str, Any] = {"code": self.code, "message": self.message}
        detail.update(self.details)
        return detail


class _StopHandover(Exception):
    """内部控制流：硬性前置条件被破坏，需要把交接单落 stopped。"""

    def __init__(self, reason: str, message: str, **detail: Any):
        super().__init__(message)
        self.reason = reason
        self.message = message
        self.detail = detail


class HandoverK8sSource(Protocol):
    def get_job(self, namespace: str, job_name: str) -> dict[str, Any]: ...

    def list_pods_for_job(self, namespace: str, job_name: str) -> list[dict[str, Any]]: ...

    def patch_job_parallelism(
        self,
        namespace: str,
        job_name: str,
        parallelism: int,
        *,
        expected_uid: str,
        expected_resource_version: str | int | None = ...,
        timeout: float | None = ...,
    ) -> dict[str, Any]: ...


# 同进程内同一操作号的推进串行化（跨进程/重启由 SQLite 事务与步骤状态兜底）。
_OP_LOCKS_GUARD = threading.Lock()
_OP_LOCKS: dict[str, threading.Lock] = {}


def _op_lock(operation_id: str) -> threading.Lock:
    with _OP_LOCKS_GUARD:
        lock = _OP_LOCKS.get(operation_id)
        if lock is None:
            lock = threading.Lock()
            _OP_LOCKS[operation_id] = lock
        return lock


# --------------------------------------------------------------------------- #
# 参数指纹 / 快照
# --------------------------------------------------------------------------- #

def params_fingerprint(req: HandoverCreateIn) -> str:
    """业务参数指纹：操作号之外的全部提交参数（名额数 + 源/目标六元坐标）。"""
    canon = {
        "amount": req.amount,
        "source": [req.source.namespace, req.source.name, req.source.uid],
        "target": [req.target.namespace, req.target.name, req.target.uid],
    }
    raw = json_dumps_canonical(canon)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def json_dumps_canonical(obj: Any) -> str:
    import json

    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _ref_from_row(h: dict[str, Any], role: str) -> HandoverJobRefIn:
    return HandoverJobRefIn(
        namespace=h[f"{role}_namespace"],
        name=h[f"{role}_name"],
        uid=h[f"{role}_uid"],
    )


def _job_block(h: dict[str, Any], role: str) -> dict[str, Any]:
    occ = h.get(f"{role}_occupancy")
    return {
        "namespace": h[f"{role}_namespace"],
        "name": h[f"{role}_name"],
        "uid": h[f"{role}_uid"],
        "parallelism": h.get(f"{role}_current_parallelism"),
        "original_parallelism": h[f"{role}_original_parallelism"],
        "occupancy": occ,
    }


def build_snapshot(store: HandoverStore, h: dict[str, Any]) -> dict[str, Any]:
    """组装对外响应：已转/待转数量 + 双方 Job 现状 + 分批明细 + 事件。"""
    steps = store.list_steps(h["operation_id"])
    transferred = int(h["transferred"])
    amount = int(h["amount"])
    open_step = next((s for s in reversed(steps) if s["status"] in ("open", "uncertain")), None)
    unconfirmed_slots = int(open_step["slots"]) if open_step and open_step["status"] == "uncertain" else 0

    status = h["status"]
    pending = max(0, amount - transferred)
    if status == STATUS_COMPLETED:
        message = f"交接完成：{amount} 个名额已从 {h['source_name']} 全部转入 {h['target_name']}。"
    elif status == STATUS_STOPPED:
        message = (
            f"交接已停止（{h.get('stop_reason')}）：{h.get('last_error') or h.get('stop_reason')}"
        )
    elif status == STATUS_AWAITING_CONFIRMATION:
        message = (
            f"有批次写入回包超时/结果未知，已标记待确认；已确认转入 {transferred}/{amount}，"
            "再次调用 advance 或用同操作号同参数重新提交即可按集群实况对账续办。"
        )
    else:
        message = f"交接进行中：已转 {transferred}/{amount}，待转 {pending}（可分批推进）。"

    return {
        "schema_version": "1",
        "generated_at": utc_now_iso(),
        "operation_id": h["operation_id"],
        "status": status,
        "confirmation_pending": status == STATUS_AWAITING_CONFIRMATION or unconfirmed_slots > 0,
        "amount": amount,
        "transferred": transferred,
        "pending": pending,
        "in_flight_slots": int(open_step["slots"]) if open_step and open_step["status"] == "open" else 0,
        "unconfirmed_slots": unconfirmed_slots,
        "batch_size": h.get("batch_size"),
        "message": message,
        "source": _job_block(h, "source"),
        "target": _job_block(h, "target"),
        "stop_reason": h.get("stop_reason"),
        "stop_detail": h.get("stop_detail"),
        "last_error": h.get("last_error"),
        "steps": [
            {
                "seq": s["seq"],
                "step_id": s["id"],
                "slots": s["slots"],
                "status": s["status"],
                "source_leg": s["source_leg"],
                "target_leg": s["target_leg"],
                "created_at": s["created_at"],
                "updated_at": s["updated_at"],
                "confirmed_at": s["confirmed_at"],
            }
            for s in steps
        ],
        "events": store.list_events(h["operation_id"]),
        "created_at": h["created_at"],
        "updated_at": h["updated_at"],
        "completed_at": h.get("completed_at"),
        "resume_hint": (
            "POST /api/v1/handovers/{operation_id}/advance 续办；"
            "重启后用同 operation_id + 同参数 POST /api/v1/handovers 亦可续办，已转名额只计一次。"
        ),
    }


def get_snapshot(store: HandoverStore, operation_id: str) -> dict[str, Any]:
    h = store.get(operation_id)
    if h is None:
        raise HandoverHTTPError("handover_not_found", f"交接操作号 {operation_id} 不存在", 404)
    return build_snapshot(store, h)


# --------------------------------------------------------------------------- #
# K8s 读取 + 前置条件守护
# --------------------------------------------------------------------------- #

def _fetch_role(k8s: HandoverK8sSource, role: str, ref: HandoverJobRefIn) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    try:
        job = k8s.get_job(ref.namespace, ref.name)
        pods = k8s.list_pods_for_job(ref.namespace, ref.name)
    except JobNotFound as exc:
        raise _StopHandover(
            f"{role}_job_gone",
            f"{role} Job {ref.namespace}/{ref.name} 已从 Kubernetes 消失（404），按规则停止交接：{exc}",
            role=role, namespace=ref.namespace, name=ref.name, uid=ref.uid,
        ) from exc
    except ControlPlaneUnavailable as exc:
        # 读不到控制面无法做 UID/运行态前置校验：不停止、不计数，返回 503 让调用方稍后重试。
        raise HandoverHTTPError(
            "control_plane_unavailable",
            f"读取 {role} Job/Pod 失败，无法执行交接前置校验：{exc}",
            503,
            error_type=exc.error_type,
            endpoint_error=str(exc),
        ) from exc
    return job, pods


def _guard_role(role: str, ref: HandoverJobRefIn, job: dict[str, Any]) -> None:
    meta = job.get("metadata") or {}
    if meta.get("namespace") != ref.namespace or meta.get("name") != ref.name:
        raise _StopHandover(
            f"{role}_identity_changed",
            f"{role} Job 坐标漂移：请求 {ref.namespace}/{ref.name}，集群返回 "
            f"{meta.get('namespace')}/{meta.get('name')}，停止交接。",
            role=role,
        )
    actual_uid = str(meta.get("uid") or "")
    if actual_uid != ref.uid:
        raise _StopHandover(
            f"{role}_uid_changed",
            f"{role} Job {ref.namespace}/{ref.name} 的 UID 已变化：提交前置 UID={ref.uid}，"
            f"集群当前 UID={actual_uid}（Job 可能被删除重建），按规则停止交接。",
            role=role, expected_uid=ref.uid, actual_uid=actual_uid,
        )
    run_state = job_run_state(job)
    if run_state is not None:
        raise _StopHandover(
            f"{role}_job_finished",
            f"{role} Job {ref.namespace}/{ref.name} 当前状态为 {run_state}，"
            "两边都须在运行；Job 已结束/挂起，按规则停止交接。",
            role=role, run_state=run_state,
        )
    if not is_indexed_job(job):
        raise _StopHandover(
            f"{role}_not_indexed",
            f"{role} Job {ref.namespace}/{ref.name} 不是 Indexed Job（completionMode="
            f"{(job.get('spec') or {}).get('completionMode')}），本交接仅支持 Indexed Job，停止。",
            role=role,
        )


def _read_and_guard(
    k8s: HandoverK8sSource, h: dict[str, Any]
) -> dict[str, Any]:
    src_ref = _ref_from_row(h, "source")
    tgt_ref = _ref_from_row(h, "target")
    src_job, src_pods = _fetch_role(k8s, "source", src_ref)
    tgt_job, tgt_pods = _fetch_role(k8s, "target", tgt_ref)
    _guard_role("source", src_ref, src_job)
    _guard_role("target", tgt_ref, tgt_job)
    return {
        "src_ref": src_ref,
        "tgt_ref": tgt_ref,
        "src_job": src_job,
        "tgt_job": tgt_job,
        "src_pods": src_pods,
        "tgt_pods": tgt_pods,
        "src_occ": compute_occupancy(src_job, src_pods),
        "tgt_occ": compute_occupancy(tgt_job, tgt_pods),
    }


# --------------------------------------------------------------------------- #
# 写入腿（单 Job parallelism 修改，含超时待确认与前置条件重试）
# --------------------------------------------------------------------------- #

def _leg_pending() -> dict[str, Any]:
    return {"state": "pending"}


def _write_leg(
    k8s: HandoverK8sSource,
    store: HandoverStore,
    *,
    step_id: int,
    leg_key: str,
    role: str,
    ref: HandoverJobRefIn,
    desired: int,
    job: dict[str, Any],
) -> dict[str, Any]:
    """把一个 Job 的 parallelism 写到 desired；返回腿状态字典。

    - 成功（或对账发现已等于 desired）=> ``applied``；
    - 回包超时/传输错误/5xx => ``uncertain``（调用方据此整体标待确认）；
    - 404 / UID 前置失败 => 抛 ``_StopHandover``；
    - RV 前置冲突 => 重新读取后乐观重试一次。
    """
    meta = job.get("metadata") or {}
    rv = meta.get("resourceVersion")

    try:
        updated = k8s.patch_job_parallelism(
            ref.namespace, ref.name, desired,
            expected_uid=ref.uid, expected_resource_version=rv,
        )
    except JobNotFound as exc:
        raise _StopHandover(
            f"{role}_job_gone",
            f"写入 {role} parallelism 时 Job {ref.namespace}/{ref.name} 返回 404（消失），停止交接：{exc}",
            role=role,
        ) from exc
    except PreconditionFailed as exc:
        if exc.reason == "UIDPreconditionFailed":
            # 写入侧 UID 前置条件被拒：重新读一次拿到集群现状，交给守护逻辑定性。
            fresh_job, _ = _fetch_role(k8s, role, ref)
            _guard_role(role, ref, fresh_job)
            raise _StopHandover(
                f"{role}_uid_changed",
                f"写入 {role} parallelism 的 UID 前置条件失败且复核发现 UID 不一致，停止交接：{exc}",
                role=role,
            ) from exc
        # resourceVersion 过期等乐观冲突：刷新后乐观重试一次。
        fresh_job, _ = _fetch_role(k8s, role, ref)
        _guard_role(role, ref, fresh_job)
        fresh_cap = int((fresh_job.get("spec") or {}).get("parallelism") or 0)
        if fresh_cap == desired:
            return {
                "state": "applied", "parallelism": desired,
                "resource_version": (fresh_job.get("metadata") or {}).get("resourceVersion"),
                "via": "observed_reconcile_after_conflict",
            }
        try:
            updated = k8s.patch_job_parallelism(
                ref.namespace, ref.name, desired,
                expected_uid=ref.uid,
                expected_resource_version=(fresh_job.get("metadata") or {}).get("resourceVersion"),
            )
        except JobNotFound as exc2:
            raise _StopHandover(f"{role}_job_gone", str(exc2), role=role) from exc2
        except PreconditionFailed as exc2:
            raise HandoverHTTPError(
                f"{role}_precondition_conflict",
                f"{role} Job 写入前置条件持续冲突，已保留批次待下次续办对账：{exc2}",
                503, reason=exc2.reason,
            ) from exc2
        except ControlPlaneUnavailable as exc2:
            return _uncertain_leg(desired, exc2)
    except ControlPlaneUnavailable as exc:
        return _uncertain_leg(desired, exc)

    return {
        "state": "applied",
        "parallelism": desired,
        "resource_version": (updated.get("metadata") or {}).get("resourceVersion"),
        "via": "write",
        "written_at": utc_now_iso(),
    }


def _uncertain_leg(desired: int, exc: ControlPlaneUnavailable) -> dict[str, Any]:
    return {
        "state": "uncertain",
        "desired_parallelism": desired,
        "error_type": exc.error_type,
        "error": str(exc),
        "at": utc_now_iso(),
        "note": "写入回包超时/传输失败；写入可能已到达控制面，续办时先读集群对账，不得直接重复计数",
    }


def _leg_already_applied(leg: dict[str, Any] | None, desired: int) -> bool:
    return bool(leg and leg.get("state") == "applied" and int(leg.get("parallelism") or -1) == desired)


# --------------------------------------------------------------------------- #
# 推进一批
# --------------------------------------------------------------------------- #

def _advance_locked(store: HandoverStore, k8s: HandoverK8sSource, h: dict[str, Any],
                    slots_override: int | None) -> dict[str, Any]:
    op_id = h["operation_id"]
    if h["status"] == STATUS_COMPLETED:
        return build_snapshot(store, h)
    if h["status"] == STATUS_STOPPED:
        return build_snapshot(store, h)

    transferred = int(h["transferred"])
    amount = int(h["amount"])
    remaining = amount - transferred

    step = store.get_open_step(op_id)
    if step is None and remaining <= 0:
        # 计数已达申请额（理论上 commit 时已收尾，这里兜底）。
        h = store.update_fields(op_id, status=STATUS_COMPLETED, completed_at=utc_now_iso()) or h
        store.release_locks(op_id)
        store.append_event(op_id, "completed", f"交接 {op_id} 已全部完成（兜底收尾）。")
        return build_snapshot(store, store.get(op_id) or h)

    try:
        ctx = _read_and_guard(k8s, h)
    except _StopHandover as stop:
        stopped = store.stop_handover(
            operation_id=op_id, reason=stop.reason, message=stop.message, detail=stop.detail,
            step_id=step["id"] if step else None,
        )
        return build_snapshot(store, stopped)

    src_ref = ctx["src_ref"]
    tgt_ref = ctx["tgt_ref"]
    src_job, tgt_job = ctx["src_job"], ctx["tgt_job"]
    src_occ_now, tgt_occ_now = ctx["src_occ"], ctx["tgt_occ"]

    # 复用未决批次（超时/崩溃续办），否则规划并创建新批次。
    if step is None:
        b = validate_batch_size(slots_override, remaining, h.get("batch_size"))
        if b <= 0:
            h = store.update_fields(op_id, status=STATUS_COMPLETED, completed_at=utc_now_iso()) or h
            store.release_locks(op_id)
            return build_snapshot(store, store.get(op_id) or h)
        seq = store.next_seq(op_id)
        step = store.add_step(op_id, seq=seq, slots=b)
        store.append_event(
            op_id, "batch_planned",
            f"第 {seq} 批计划调拨 {b} 个名额（已转 {transferred}/{amount}）",
            seq=seq,
            detail={
                "slots": b,
                "source_occupancy": src_occ_now,
                "target_occupancy": tgt_occ_now,
            },
        )
    else:
        b = int(step["slots"])
        seq = int(step["seq"])
        # 显式 slots 只对“新批次”有意义；未决批次按其登记的 slots 对账。

    new_transferred_total = transferred + b
    s_desired = int(h["source_original_parallelism"]) - new_transferred_total
    t_desired = int(h["target_original_parallelism"]) + new_transferred_total
    if s_desired < 1:
        stop = store.stop_handover(
            operation_id=op_id,
            reason="source_floor_violation",
            message=f"批次将使源 Job parallelism 降到 {s_desired}，违反“至少留一个名额”，停止交接。",
            detail={"desired_source_parallelism": s_desired, "slots": b},
            step_id=step["id"],
        )
        return build_snapshot(store, stop)

    # ---- 源腿：降限（先腾出名额）----
    src_leg = step.get("source_leg") or _leg_pending()
    if int((src_job.get("spec") or {}).get("parallelism") or -1) == s_desired:
        src_leg = {
            "state": "applied", "parallelism": s_desired,
            "resource_version": (src_job.get("metadata") or {}).get("resourceVersion"),
            "via": "observed_reconcile",
        }
    elif _leg_already_applied(src_leg, s_desired):
        pass
    else:
        try:
            src_leg = _write_leg(
                k8s, store, step_id=step["id"], leg_key="source", role="source",
                ref=src_ref, desired=s_desired, job=src_job,
            )
        except _StopHandover as stop:
            stopped = store.stop_handover(
                operation_id=op_id, reason=stop.reason, message=stop.message,
                detail=stop.detail, step_id=step["id"],
            )
            return build_snapshot(store, stopped)

    if src_leg.get("state") == "uncertain":
        # 源写入结果未知：不推进目标；持久化待确认状态后返回。
        store.update_step_legs(step["id"], status="uncertain", source_leg=src_leg)
        store.mark_uncertain(
            operation_id=op_id, step_id=step["id"],
            source_leg=src_leg, target_leg=step.get("target_leg") or _leg_pending(),
            error_message=src_leg.get("error", "source write outcome unknown"),
            source_current=s_desired,
        )
        return build_snapshot(store, store.get(op_id) or h)

    # 源腿已确认落地（写入成功或对账观测到），先持久化，保证崩溃可续。
    store.update_step_legs(step["id"], source_leg=src_leg)
    store.update_fields(
        op_id,
        source_current_parallelism=s_desired,
        source_occupancy_json=json_dumps_canonical(
            compute_occupancy(src_job, ctx["src_pods"], parallelism_override=s_desired)
        ),
    )

    # ---- 目标腿：提额（最多接收源从原上限腾出的名额，累计不超过 amount）----
    tgt_leg = step.get("target_leg") or _leg_pending()
    if int((tgt_job.get("spec") or {}).get("parallelism") or -1) == t_desired:
        tgt_leg = {
            "state": "applied", "parallelism": t_desired,
            "resource_version": (tgt_job.get("metadata") or {}).get("resourceVersion"),
            "via": "observed_reconcile",
        }
    elif _leg_already_applied(tgt_leg, t_desired):
        pass
    else:
        try:
            tgt_leg = _write_leg(
                k8s, store, step_id=step["id"], leg_key="target", role="target",
                ref=tgt_ref, desired=t_desired, job=tgt_job,
            )
        except _StopHandover as stop:
            stopped = store.stop_handover(
                operation_id=op_id, reason=stop.reason, message=stop.message,
                detail=stop.detail, step_id=step["id"],
            )
            return build_snapshot(store, stopped)

    if tgt_leg.get("state") == "uncertain":
        store.update_step_legs(step["id"], status="uncertain", source_leg=src_leg, target_leg=tgt_leg)
        store.mark_uncertain(
            operation_id=op_id, step_id=step["id"],
            source_leg=src_leg, target_leg=tgt_leg,
            error_message=tgt_leg.get("error", "target write outcome unknown"),
            source_current=s_desired,
        )
        return build_snapshot(store, store.get(op_id) or h)

    # ---- 两腿均确认：原子提交计数（只加一次）----
    src_occ_post = compute_occupancy(src_job, ctx["src_pods"], parallelism_override=s_desired)
    tgt_occ_post = compute_occupancy(tgt_job, ctx["tgt_pods"], parallelism_override=t_desired)
    final_status = STATUS_COMPLETED if new_transferred_total >= amount else STATUS_IN_PROGRESS
    committed = store.commit_step(
        operation_id=op_id,
        step_id=step["id"],
        slots=b,
        source_leg=src_leg,
        target_leg=tgt_leg,
        source_current=s_desired,
        target_current=t_desired,
        source_occupancy=src_occ_post,
        target_occupancy=tgt_occ_post,
        final_status=final_status,
    )
    if committed and final_status == STATUS_COMPLETED:
        store.append_event(
            op_id, "completed",
            f"交接 {op_id} 全部完成：累计转入 {amount} 个名额；"
            f"源 {src_ref.name} parallelism={s_desired}（原 {h['source_original_parallelism']}，"
            f"保底 1），目标 {tgt_ref.name} parallelism={t_desired}（原 "
            f"{h['target_original_parallelism']}）。",
            detail={
                "transferred": amount,
                "source_parallelism": s_desired,
                "target_parallelism": t_desired,
            },
        )
    elif committed:
        store.append_event(
            op_id, "batch_confirmed",
            f"第 {seq} 批 {b} 个名额已确认；累计已转 {new_transferred_total}/{amount}，待转 "
            f"{amount - new_transferred_total}。",
            seq=seq,
            detail={"transferred": new_transferred_total, "pending": amount - new_transferred_total},
        )
    return build_snapshot(store, store.get(op_id) or h)


def advance_handover(
    store: HandoverStore,
    k8s: HandoverK8sSource,
    operation_id: str,
    slots: int | None = None,
) -> dict[str, Any]:
    """推进一笔交接：先对账未决批次，再执行下一批。未知操作号 404。"""
    h = store.get(operation_id)
    if h is None:
        raise HandoverHTTPError("handover_not_found", f"交接操作号 {operation_id} 不存在", 404)
    with _op_lock(operation_id):
        h = store.get(operation_id) or h
        return _advance_locked(store, k8s, h, slots)


# --------------------------------------------------------------------------- #
# 创建 / 同号续办
# --------------------------------------------------------------------------- #

def _stop_to_http(stop: _StopHandover) -> HandoverHTTPError:
    """创建前预检阶段的停止信号映射为 HTTP 错误（此时交接单尚未落库）。"""
    http_status = 404 if stop.reason.endswith("_job_gone") else 409
    return HandoverHTTPError(stop.reason, stop.message, http_status, **stop.detail)


def create_or_resume(
    store: HandoverStore,
    k8s: HandoverK8sSource,
    req: HandoverCreateIn,
) -> dict[str, Any]:
    """创建交接单；同号同参数则续办（推进一批），同号换参数 409。"""
    op_id = req.operation_id
    fp = params_fingerprint(req)

    existing = store.get(op_id)
    if existing is not None:
        if existing["params_fingerprint"] != fp:
            raise HandoverHTTPError(
                "operation_id_param_mismatch",
                f"操作号 {op_id} 已存在但提交参数与首次创建不一致；同号换参数必须拒绝，"
                "请使用新的操作号，或用完全相同的参数续办。",
                409,
                operation_id=op_id,
                existing_params={
                    "amount": existing["amount"],
                    "source": [existing["source_namespace"], existing["source_name"], existing["source_uid"]],
                    "target": [existing["target_namespace"], existing["target_name"], existing["target_uid"]],
                },
                submitted_params={
                    "amount": req.amount,
                    "source": [req.source.namespace, req.source.name, req.source.uid],
                    "target": [req.target.namespace, req.target.name, req.target.uid],
                },
            )
        # 同号同参数：重启/重试后的续办入口。
        return advance_handover(store, k8s, op_id, slots=req.batch_size)

    src_ref, tgt_ref = req.source, req.target

    # 创建前实时预检：两个 Job 都要存在、UID 与提交前置一致、都在运行、均为 Indexed。
    preflight_h = {
        "source_namespace": src_ref.namespace, "source_name": src_ref.name, "source_uid": src_ref.uid,
        "target_namespace": tgt_ref.namespace, "target_name": tgt_ref.name, "target_uid": tgt_ref.uid,
    }
    try:
        src_ctx = _read_and_guard(k8s, preflight_h)
    except _StopHandover as stop:
        raise _stop_to_http(stop) from stop
    src_occ = src_ctx["src_occ"]
    tgt_occ = src_ctx["tgt_occ"]
    src_cap = src_occ["parallelism_cap"]
    max_releasable = max(0, src_cap - 1)  # 源至少留一个名额
    if req.amount > max_releasable:
        raise HandoverHTTPError(
            "amount_exceeds_releasable",
            f"申请调拨 {req.amount} 个名额，但源 Job {src_ref.name} 当前 parallelism={src_cap}，"
            f"降限后至少保留 1 个，最多可腾 {max_releasable} 个；请调小名额数。",
            400,
            amount=req.amount,
            source_parallelism=src_cap,
            max_releasable=max_releasable,
            source_occupancy=src_occ,
        )

    # 快速失败：任一 Job 已被活动交接锁定（插入事务还会再兜底一次竞态）。
    for role, ref in (("source", src_ref), ("target", tgt_ref)):
        lock = store.find_lock(ref.namespace, ref.name)
        if lock is not None and lock["operation_id"] != op_id:
            raise HandoverHTTPError(
                "job_already_in_handover",
                f"{role} Job {ref.namespace}/{ref.name} 已在交接 {lock['operation_id']} 中"
                f"（角色={lock['role']}）；每个 Job 同一时间只能参加一笔交接。",
                409,
                locked_by=lock["operation_id"],
                role=lock["role"],
            )

    try:
        h = store.create_handover({
            "operation_id": op_id,
            "amount": req.amount,
            "batch_size": req.batch_size,
            "params_fingerprint": fp,
            "source_namespace": src_ref.namespace,
            "source_name": src_ref.name,
            "source_uid": src_ref.uid,
            "target_namespace": tgt_ref.namespace,
            "target_name": tgt_ref.name,
            "target_uid": tgt_ref.uid,
            "status": STATUS_IN_PROGRESS,
            "transferred": 0,
            "source_original_parallelism": src_cap,
            "target_original_parallelism": tgt_occ["parallelism_cap"],
            "source_current_parallelism": src_cap,
            "target_current_parallelism": tgt_occ["parallelism_cap"],
            "source_occupancy_json": json_dumps_canonical(src_occ),
            "target_occupancy_json": json_dumps_canonical(tgt_occ),
        })
    except HandoverLockConflict as exc:
        raise HandoverHTTPError(
            "job_already_in_handover",
            "源/目标 Job 已被另一笔活动交接锁定（并发创建竞争），每个 Job 同时只能参加一笔交接。",
            409,
        ) from exc

    store.append_event(
        op_id, "created",
        f"交接单已创建：调拨 {req.amount} 个名额，源 {src_ref.namespace}/{src_ref.name}"
        f"(uid={src_ref.uid}, parallelism={src_cap}, 占用={src_occ['occupied_slots']}) -> "
        f"目标 {tgt_ref.namespace}/{tgt_ref.name}(uid={tgt_ref.uid}, "
        f"parallelism={tgt_occ['parallelism_cap']})；每批 {req.batch_size or '全额'}。",
        detail={
            "amount": req.amount,
            "batch_size": req.batch_size,
            "source_occupancy": src_occ,
            "target_occupancy": tgt_occ,
        },
    )

    # 创建即推进首批（无 batch_size 时本批即全额）；超时等状态通过快照返回。
    return advance_handover(store, k8s, op_id, slots=req.batch_size)
