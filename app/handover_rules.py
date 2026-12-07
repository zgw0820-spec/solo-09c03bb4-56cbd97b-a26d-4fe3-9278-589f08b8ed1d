"""并行名额交接的纯规则层（不依赖 SQLite / HTTP，可独立单测）。

需求要点（与交接 API 逐条对应）：

- 源 Job 按申请数降限，至少保留 1 个 parallelism 名额；
- 占用数 ``occupied_slots = max(当前 parallelism 上限, 该 Job 未结束 Pod 数)``；
  处于退出中（已设 deletionTimestamp 但尚未进入 Succeeded/Failed 终态）的 Pod
  仍然计入“未结束 Pod”；
- 只有未结束的 Job（无 Complete/Failed 终态条件、未 suspend）才允许参加交接；
- 写入前用提交的 Job UID 与集群对象 UID 做前置校验，任一 Job 消失 / 换 UID /
  结束都必须停止交接（编排在 handover_service 中据此落 stopped 状态）。
"""

from __future__ import annotations

from typing import Any, Iterable

# Pod 的终态相位：进入这些相位表示容器已退出、Pod 结束。
TERMINAL_POD_PHASES = frozenset({"Succeeded", "Failed"})

# Job 的终态条件类型（batch/v1 Job conditions）。
JOB_TERMINAL_CONDITIONS = frozenset({"Complete", "Failed"})


def metadata(obj: dict[str, Any]) -> dict[str, Any]:
    return obj.get("metadata") or {}


def spec(obj: dict[str, Any]) -> dict[str, Any]:
    return obj.get("spec") or {}


def status(obj: dict[str, Any]) -> dict[str, Any]:
    return obj.get("status") or {}


def pod_is_ended(pod: dict[str, Any]) -> bool:
    """Pod 是否已结束：phase 为 Succeeded/Failed。

    注意：带 ``metadata.deletionTimestamp`` 但 phase 仍为 Running/Pending 的
    Pod 处于“退出中”（优雅终止宽限期内），不算结束。
    """
    phase = status(pod).get("phase")
    return phase in TERMINAL_POD_PHASES


def pod_is_terminating(pod: dict[str, Any]) -> bool:
    """Pod 是否正在退出：已有删除时间戳且尚未到达终态。"""
    deletion_ts = metadata(pod).get("deletionTimestamp")
    return bool(deletion_ts) and not pod_is_ended(pod)


def count_non_terminated_pods(pods: Iterable[dict[str, Any]]) -> int:
    """统计 Job 下未结束 Pod 数（退出中的 Pod 同样计入）。"""
    return sum(1 for pod in pods if not pod_is_ended(pod))


def count_terminating_pods(pods: Iterable[dict[str, Any]]) -> int:
    return sum(1 for pod in pods if pod_is_terminating(pod))


def job_parallelism_cap(job: dict[str, Any]) -> int:
    """读取 Job 当前 parallelism 上限；缺省回退 completions / 1（与核对层一致）。"""
    sp = spec(job)
    cap = sp.get("parallelism")
    if cap is None:
        cap = sp.get("completions")
    if cap is None:
        cap = 1
    return max(1, int(cap))


def compute_occupancy(
    job: dict[str, Any],
    pods: Iterable[dict[str, Any]],
    *,
    parallelism_override: int | None = None,
) -> dict[str, Any]:
    """计算源 Job 的名额占用快照。

    ``occupied_slots = max(当前上限, 未结束 Pod 数)``。

    ``parallelism_override`` 用于写入成功后按“目标新上限”重算展示快照
    （Pod 列表来自本批次开始时的实时读取，批次内 Pod 状态不会因改 parallelism
    而变化）。
    """
    pods = list(pods)
    cap = int(parallelism_override) if parallelism_override is not None else job_parallelism_cap(job)
    non_terminated = count_non_terminated_pods(pods)
    terminating = count_terminating_pods(pods)
    return {
        "parallelism_cap": cap,
        "non_terminated_pod_count": non_terminated,
        "terminating_pod_count": terminating,
        "ended_pod_count": len(pods) - non_terminated,
        "pods_scanned": len(pods),
        # 需求规定的占用数口径：取上限与未结束 Pod 数的较大值。
        "occupied_slots": max(cap, non_terminated),
        "rule": "occupied_slots = max(spec.parallelism, count(non-terminal pods)); terminating pods count",
    }


def job_run_state(job: dict[str, Any]) -> str | None:
    """返回 Job 不可参加交接的原因；正在运行时返回 None。

    - ``suspended``：spec.suspend=true；
    - ``complete``：存在 Complete=True 条件；
    - ``failed``：存在 Failed=True 条件。
    """
    sp = spec(job)
    if bool(sp.get("suspend")):
        return "suspended"
    for cond in status(job).get("conditions") or []:
        ctype = cond.get("type")
        cstatus = str(cond.get("status") or "").lower()
        if ctype in JOB_TERMINAL_CONDITIONS and cstatus == "true":
            return "complete" if ctype == "Complete" else "failed"
    return None


def is_indexed_job(job: dict[str, Any]) -> bool:
    """Indexed Job 判定：completionMode 缺省（batch/v1 默认 Indexed）或显式 Indexed。"""
    mode = spec(job).get("completionMode")
    return mode is None or str(mode) == "Indexed"


def validate_batch_size(batch_size: int | None, remaining: int, configured_default: int | None) -> int:
    """决定本批次实际调拨名额：显式 slots > 交接单默认 batch_size > 剩余全部。

    结果夹在 [1, remaining] 之间；remaining<=0 时调用方应直接收尾。
    """
    if batch_size is not None:
        b = int(batch_size)
    elif configured_default is not None:
        b = int(configured_default)
    else:
        b = int(remaining)
    if b < 1:
        b = 1
    return min(b, max(0, int(remaining)))
