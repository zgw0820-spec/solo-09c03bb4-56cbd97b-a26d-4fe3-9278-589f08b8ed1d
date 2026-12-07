"""并行名额交接功能测试：纯规则、SQLite 状态机、幂等/锁/超时对账/重启续办、
停止条件、FastAPI 路由与 mock 样例端的 PATCH 前置条件。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.config import Settings
from app.handover_service import (
    HandoverHTTPError,
    advance_handover,
    create_or_resume,
    get_snapshot,
)
from app.handover_store import HandoverStore
from app.k8s_client import (
    ControlPlaneUnavailable,
    JobNotFound,
    K8sClient,
    PreconditionFailed,
)
from app.main import create_app
from app.models import HandoverCreateIn
from mock_k8s.server import app as mock_app
from mock_k8s.seeds import build_state

from .factories import make_job, make_pod

SRC = {
    "namespace": "release-demo",
    "name": "low-priority-build",
    "uid": "44444444-aaaa-4444-8444-444444444404",
}
TGT = {
    "namespace": "release-demo",
    "name": "artifact-check",
    "uid": "55555555-bbbb-4555-8555-555555555505",
}
SRC_KEY = (SRC["namespace"], SRC["name"])
TGT_KEY = (TGT["namespace"], TGT["name"])


# --------------------------------------------------------------------------- #
# 可写 Fake K8s：行为对齐 mock_k8s 的 PATCH 前置条件与故障注入
# --------------------------------------------------------------------------- #

class FakeHandoverK8s:
    def __init__(self, state: dict[str, Any] | None = None):
        self.state = state or build_state("handover")
        self.jobs: dict[tuple[str, str], dict[str, Any]] = {
            (j["metadata"]["namespace"], j["metadata"]["name"]): j for j in self.state["jobs"]
        }
        self.pods: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for p in self.state["pods"]:
            key = (p["metadata"]["namespace"], p["metadata"]["labels"]["job-name"])
            self.pods.setdefault(key, []).append(p)
        self.patch_calls: list[dict[str, Any]] = []
        self.get_calls: list[tuple[str, str]] = []
        self.timeout_once: set[tuple[str, str]] = set()
        self.read_error: Exception | None = None

    def get_job(self, namespace: str, job_name: str) -> dict[str, Any]:
        self.get_calls.append((namespace, job_name))
        if self.read_error is not None:
            raise self.read_error
        job = self.jobs.get((namespace, job_name))
        if job is None:
            raise JobNotFound(f"Job {namespace}/{job_name} not found")
        return job

    def list_pods_for_job(self, namespace: str, job_name: str) -> list[dict[str, Any]]:
        if self.read_error is not None:
            raise self.read_error
        return self.pods.get((namespace, job_name), [])

    def patch_job_parallelism(
        self,
        namespace: str,
        job_name: str,
        parallelism: int,
        *,
        expected_uid: str,
        expected_resource_version: str | int | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        key = (namespace, job_name)
        self.patch_calls.append(
            {
                "key": key,
                "parallelism": parallelism,
                "expected_uid": expected_uid,
                "expected_rv": expected_resource_version,
            }
        )
        job = self.jobs.get(key)
        if job is None:
            raise JobNotFound(f"Job {namespace}/{job_name} not found")
        meta = job["metadata"]
        if expected_uid != meta["uid"]:
            raise PreconditionFailed(
                f"UID mismatch: expected {expected_uid}, actual {meta['uid']}",
                reason="UIDPreconditionFailed",
            )
        if expected_resource_version is not None and str(expected_resource_version) != str(
            meta.get("resourceVersion")
        ):
            raise PreconditionFailed(
                f"RV mismatch: expected {expected_resource_version}, actual {meta.get('resourceVersion')}",
                reason="ResourceVersionConflict",
            )
        # 写入生效（与 mock 一样先改状态），再按故障脚本制造回包超时。
        job["spec"]["parallelism"] = int(parallelism)
        meta["resourceVersion"] = str(int(meta.get("resourceVersion", "1001")) + 1)
        if key in self.timeout_once:
            self.timeout_once.discard(key)
            raise ControlPlaneUnavailable("write response timed out", error_type="write_timeout")
        return job

    # -- 场景控制（模拟样例端 _mock 控制面） --
    def swap_uid(self, key: tuple[str, str]) -> str:
        job = self.jobs[key]
        old = job["metadata"]["uid"]
        new = "99999999-0000-4000-8000-" + f"{abs(hash(key)) % 10**12:012d}"
        job["metadata"]["uid"] = new
        job["metadata"]["resourceVersion"] = str(int(job["metadata"].get("resourceVersion", "1")) + 1)
        for p in self.pods.get(key, []):
            p["metadata"]["labels"]["controller-uid"] = new
            p["metadata"]["labels"]["batch.kubernetes.io/controller-uid"] = new
            for ref in p["metadata"].get("ownerReferences") or []:
                if ref.get("kind") == "Job":
                    ref["uid"] = new
        return old, new

    def delete_job(self, key: tuple[str, str]) -> None:
        self.jobs.pop(key, None)

    def finish_pod(self, key: tuple[str, str], pod_name: str) -> None:
        for p in self.pods.get(key, []):
            if p["metadata"]["name"] == pod_name:
                p["status"]["phase"] = "Succeeded"
                p["metadata"].pop("deletionTimestamp", None)


def make_request(**over: Any) -> HandoverCreateIn:
    payload: dict[str, Any] = {
        "operation_id": "HO-TEST-1",
        "amount": 2,
        "source": SRC,
        "target": TGT,
    }
    payload.update(over)
    return HandoverCreateIn.model_validate(payload)


@pytest.fixture()
def store(tmp_path) -> HandoverStore:
    s = HandoverStore(str(tmp_path / "handover.db"))
    s.init_schema()
    return s


@pytest.fixture()
def fake() -> FakeHandoverK8s:
    return FakeHandoverK8s()


def expect_http_error(fn, code: str, status: int) -> HandoverHTTPError:
    with pytest.raises(HandoverHTTPError) as ei:
        fn()
    assert ei.value.code == code
    assert ei.value.http_status == status
    return ei.value


# --------------------------------------------------------------------------- #
# 纯规则
# --------------------------------------------------------------------------- #

def test_occupancy_uses_max_cap_and_non_terminated_including_terminating():
    from app.handover_rules import compute_occupancy

    job = make_job(namespace=SRC["namespace"], name=SRC["name"], uid=SRC["uid"],
                   completions=12, complete=False)
    job["spec"]["parallelism"] = 4
    pods = [
        make_pod(uid="r0", name="r0", index=0, phase="Running", job_name=SRC["name"], job_uid=SRC["uid"]),
        make_pod(uid="r1", name="r1", index=1, phase="Running", job_name=SRC["name"], job_uid=SRC["uid"]),
        make_pod(uid="r2", name="r2", index=2, phase="Running", job_name=SRC["name"], job_uid=SRC["uid"]),
        make_pod(uid="t0", name="t0", index=3, phase="Running", job_name=SRC["name"], job_uid=SRC["uid"]),
        make_pod(uid="s0", name="s0", index=8, phase="Succeeded", job_name=SRC["name"], job_uid=SRC["uid"]),
    ]
    # t0 带 deletionTimestamp 且仍 Running => 退出中，必须计入未结束
    pods[3]["metadata"]["deletionTimestamp"] = "2026-12-07T05:00:00Z"

    occ = compute_occupancy(job, pods)
    assert occ["parallelism_cap"] == 4
    assert occ["non_terminated_pod_count"] == 4  # 3 Running + 1 terminating
    assert occ["terminating_pod_count"] == 1
    assert occ["occupied_slots"] == max(4, 4) == 4

    # 未结束 Pod 多于上限时，占用数取 Pod 数（退出中也在内）
    occ2 = compute_occupancy(job, pods, parallelism_override=3)
    assert occ2["parallelism_cap"] == 3
    assert occ2["occupied_slots"] == 4


def test_job_run_state_detects_terminal_and_suspended():
    from app.handover_rules import job_run_state

    running = make_job(complete=False)
    assert job_run_state(running) is None
    complete = make_job(complete=True)
    assert job_run_state(complete) == "complete"
    failed = make_job(complete=False)
    failed["status"]["conditions"] = [
        {"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}
    ]
    assert job_run_state(failed) == "failed"
    suspended = make_job(complete=False)
    suspended["spec"]["suspend"] = True
    assert job_run_state(suspended) == "suspended"


# --------------------------------------------------------------------------- #
# 创建 / 一次性完成
# --------------------------------------------------------------------------- #

def test_create_one_shot_completes_and_writes_both_with_uid_preconditions(store, fake):
    snap = create_or_resume(store, fake, make_request(operation_id="HO-OK", amount=2))

    assert snap["status"] == "completed"
    assert snap["transferred"] == 2
    assert snap["pending"] == 0
    assert snap["confirmation_pending"] is False
    assert snap["source"]["parallelism"] == 4       # 6 - 2
    assert snap["target"]["parallelism"] == 4       # 2 + 2
    assert snap["source"]["original_parallelism"] == 6
    assert snap["target"]["original_parallelism"] == 2
    assert len(snap["steps"]) == 1 and snap["steps"][0]["status"] == "committed"
    assert snap["steps"][0]["slots"] == 2

    # 集群侧真实落值
    assert fake.jobs[SRC_KEY]["spec"]["parallelism"] == 4
    assert fake.jobs[TGT_KEY]["spec"]["parallelism"] == 4

    # 两次写入都带 UID 前置条件，且顺序为先源后目标
    assert [c["key"] for c in fake.patch_calls] == [SRC_KEY, TGT_KEY]
    assert fake.patch_calls[0]["expected_uid"] == SRC["uid"]
    assert fake.patch_calls[1]["expected_uid"] == TGT["uid"]
    assert fake.patch_calls[0]["parallelism"] == 4
    assert fake.patch_calls[1]["parallelism"] == 4

    # 完成后锁释放
    assert store.find_lock(SRC["namespace"], SRC["name"]) is None
    assert store.find_lock(TGT["namespace"], TGT["name"]) is None

    # 事件留痕：created / batch_committed / completed
    kinds = [e["kind"] for e in store.list_events("HO-OK")]
    assert "created" in kinds and "batch_committed" in kinds and "completed" in kinds


def test_batched_transfer_progress_and_snapshot(store, fake):
    req = make_request(operation_id="HO-BATCH", amount=3, batch_size=1)

    s1 = create_or_resume(store, fake, req)
    assert s1["status"] == "in_progress"
    assert (s1["transferred"], s1["pending"]) == (1, 2)
    assert s1["source"]["parallelism"] == 5
    assert s1["target"]["parallelism"] == 3

    s2 = advance_handover(store, fake, "HO-BATCH")
    assert (s2["transferred"], s2["pending"]) == (2, 1)
    assert s2["source"]["parallelism"] == 4
    assert s2["target"]["parallelism"] == 4

    s3 = advance_handover(store, fake, "HO-BATCH")
    assert s3["status"] == "completed"
    assert s3["transferred"] == 3 and s3["pending"] == 0
    assert s3["source"]["parallelism"] == 3   # 6-3，保底 1 未破
    assert s3["target"]["parallelism"] == 5   # 2+3

    # 每批一条源写 + 一条目标写，共 6 次；每批绝对值公式正确
    assert len(fake.patch_calls) == 6
    assert [c["parallelism"] for c in fake.patch_calls[::2]] == [5, 4, 3]
    assert [c["parallelism"] for c in fake.patch_calls[1::2]] == [3, 4, 5]

    fetched = get_snapshot(store, "HO-BATCH")
    assert fetched["operation_id"] == "HO-BATCH" and len(fetched["steps"]) == 3


def test_amount_cannot_exceed_source_cap_minus_one(store, fake):
    # cap=6 => 最多腾 5（至少留 1）
    snap = create_or_resume(store, fake, make_request(operation_id="HO-FLOOR-OK", amount=5))
    assert snap["status"] == "completed"
    assert fake.jobs[SRC_KEY]["spec"]["parallelism"] == 1

    # 超额请求在全新集群（cap 仍为 6）上被拒
    fresh = FakeHandoverK8s()
    err = expect_http_error(
        lambda: create_or_resume(store, fresh, make_request(operation_id="HO-FLOOR-BIG", amount=6)),
        "amount_exceeds_releasable", 400,
    )
    assert err.details["max_releasable"] == 5
    assert err.details["source_parallelism"] == 6
    # 被拒的交接单不落库、不写任何 patch
    assert store.get("HO-FLOOR-BIG") is None
    assert fresh.patch_calls == []


def test_create_rejects_uid_mismatch_and_non_running_jobs(store, fake):
    wrong = make_request(operation_id="HO-UID", amount=1,
                         source={**SRC, "uid": "00000000-0000-4000-8000-deadbeef0001"})
    err = expect_http_error(lambda: create_or_resume(store, fake, wrong),
                            "source_uid_changed", 409)
    assert err.details["actual_uid"] == SRC["uid"]
    assert store.get("HO-UID") is None

    # 源 Job 已 Complete -> 两边都须在运行
    fake.jobs[SRC_KEY]["status"]["conditions"] = [
        {"type": "Complete", "status": "True", "reason": "AllSucceeded"}
    ]
    expect_http_error(
        lambda: create_or_resume(store, fake, make_request(operation_id="HO-DONE-SRC", amount=1)),
        "source_job_finished", 409,
    )

    # 目标 suspend -> 拒绝
    fake2 = FakeHandoverK8s()
    fake2.jobs[TGT_KEY]["spec"]["suspend"] = True
    expect_http_error(
        lambda: create_or_resume(store, fake2, make_request(operation_id="HO-SUSP-TGT", amount=1)),
        "target_job_finished", 409,
    )

    # Job 消失 -> 404
    fake3 = FakeHandoverK8s()
    fake3.delete_job(SRC_KEY)
    expect_http_error(
        lambda: create_or_resume(store, fake3, make_request(operation_id="HO-GONE", amount=1)),
        "source_job_gone", 404,
    )


# --------------------------------------------------------------------------- #
# 幂等：同号同参续办 / 同号换参拒绝 / 重启持久化 / Job 锁
# --------------------------------------------------------------------------- #

def test_same_operation_same_params_resumes_after_restart_without_double_count(tmp_path, fake):
    db = str(tmp_path / "restart.db")
    s1 = HandoverStore(db)
    s1.init_schema()
    req = make_request(operation_id="HO-RESTART", amount=3, batch_size=1)

    s1_snap = create_or_resume(s1, fake, req)
    assert s1_snap["transferred"] == 1
    assert len(fake.patch_calls) == 2  # 首批：源降限 + 目标提额

    # 模拟进程重启：新建 store（同一 DB 文件）与新的 K8s 客户端包装同一集群对象
    s2 = HandoverStore(db)
    s2.init_schema()
    fake2 = FakeHandoverK8s(state=fake.state)  # job/pod dict 引用同一批已变更对象

    # 凭同号同参数重新提交 -> 续办第二批
    s2_snap = create_or_resume(s2, fake2, req)
    assert s2_snap["transferred"] == 2
    assert s2_snap["status"] == "in_progress"

    # 显式 advance 完成第三批
    s3_snap = advance_handover(s2, fake2, "HO-RESTART")
    assert s3_snap["status"] == "completed" and s3_snap["transferred"] == 3

    # 再次同号同参提交：只返回完成态，不新增写入、不重复计数
    before = len(fake2.patch_calls)
    replay = create_or_resume(s2, fake2, req)
    assert replay["transferred"] == 3 and replay["status"] == "completed"
    assert len(fake2.patch_calls) == before
    # 3 批 x 2 条写入腿，分别落在“重启前 fake”（2 条）与“重启后 fake2”（4 条）
    assert len(fake.patch_calls) + len(fake2.patch_calls) == 6


def test_same_operation_different_params_rejected(store, fake):
    create_or_resume(store, fake, make_request(operation_id="HO-PARAM", amount=2))
    err = expect_http_error(
        lambda: create_or_resume(store, fake, make_request(operation_id="HO-PARAM", amount=3)),
        "operation_id_param_mismatch", 409,
    )
    assert err.details["existing_params"]["amount"] == 2
    assert err.details["submitted_params"]["amount"] == 3

    # 改 UID 也算换参数
    expect_http_error(
        lambda: create_or_resume(
            store, fake,
            make_request(operation_id="HO-PARAM", amount=2,
                         target={**TGT, "uid": "55555555-0000-4000-8000-deadbeef0002"})),
        "operation_id_param_mismatch", 409,
    )


def test_job_lock_blocks_second_handover_until_release(store, fake):
    # 让目标写入回包超时且写入已生效 -> 批次 uncertain，交接单活动、锁仍持有
    fake.timeout_once.add(TGT_KEY)
    pending = create_or_resume(store, fake, make_request(operation_id="HO-LOCKED", amount=2, batch_size=1))
    assert pending["status"] == "awaiting_confirmation"
    assert store.find_lock(SRC["namespace"], SRC["name"])["operation_id"] == "HO-LOCKED"

    # 另一个操作号以同一源 Job 发起 -> 409
    err = expect_http_error(
        lambda: create_or_resume(store, fake, make_request(operation_id="HO-OTHER", amount=1)),
        "job_already_in_handover", 409,
    )
    assert err.details["locked_by"] == "HO-LOCKED"

    # HO-LOCKED 同时锁定了目标 Job（锁表两把锁）
    lock_tgt = store.find_lock(TGT["namespace"], TGT["name"])
    assert lock_tgt is not None and lock_tgt["operation_id"] == "HO-LOCKED"

    # 对账完成后锁释放，新交接可建立
    done = advance_handover(store, fake, "HO-LOCKED")  # 对账批次1并提交（T=1）
    assert done["transferred"] == 1
    done2 = advance_handover(store, fake, "HO-LOCKED")  # 批次2完成
    assert done2["status"] == "completed"
    assert store.find_lock(SRC["namespace"], SRC["name"]) is None
    assert store.find_lock(TGT["namespace"], TGT["name"]) is None

    fresh = create_or_resume(store, fake, make_request(operation_id="HO-AFTER", amount=1))
    assert fresh["status"] == "completed"


# --------------------------------------------------------------------------- #
# 超时待确认 + 对账只计一次
# --------------------------------------------------------------------------- #

def test_target_write_timeout_marks_confirmation_and_reconciles_once(store, fake):
    fake.timeout_once.add(TGT_KEY)
    snap = create_or_resume(store, fake, make_request(operation_id="HO-TIMEOUT-T", amount=2, batch_size=1))

    assert snap["status"] == "awaiting_confirmation"
    assert snap["confirmation_pending"] is True
    assert snap["transferred"] == 0          # 未确认不计数
    assert snap["pending"] == 2
    step = snap["steps"][0]
    assert step["status"] == "uncertain"
    assert step["target_leg"]["state"] == "uncertain"
    assert step["target_leg"]["error_type"] == "write_timeout"
    assert step["source_leg"]["state"] == "applied"
    # 写入其实已到达：目标 cap 已是期望值 3
    assert fake.jobs[TGT_KEY]["spec"]["parallelism"] == 3
    assert fake.jobs[SRC_KEY]["spec"]["parallelism"] == 5
    target_patch_count_after_timeout = sum(1 for c in fake.patch_calls if c["key"] == TGT_KEY) == 1

    # 续办对账：读到目标已是 3 -> 观测确认，不重复发 PATCH；批次提交计数 +1
    recon = advance_handover(store, fake, "HO-TIMEOUT-T")
    assert recon["status"] == "in_progress"
    assert recon["transferred"] == 1
    assert recon["steps"][0]["status"] == "committed"
    assert recon["steps"][0]["target_leg"]["via"] == "observed_reconcile"
    assert sum(1 for c in fake.patch_calls if c["key"] == TGT_KEY) == target_patch_count_after_timeout

    # 第二批正常完成
    final = advance_handover(store, fake, "HO-TIMEOUT-T")
    assert final["status"] == "completed" and final["transferred"] == 2
    assert fake.jobs[SRC_KEY]["spec"]["parallelism"] == 4
    assert fake.jobs[TGT_KEY]["spec"]["parallelism"] == 4
    # 每批恰好两条写（超时批的目标写只发过一次）
    assert len(fake.patch_calls) == 4


def test_source_write_timeout_then_reconcile_continues_to_target(store, fake):
    fake.timeout_once.add(SRC_KEY)
    snap = create_or_resume(store, fake, make_request(operation_id="HO-TIMEOUT-S", amount=1))
    assert snap["status"] == "awaiting_confirmation"
    assert snap["steps"][0]["source_leg"]["state"] == "uncertain"
    assert snap["steps"][0]["target_leg"]["state"] == "pending"
    assert fake.jobs[SRC_KEY]["spec"]["parallelism"] == 5  # 已生效

    recon = advance_handover(store, fake, "HO-TIMEOUT-S")
    assert recon["status"] == "completed"
    assert recon["transferred"] == 1
    assert recon["steps"][0]["source_leg"]["via"] == "observed_reconcile"
    assert recon["steps"][0]["target_leg"]["state"] == "applied"
    assert fake.jobs[SRC_KEY]["spec"]["parallelism"] == 5
    assert fake.jobs[TGT_KEY]["spec"]["parallelism"] == 3


def test_control_plane_outage_on_preflight_is_503_and_resumes(store, fake):
    create_or_resume(store, fake, make_request(operation_id="HO-OUTAGE", amount=2, batch_size=1))
    assert store.get("HO-OUTAGE")["transferred"] == 1

    fake.read_error = ControlPlaneUnavailable("connection refused", error_type="connect")
    err = expect_http_error(
        lambda: advance_handover(store, fake, "HO-OUTAGE"),
        "control_plane_unavailable", 503,
    )
    assert err.details["error_type"] == "connect"
    # 交接单仍是 in_progress，计数不变
    assert store.get("HO-OUTAGE")["status"] == "in_progress"
    assert store.get("HO-OUTAGE")["transferred"] == 1

    fake.read_error = None
    final = advance_handover(store, fake, "HO-OUTAGE")
    assert final["status"] == "completed" and final["transferred"] == 2


# --------------------------------------------------------------------------- #
# 停止条件：消失 / 换 UID / 结束
# --------------------------------------------------------------------------- #

def test_stop_when_source_uid_changes_during_advance(store, fake):
    create_or_resume(store, fake, make_request(operation_id="HO-STOP-UID", amount=3, batch_size=1))
    calls_before = len(fake.patch_calls)
    old, new = fake.swap_uid(SRC_KEY)
    assert new != SRC["uid"]

    snap = advance_handover(store, fake, "HO-STOP-UID")
    assert snap["status"] == "stopped"
    assert snap["stop_reason"] == "source_uid_changed"
    assert snap["stop_detail"]["expected_uid"] == SRC["uid"]
    assert snap["stop_detail"]["actual_uid"] == new
    assert store.find_lock(SRC["namespace"], SRC["name"]) is None

    # 停止后再推进直接返回 stopped，不产生新写入
    again = advance_handover(store, fake, "HO-STOP-UID")
    assert again["status"] == "stopped"
    assert len(fake.patch_calls) == calls_before


def test_stop_when_job_deleted_during_advance(store, fake):
    create_or_resume(store, fake, make_request(operation_id="HO-STOP-GONE", amount=2, batch_size=1))
    fake.delete_job(TGT_KEY)
    snap = advance_handover(store, fake, "HO-STOP-GONE")
    assert snap["status"] == "stopped"
    assert snap["stop_reason"] == "target_job_gone"
    assert store.find_lock(TGT["namespace"], TGT["name"]) is None


def test_stop_when_source_finishes_during_advance(store, fake):
    create_or_resume(store, fake, make_request(operation_id="HO-STOP-FIN", amount=2, batch_size=1))
    fake.jobs[SRC_KEY]["status"]["conditions"] = [
        {"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}
    ]
    snap = advance_handover(store, fake, "HO-STOP-FIN")
    assert snap["status"] == "stopped"
    assert snap["stop_reason"] == "source_job_finished"
    assert snap["stop_detail"]["run_state"] == "failed"


# --------------------------------------------------------------------------- #
# 真实 K8sClient 的 PATCH 报文 / 前置条件错误映射（MockTransport）
# --------------------------------------------------------------------------- #

def test_k8s_client_patch_carries_uid_precondition_and_maps_errors():
    def ok_handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "PATCH"
        assert request.url.path == "/apis/batch/v1/namespaces/ns/jobs/j"
        body = json.loads(request.content)
        assert body["metadata"]["uid"] == "u1"
        assert body["metadata"]["resourceVersion"] == "1001"
        assert body["spec"]["parallelism"] == 3
        return httpx.Response(200, json={
            "metadata": {"uid": "u1", "resourceVersion": "1002"},
            "spec": {"parallelism": 3},
        })

    client = K8sClient("http://k8s", transport=httpx.MockTransport(ok_handler))
    out = client.patch_job_parallelism("ns", "j", 3, expected_uid="u1",
                                       expected_resource_version="1001")
    assert out["spec"]["parallelism"] == 3

    def conflict_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(409, json={"reason": "UIDPreconditionFailed", "message": "uid changed"})

    c2 = K8sClient("http://k8s", transport=httpx.MockTransport(conflict_handler))
    with pytest.raises(PreconditionFailed) as ei:
        c2.patch_job_parallelism("ns", "j", 3, expected_uid="u1")
    assert ei.value.reason == "UIDPreconditionFailed"

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out waiting for response")

    c3 = K8sClient("http://k8s", transport=httpx.MockTransport(timeout_handler), write_timeout=0.1)
    with pytest.raises(ControlPlaneUnavailable) as ei:
        c3.patch_job_parallelism("ns", "j", 3, expected_uid="u1")
    assert ei.value.error_type == "write_timeout"


# --------------------------------------------------------------------------- #
# mock_k8s 样例端自身的 PATCH 前置条件与演示控制
# --------------------------------------------------------------------------- #

@pytest.fixture()
def mock_client():
    with TestClient(mock_app) as c:
        r = c.post("/_mock/reset?scenario=handover")
        assert r.status_code == 200
        yield c


def test_mock_patch_enforces_uid_and_rv_and_controls(mock_client):
    state = mock_client.get("/_mock/state").json()
    src = next(j for j in state["jobs"] if j["name"] == "low-priority-build")
    tgt = next(j for j in state["jobs"] if j["name"] == "artifact-check")
    assert src["parallelism"] == 6 and tgt["parallelism"] == 2

    # 错误 UID -> 409 UIDPreconditionFailed
    r = mock_client.patch(
        f"/apis/batch/v1/namespaces/{SRC['namespace']}/jobs/low-priority-build",
        json={"metadata": {"uid": "wrong-uid"}, "spec": {"parallelism": 5}},
    )
    assert r.status_code == 409 and r.json()["reason"] == "UIDPreconditionFailed"

    # 错误 RV -> 409 ResourceVersionConflict
    r = mock_client.patch(
        f"/apis/batch/v1/namespaces/{SRC['namespace']}/jobs/low-priority-build",
        json={"metadata": {"uid": SRC["uid"], "resourceVersion": "9999"},
              "spec": {"parallelism": 5}},
    )
    assert r.status_code == 409 and r.json()["reason"] == "ResourceVersionConflict"

    # 正确前置 -> 200，parallelism 落值、RV 递增
    r = mock_client.patch(
        f"/apis/batch/v1/namespaces/{SRC['namespace']}/jobs/low-priority-build",
        json={"metadata": {"uid": SRC["uid"], "resourceVersion": src["resourceVersion"]},
              "spec": {"parallelism": 5}},
    )
    assert r.status_code == 200, r.text
    assert r.json()["spec"]["parallelism"] == 5
    assert r.json()["metadata"]["resourceVersion"] != src["resourceVersion"]

    # 非法 parallelism -> 422
    r = mock_client.patch(
        f"/apis/batch/v1/namespaces/{SRC['namespace']}/jobs/low-priority-build",
        json={"metadata": {"uid": SRC["uid"]}, "spec": {"parallelism": 0}},
    )
    assert r.status_code == 422

    # Pod 延迟退出控制：terminate -> state 中 terminating=True；finish -> False/终态
    pod = next(p for p in state["pods"] if p["name"] == "low-build-3")
    r = mock_client.post(f"/_mock/pods/{SRC['namespace']}/low-build-3/terminate", json={"delay_seconds": 0})
    assert r.status_code == 200 and r.json()["terminating"] is True
    state2 = mock_client.get("/_mock/state").json()
    p3 = next(p for p in state2["pods"] if p["name"] == "low-build-3")
    assert p3["terminating"] is True and p3["phase"] == "Running" and p3["deletion_timestamp"]
    r = mock_client.post(f"/_mock/pods/{SRC['namespace']}/low-build-3/finish")
    assert r.status_code == 200 and r.json()["finished"] is True
    state3 = mock_client.get("/_mock/state").json()
    p3b = next(p for p in state3["pods"] if p["name"] == "low-build-3")
    assert p3b["phase"] == "Succeeded" and p3b["terminating"] is False

    # 换 UID 控制
    r = mock_client.post(f"/_mock/jobs/{TGT['namespace']}/artifact-check/swap-uid")
    assert r.status_code == 200 and r.json()["new_uid"] != TGT["uid"]

    # 删除 Job 控制
    r = mock_client.post(f"/_mock/jobs/{TGT['namespace']}/artifact-check/delete")
    assert r.status_code == 200 and r.json()["deleted"] is True
    r = mock_client.get(f"/apis/batch/v1/namespaces/{TGT['namespace']}/jobs/artifact-check")
    assert r.status_code == 404


# --------------------------------------------------------------------------- #
# FastAPI 路由层（TestClient + 注入 Fake）
# --------------------------------------------------------------------------- #

@pytest.fixture()
def api_client(tmp_path, fake):
    settings = Settings(db_path=str(tmp_path / "api-handover.db"))
    app = create_app(settings, k8s=fake)
    client = TestClient(app)
    yield client
    client.close()


def test_api_handover_full_lifecycle_and_aliases(api_client):
    payload = {"operation_id": "HO-API-1", "amount": 2, "source": SRC, "target": TGT}
    r = api_client.post("/api/v1/handovers", json=payload)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["status"] == "completed" and body["transferred"] == 2

    r = api_client.get("/api/v1/handovers/HO-API-1")
    assert r.status_code == 200 and r.json()["operation_id"] == "HO-API-1"

    r = api_client.get("/api/v1/handovers")
    assert r.status_code == 200 and r.json()["count"] == 1

    # 对已完成单再 advance -> 200 完成态，不重复计数
    r = api_client.post("/api/v1/handovers/HO-API-1/advance", json={})
    assert r.status_code == 200 and r.json()["transferred"] == 2

    # 同号换参数 -> 409（FastAPI detail 包装）
    r = api_client.post("/api/v1/handovers", json={**payload, "amount": 3})
    assert r.status_code == 409
    assert r.json()["detail"]["code"] == "operation_id_param_mismatch"

    # 未知操作号 -> 404
    r = api_client.get("/api/v1/handovers/NOPE")
    assert r.status_code == 404 and r.json()["detail"]["code"] == "handover_not_found"

    # 单数前缀 + 扁平字段别名 + quota 别名
    flat = {
        "operation_id": "HO-API-2",
        "quota": 1,
        "source_namespace": SRC["namespace"], "source_name": SRC["name"], "source_uid": SRC["uid"],
        "target_namespace": TGT["namespace"], "target_name": TGT["name"], "target_uid": TGT["uid"],
    }
    r = api_client.post("/api/v1/handover", json=flat)
    assert r.status_code == 200, r.text
    assert r.json()["transferred"] == 1

    # advance 别名 /resume 可用（已完成单幂等返回）
    r = api_client.post("/api/v1/handovers/HO-API-2/resume", json={})
    assert r.status_code == 200 and r.json()["operation_id"] == "HO-API-2"

    # admin 重置
    r = api_client.post("/api/v1/admin/handovers/reset")
    assert r.status_code == 200
    assert r.json()["deleted_handovers"] == 2
    assert api_client.get("/api/v1/handovers").json()["count"] == 0


def test_api_handover_validation_errors(api_client):
    base = {"operation_id": "HO-BAD", "source": SRC, "target": TGT}
    r = api_client.post("/api/v1/handovers", json={**base, "amount": 0})
    assert r.status_code == 422

    r = api_client.post("/api/v1/handovers", json={"operation_id": "HO-BAD2", "amount": 1})
    assert r.status_code == 422  # 缺 source/target

    r = api_client.post("/api/v1/handovers", json={**base, "operation_id": "bad/id"})
    assert r.status_code == 422

    # 源目标相同 -> 422
    same = {"operation_id": "HO-SAME", "amount": 1, "source": SRC, "target": SRC}
    r = api_client.post("/api/v1/handovers", json=same)
    assert r.status_code == 422


def test_api_lock_conflict_returns_409(api_client, fake):
    fake.timeout_once.add(TGT_KEY)
    r = api_client.post("/api/v1/handovers", json={
        "operation_id": "HO-API-PEND", "amount": 2, "batch_size": 1, "source": SRC, "target": TGT,
    })
    assert r.status_code == 200 and r.json()["status"] == "awaiting_confirmation"

    r2 = api_client.post("/api/v1/handovers", json={
        "operation_id": "HO-API-OTHER", "amount": 1, "source": SRC, "target": TGT,
    })
    assert r2.status_code == 409
    assert r2.json()["detail"]["code"] == "job_already_in_handover"
