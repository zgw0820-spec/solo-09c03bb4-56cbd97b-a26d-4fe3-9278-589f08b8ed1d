"""本地 Kubernetes 样例端的种子数据构造器。

生成的对象刻意贴近真实 Kubernetes API 结构（batch/v1 Job、v1 Pod、
ownerReferences、job-name/controller-uid 标签、job-completion-index 注解、
containerStatuses），供核对服务像访问真实集群一样读取。

三个核对场景：
- late  : 3 个索引全部成功且 Job 已 Complete，用于“迟报补齐”；
- retry : 索引 0 存在两个都 Succeeded 的重试 Pod 且摘要来源不同，用于“同索引重试冲突”；
- gap   : Job 标记 Complete 但索引 2 只有 Failed Pod，用于“完成态仍逐索引核验”。

另有 handover 场景：low-priority-build（源，parallelism=6，含可触发延迟退出的
Running Pod）与 artifact-check（目标制品检查，parallelism=2）两个在运行的
Indexed Job，用于并行名额交接 API 的端到端演示。
"""

from __future__ import annotations

from copy import deepcopy
from typing import Any

NS = "release-demo"


def _owner_ref(job_name: str, job_uid: str) -> list[dict[str, Any]]:
    return [
        {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "name": job_name,
            "uid": job_uid,
            "controller": True,
            "blockOwnerDeletion": True,
        }
    ]


def make_job(
    *,
    name: str,
    uid: str,
    completions: int,
    namespace: str = NS,
    completion_mode: str = "Indexed",
    parallelism: int | None = None,
    succeeded: int | None = None,
    failed: int = 0,
    active: int = 0,
    complete: bool = True,
    created: str = "2026-12-07T01:00:00Z",
) -> dict[str, Any]:
    conditions: list[dict[str, Any]] = []
    if complete:
        conditions.append(
            {
                "type": "Complete",
                "status": "True",
                "reason": "AllSucceeded",
                "message": "Job completed successfully.",
                "lastProbeTime": created,
                "lastTransitionTime": created,
            }
        )
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "uid": uid,
            "resourceVersion": "1001",
            "generation": 1,
            "creationTimestamp": created,
            "labels": {"app.kubernetes.io/name": "shard-gate-demo", "demo": "indexed-job"},
        },
        "spec": {
            "completionMode": completion_mode,
            "completions": completions,
            "parallelism": parallelism or completions,
            "backoffLimit": 2,
            "suspend": False,
            "ttlSecondsAfterFinished": 86400,
            "template": {
                "metadata": {"labels": {"job-name": name}},
                "spec": {
                    "restartPolicy": "Never",
                    "serviceAccountName": "default",
                    "nodeName": "sample-node-1",
                    "containers": [
                        {
                            "name": "shard-worker",
                            "image": "shard-worker:1.0.0",
                            "imagePullPolicy": "IfNotPresent",
                            "command": ["/usr/local/bin/shard-worker"],
                            "args": [f"--job={name}", "--index=$(JOB_COMPLETION_INDEX)"],
                            "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}},
                        }
                    ],
                },
            },
        },
        "status": {
            "conditions": conditions,
            "startTime": created,
            "completionTime": "2026-12-07T01:25:00Z" if complete else None,
            "active": active,
            "succeeded": completions if succeeded is None else succeeded,
            "failed": failed,
        },
    }


def make_pod(
    *,
    name: str,
    uid: str,
    job_name: str,
    job_uid: str,
    index: int | None,
    phase: str,
    namespace: str = NS,
    exit_code: int = 0,
    started: str = "2026-12-07T01:01:00Z",
    finished: str = "2026-12-07T01:05:00Z",
    restart_count: int = 0,
    index_annotation: bool = True,
    extra_labels: dict[str, str] | None = None,
    extra_annotations: dict[str, str] | None = None,
    deletion_timestamp: str | None = None,
    grace_period_seconds: int | None = None,
) -> dict[str, Any]:
    if phase == "Succeeded":
        terminated: dict[str, Any] = {
            "exitCode": 0,
            "reason": "Completed",
            "startedAt": started,
            "finishedAt": finished,
        }
        container_state: dict[str, Any] = {"terminated": terminated}
        ready = True
    elif phase == "Failed":
        terminated = {
            "exitCode": exit_code,
            "reason": "Error",
            "message": "shard processing failed: checksum mismatch on shard data",
            "startedAt": started,
            "finishedAt": finished,
        }
        container_state = {"terminated": terminated}
        ready = False
    elif phase == "Running":
        container_state = {"running": {"startedAt": started}}
        ready = True
    else:
        container_state = {"waiting": {"reason": "ContainerCreating"}}
        ready = False

    annotations: dict[str, str] = {}
    if index_annotation and index is not None:
        annotations["batch.kubernetes.io/job-completion-index"] = str(index)
    if extra_annotations:
        annotations.update(extra_annotations)

    labels = {
        "job-name": job_name,
        "controller-uid": job_uid,
        "batch.kubernetes.io/controller-uid": job_uid,
        "app": "shard-worker",
    }
    if extra_labels:
        labels.update(extra_labels)

    status: dict[str, Any] = {
        "phase": phase,
        "podIP": f"10.244.{(int(uid[:2], 16) % 20) + 1}.{abs(hash(uid)) % 200 + 20}",
        "startTime": started,
        "containerStatuses": [
            {
                "name": "shard-worker",
                "state": container_state,
                "lastState": {},
                "ready": ready,
                "restartCount": restart_count,
                "image": "shard-worker:1.0.0",
                "imageID": "docker-pullable://shard-worker@sha256:" + uid.replace("-", "") * 2,
                "containerID": "containerd://" + uid.replace("-", ""),
            }
        ],
    }
    if phase == "Succeeded":
        status["completionTime"] = finished
    if phase == "Failed":
        status["reason"] = "Error"
        status["message"] = "one or more containers exited"

    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "uid": uid,
            "resourceVersion": "2001",
            "creationTimestamp": started,
            "labels": labels,
            "annotations": annotations,
            "ownerReferences": _owner_ref(job_name, job_uid),
            **({"deletionTimestamp": deletion_timestamp} if deletion_timestamp else {}),
            **(
                {"deletionGracePeriodSeconds": grace_period_seconds}
                if grace_period_seconds is not None
                else {}
            ),
        },
        "spec": {
            "volumes": [{"name": "shard-data", "emptyDir": {}}],
            "containers": [
                {
                    "name": "shard-worker",
                    "image": "shard-worker:1.0.0",
                    "args": [f"--index={index if index is not None else 'unknown'}"],
                    "resources": {},
                    "volumeMounts": [{"name": "shard-data", "mountPath": "/data/shards"}],
                }
            ],
            "nodeName": "sample-node-1",
            "restartPolicy": "Never",
        },
        "status": status,
    }


def _late_scenario() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    job_uid = "00000000-1111-4111-8111-111111111101"
    job = make_job(name="shard-late", uid=job_uid, completions=3, succeeded=3)
    pods = [
        make_pod(
            name="shard-late-0",
            uid="11111111-0000-4000-8000-000000000001",
            job_name="shard-late",
            job_uid=job_uid,
            index=0,
            phase="Succeeded",
            started="2026-12-07T01:01:00Z",
            finished="2026-12-07T01:06:00Z",
        ),
        make_pod(
            name="shard-late-1",
            uid="11111111-0000-4000-8000-000000000002",
            job_name="shard-late",
            job_uid=job_uid,
            index=1,
            phase="Succeeded",
            started="2026-12-07T01:01:10Z",
            finished="2026-12-07T01:07:00Z",
        ),
        make_pod(
            name="shard-late-2",
            uid="11111111-0000-4000-8000-000000000003",
            job_name="shard-late",
            job_uid=job_uid,
            index=2,
            phase="Succeeded",
            started="2026-12-07T01:01:20Z",
            finished="2026-12-07T01:08:00Z",
        ),
    ]
    return [job], pods


def _retry_scenario() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    job_uid = "00000000-2222-4222-8222-222222222202"
    # 3 个成功 Pod（索引 0 有两次成功尝试）+ 1 个失败 Pod；Job 控制器计数为样例数据。
    job = make_job(
        name="shard-retry",
        uid=job_uid,
        completions=2,
        succeeded=3,
        failed=1,
        complete=True,
        created="2026-12-07T02:00:00Z",
    )
    pods = [
        make_pod(
            name="shard-retry-0-attempt1-failed",
            uid="22222222-0000-4000-8000-0000000000f1",
            job_name="shard-retry",
            job_uid=job_uid,
            index=0,
            phase="Failed",
            exit_code=1,
            started="2026-12-07T02:01:00Z",
            finished="2026-12-07T02:04:00Z",
            restart_count=0,
        ),
        make_pod(
            name="shard-retry-0-a",
            uid="22222222-0000-4000-8000-0000000000a1",
            job_name="shard-retry",
            job_uid=job_uid,
            index=0,
            phase="Succeeded",
            started="2026-12-07T02:05:00Z",
            finished="2026-12-07T02:09:00Z",
        ),
        make_pod(
            name="shard-retry-0-b",
            uid="22222222-0000-4000-8000-0000000000b1",
            job_name="shard-retry",
            job_uid=job_uid,
            index=0,
            phase="Succeeded",
            started="2026-12-07T02:10:00Z",
            finished="2026-12-07T02:14:00Z",
        ),
        make_pod(
            name="shard-retry-1",
            uid="22222222-0000-4000-8000-000000000011",
            job_name="shard-retry",
            job_uid=job_uid,
            index=1,
            phase="Succeeded",
            started="2026-12-07T02:01:30Z",
            finished="2026-12-07T02:08:00Z",
        ),
    ]
    return [job], pods


def _gap_scenario() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    job_uid = "00000000-3333-4333-8333-333333333303"
    # 故意让 Job 状态显示 Complete/succeeded=3，但索引 2 的 Pod 实际 Failed：
    # 核对服务不能只信 Job 状态，必须逐索引看 Pod。
    job = make_job(name="shard-gap", uid=job_uid, completions=3, succeeded=3, failed=0, complete=True)
    pods = [
        make_pod(
            name="shard-gap-0",
            uid="33333333-0000-4000-8000-000000000001",
            job_name="shard-gap",
            job_uid=job_uid,
            index=0,
            phase="Succeeded",
            finished="2026-12-07T03:06:00Z",
        ),
        make_pod(
            name="shard-gap-1",
            uid="33333333-0000-4000-8000-000000000002",
            job_name="shard-gap",
            job_uid=job_uid,
            index=1,
            phase="Succeeded",
            finished="2026-12-07T03:07:00Z",
        ),
        make_pod(
            name="shard-gap-2",
            uid="33333333-0000-4000-8000-000000000003",
            job_name="shard-gap",
            job_uid=job_uid,
            index=2,
            phase="Failed",
            exit_code=2,
            started="2026-12-07T03:01:20Z",
            finished="2026-12-07T03:05:30Z",
        ),
    ]
    return [job], pods


SCENARIO_BUILDERS = {
    "late": _late_scenario,
    "retry": _retry_scenario,
    "gap": _gap_scenario,
}


def _handover_scenario() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """名额交接演示场景：一个低优先级源 Job 与一个制品检查目标 Job，均在运行。

    源 ``low-priority-build``：completions=12、当前 parallelism=6（原上限），
    5 个 Running Pod（索引 0..4；演示中会把其中索引 3/4 置为“退出中”延迟退出），
    另有索引 8/9 已 Succeeded。
    目标 ``artifact-check``：completions=6、parallelism=2，2 个 Running Pod。

    数字设计使占用口径 ``max(parallelism, 未结束 Pod 数)`` 在分批降限过程中
    可被直接观察：例如源降到 parallelism=4 时若两个退出中 Pod 尚未结束，
    未结束 Pod 仍为 5，占用数为 max(4, 5)=5。
    """
    src_uid = "44444444-aaaa-4444-8444-444444444404"
    tgt_uid = "55555555-bbbb-4555-8555-555555555505"

    source = make_job(
        name="low-priority-build",
        uid=src_uid,
        completions=12,
        parallelism=6,
        active=5,
        succeeded=2,
        failed=0,
        complete=False,
        created="2026-12-07T04:00:00Z",
    )
    target = make_job(
        name="artifact-check",
        uid=tgt_uid,
        completions=6,
        parallelism=2,
        active=2,
        succeeded=0,
        failed=0,
        complete=False,
        created="2026-12-07T04:05:00Z",
    )

    pods: list[dict[str, Any]] = []
    for i in range(5):
        pods.append(
            make_pod(
                name=f"low-build-{i}",
                uid=f"44444444-0000-4000-8000-{i + 1:012d}",
                job_name="low-priority-build",
                job_uid=src_uid,
                index=i,
                phase="Running",
                started=f"2026-12-07T04:01:{i:02d}Z",
            )
        )
    for i, idx in ((8, 8), (9, 9)):
        pods.append(
            make_pod(
                name=f"low-build-{idx}",
                uid=f"44444444-0000-4000-8000-{idx:012d}",
                job_name="low-priority-build",
                job_uid=src_uid,
                index=idx,
                phase="Succeeded",
                started=f"2026-12-07T04:02:{i:02d}Z",
                finished=f"2026-12-07T04:20:{i:02d}Z",
            )
        )
    for i in range(2):
        pods.append(
            make_pod(
                name=f"artifact-check-{i}",
                uid=f"55555555-0000-4000-8000-{i + 1:012d}",
                job_name="artifact-check",
                job_uid=tgt_uid,
                index=i,
                phase="Running",
                started=f"2026-12-07T04:06:{i:02d}Z",
            )
        )
    return [source, target], pods


SCENARIO_BUILDERS["handover"] = _handover_scenario


def build_state(scenario: str = "all") -> dict[str, Any]:
    """构建样例集群状态。scenario='all' 时加载全部场景。"""
    jobs: list[dict[str, Any]] = []
    pods: list[dict[str, Any]] = []
    if scenario == "all":
        for builder in SCENARIO_BUILDERS.values():
            j, p = builder()
            jobs.extend(j)
            pods.extend(p)
    elif scenario in SCENARIO_BUILDERS:
        jobs, pods = SCENARIO_BUILDERS[scenario]()
    else:
        raise KeyError(f"unknown scenario: {scenario}")
    return {"scenario": scenario, "outage": False, "jobs": jobs, "pods": pods}


def clone_state(state: dict[str, Any]) -> dict[str, Any]:
    return deepcopy(state)
