"""测试用 Kubernetes 对象 / 上报记录工厂。"""

from __future__ import annotations

from typing import Any


def make_job(
    *,
    namespace: str = "ns",
    name: str = "j",
    uid: str = "job-uid-1",
    completions: int = 3,
    mode: str = "Indexed",
    complete: bool = True,
    succeeded: int | None = None,
) -> dict[str, Any]:
    status: dict[str, Any] = {"active": 0, "succeeded": completions if succeeded is None else succeeded, "failed": 0}
    if complete:
        status["conditions"] = [
            {"type": "Complete", "status": "True", "reason": "AllSucceeded", "lastTransitionTime": "2026-12-07T01:25:00Z"}
        ]
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "namespace": namespace, "uid": uid, "creationTimestamp": "2026-12-07T01:00:00Z"},
        "spec": {"completionMode": mode, "completions": completions, "parallelism": completions},
        "status": status,
    }


def make_pod(
    *,
    uid: str,
    name: str | None = None,
    namespace: str = "ns",
    job_name: str = "j",
    job_uid: str = "job-uid-1",
    index: int | None = 0,
    phase: str = "Succeeded",
    exit_code: int = 0,
    with_owner_ref: bool = True,
    with_index_annotation: bool = True,
    with_controller_label: bool = True,
    annotation_key: str = "batch.kubernetes.io/job-completion-index",
) -> dict[str, Any]:
    annotations: dict[str, str] = {}
    if with_index_annotation and index is not None:
        annotations[annotation_key] = str(index)
    labels = {"job-name": job_name}
    if with_controller_label:
        labels["controller-uid"] = job_uid
        labels["batch.kubernetes.io/controller-uid"] = job_uid
    owner_refs = []
    if with_owner_ref:
        owner_refs = [
            {"apiVersion": "batch/v1", "kind": "Job", "name": job_name, "uid": job_uid,
             "controller": True, "blockOwnerDeletion": True}
        ]
    if phase == "Succeeded":
        state = {"terminated": {"exitCode": 0, "reason": "Completed", "finishedAt": "2026-12-07T01:05:00Z"}}
        completion = "2026-12-07T01:05:00Z"
    else:
        state = {"terminated": {"exitCode": exit_code, "reason": "Error", "finishedAt": "2026-12-07T01:05:00Z"}}
        completion = None
    status: dict[str, Any] = {"phase": phase, "startTime": "2026-12-07T01:01:00Z",
                              "containerStatuses": [{"name": "worker", "state": state, "ready": phase == "Succeeded"}]}
    if completion:
        status["completionTime"] = completion
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name or f"pod-{uid}", "namespace": namespace, "uid": uid,
                     "labels": labels, "annotations": annotations, "ownerReferences": owner_refs},
        "spec": {"restartPolicy": "Never"},
        "status": status,
    }


def make_report(
    *,
    pod_uid: str,
    index: int = 0,
    digest: str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    namespace: str = "ns",
    job_name: str = "j",
    job_uid: str = "job-uid-1",
    pod_name: str | None = None,
) -> dict[str, Any]:
    return {
        "namespace": namespace,
        "job_name": job_name,
        "job_uid": job_uid,
        "pod_name": pod_name or f"pod-{pod_uid}",
        "pod_uid": pod_uid,
        "index": index,
        "summary_digest": digest,
        "event_count": 1,
        "last_received_at": "2026-12-07T01:10:00.000000Z",
    }


class FakeK8s:
    def __init__(self, job: dict[str, Any] | None = None, pods: list[dict[str, Any]] | None = None,
                 error: Exception | None = None):
        self.job = job
        self.pods = pods or []
        self.error = error
        self.job_calls: list[tuple[str, str]] = []
        self.pod_calls: list[tuple[str, str]] = []

    def get_job(self, namespace: str, job_name: str) -> dict[str, Any]:
        self.job_calls.append((namespace, job_name))
        if self.error is not None:
            raise self.error
        if self.job is None:
            from app.k8s_client import JobNotFound
            raise JobNotFound(f"Job {namespace}/{job_name} not found")
        return self.job

    def list_pods_for_job(self, namespace: str, job_name: str) -> list[dict[str, Any]]:
        self.pod_calls.append((namespace, job_name))
        if self.error is not None:
            raise self.error
        return self.pods
