"""Kubernetes API 客户端（只实现核对所需的只读接口）。

- GET /apis/batch/v1/namespaces/{ns}/jobs/{name}   获取 Job 预期索引
- GET /api/v1/namespaces/{ns}/pods?labelSelector=…  获取 Pod 状态

样例端（mock_k8s.server）实现了同样的路径与 K8s 风格响应；
对接真实集群时通过 K8S_API_BASE / ServiceAccount 令牌与 CA 配置即可。
"""

from __future__ import annotations

from typing import Any

import httpx


class ControlPlaneUnavailable(RuntimeError):
    """控制面失联：连接失败、超时、5xx 等，无法完成实时核对。"""

    def __init__(self, message: str, *, error_type: str = "transport"):
        super().__init__(message)
        self.error_type = error_type


class JobNotFound(RuntimeError):
    """Job 在 Kubernetes 中不存在（404）。"""


class K8sAPIError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code


class K8sClient:
    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 5.0,
        bearer_token: str | None = None,
        verify: bool | str = False,
        transport: httpx.BaseTransport | None = None,
    ):
        self.base_url = base_url.rstrip("/")
        headers = {"Accept": "application/json"}
        if bearer_token:
            headers["Authorization"] = f"Bearer {bearer_token}"
        self._client = httpx.Client(
            base_url=self.base_url,
            timeout=timeout,
            headers=headers,
            verify=verify,
            transport=transport,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "K8sClient":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def _get_json(self, path: str, *, not_found_message: str) -> dict[str, Any]:
        try:
            response = self._client.get(path)
        except httpx.TimeoutException as exc:
            raise ControlPlaneUnavailable(f"请求 Kubernetes API 超时: {exc}", error_type="timeout") from exc
        except httpx.TransportError as exc:
            raise ControlPlaneUnavailable(f"无法连接 Kubernetes API ({self.base_url}): {exc}", error_type="connect") from exc

        if response.status_code == 404:
            raise JobNotFound(not_found_message)
        if response.status_code >= 500:
            raise ControlPlaneUnavailable(
                f"Kubernetes API 返回 {response.status_code}: {response.text[:300]}",
                error_type=f"http_{response.status_code}",
            )
        if response.status_code >= 400:
            raise K8sAPIError(
                f"Kubernetes API 返回 {response.status_code}: {response.text[:300]}",
                status_code=response.status_code,
            )
        try:
            return response.json()
        except ValueError as exc:
            raise K8sAPIError(f"Kubernetes API 响应不是合法 JSON: {response.text[:300]}") from exc

    def get_job(self, namespace: str, job_name: str) -> dict[str, Any]:
        return self._get_json(
            f"/apis/batch/v1/namespaces/{namespace}/jobs/{job_name}",
            not_found_message=f"Job {namespace}/{job_name} 不存在于 Kubernetes API",
        )

    def list_pods_for_job(self, namespace: str, job_name: str) -> list[dict[str, Any]]:
        path = f"/api/v1/namespaces/{namespace}/pods"
        try:
            response = self._client.get(path, params={"labelSelector": f"job-name={job_name}"})
        except httpx.TimeoutException as exc:
            raise ControlPlaneUnavailable(f"请求 Pod 列表超时: {exc}", error_type="timeout") from exc
        except httpx.TransportError as exc:
            raise ControlPlaneUnavailable(f"无法连接 Kubernetes API ({self.base_url}): {exc}", error_type="connect") from exc

        if response.status_code >= 500:
            raise ControlPlaneUnavailable(
                f"Pod 列表 API 返回 {response.status_code}: {response.text[:300]}",
                error_type=f"http_{response.status_code}",
            )
        if response.status_code == 404:
            raise JobNotFound(f"命名空间 {namespace} 不存在")
        if response.status_code >= 400:
            raise K8sAPIError(
                f"Pod 列表 API 返回 {response.status_code}: {response.text[:300]}",
                status_code=response.status_code,
            )
        data = response.json()
        return list(data.get("items", []))
