"""API 请求/响应的数据模型。"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, field_validator


class PodSummaryReportIn(BaseModel):
    """Pod 上报的分片摘要。

    Pod 应通过 Downward API / 环境变量拿到所属 Job 的 namespace/name/uid 与
    分片索引，并在完成分片后上报结果摘要（建议为输出产物的 sha256）。
    """

    namespace: str = Field(..., min_length=1, max_length=253, description="Job 所在命名空间")
    job_name: str = Field(..., min_length=1, max_length=253, description="Job 名称")
    job_uid: str = Field(..., min_length=1, max_length=256, description="Job 的 Kubernetes UID")
    pod_name: str = Field(..., min_length=1, max_length=253, description="上报 Pod 名称")
    pod_uid: str = Field(..., min_length=1, max_length=256, description="上报 Pod 的 Kubernetes UID")
    index: int = Field(..., ge=0, description="分片索引（对应 batch.kubernetes.io/job-completion-index）")
    summary_digest: str = Field(..., min_length=1, max_length=256, description="分片结果摘要，如 sha256:<hex>")
    summary: dict[str, Any] | None = Field(
        default=None, description="可选的摘要明细（行数、产物路径等），不参与一致性比对"
    )
    reported_at: datetime | None = Field(default=None, description="Pod 生成摘要的时间（可选）")
    source: str | None = Field(default="pod", max_length=64, description="上报来源标记")

    @field_validator("namespace", "job_name", "job_uid", "pod_name", "pod_uid", "summary_digest")
    @classmethod
    def _strip(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("字段不能为空白")
        return value


class VerifyRequest(BaseModel):
    namespace: str = Field(..., min_length=1, max_length=253)
    job_name: str = Field(..., min_length=1, max_length=253)


class ResetResult(BaseModel):
    reset: bool = True
    deleted_events: int
    deleted_reports: int
