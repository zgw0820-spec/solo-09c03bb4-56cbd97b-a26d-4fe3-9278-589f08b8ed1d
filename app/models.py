"""API 请求/响应的数据模型。"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator, model_validator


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


# --------------------------------------------------------------------------- #
# 并行名额交接（parallelism handover）
# --------------------------------------------------------------------------- #

class HandoverJobRefIn(BaseModel):
    """交接参与方：一个 Indexed Job 的命名空间 / 名称 / UID（UID 为写入前置条件）。"""

    model_config = ConfigDict(populate_by_name=True)

    namespace: str = Field(..., min_length=1, max_length=253, description="Job 所在命名空间")
    name: str = Field(..., min_length=1, max_length=253, description="Job 名称")
    uid: str = Field(..., min_length=1, max_length=256, description="Job 的 Kubernetes UID（前置条件）")

    @field_validator("namespace", "name", "uid")
    @classmethod
    def _strip(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("字段不能为空白")
        return value


class HandoverCreateIn(BaseModel):
    """创建/续办一笔名额交接。

    - ``operation_id`` 是幂等操作号：同号同参数重复提交=续办（只推进、不重复计数）；
      同号换参数返回 409；
    - ``amount`` 为申请调拨的名额数（也接受 ``quota`` / ``slots`` / ``count`` 别名）；
    - 源/目标可嵌套为 ``source`` / ``target`` 对象，也可用扁平字段
      ``source_namespace/source_name/source_uid`` 与 ``target_*``；
    - ``batch_size`` 为每批默认名额（省略时首批即全额，可在 advance 时逐批推进）。
    """

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    operation_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$",
        description="幂等操作号（同号同参数可续办，同号换参数拒绝）",
    )
    amount: int = Field(
        ...,
        ge=1,
        le=100000,
        validation_alias=AliasChoices("amount", "quota", "slots_requested", "count"),
        description="申请调拨的名额数；源 Job 降限后至少保留 1 个名额",
    )
    batch_size: int | None = Field(default=None, ge=1, le=100000, description="每批名额；省略则一次转完")

    source: HandoverJobRefIn | None = Field(default=None)
    target: HandoverJobRefIn | None = Field(default=None)

    source_namespace: str | None = Field(default=None, max_length=253)
    source_name: str | None = Field(default=None, max_length=253)
    source_uid: str | None = Field(default=None, max_length=256)
    target_namespace: str | None = Field(default=None, max_length=253)
    target_name: str | None = Field(default=None, max_length=253)
    target_uid: str | None = Field(default=None, max_length=256)

    @field_validator("operation_id")
    @classmethod
    def _strip_op(cls, value: str) -> str:
        return value.strip()

    @model_validator(mode="after")
    def _resolve_refs(self) -> "HandoverCreateIn":
        if self.source is None:
            if all(v is not None for v in (self.source_namespace, self.source_name, self.source_uid)):
                self.source = HandoverJobRefIn(
                    namespace=self.source_namespace, name=self.source_name, uid=self.source_uid
                )
            else:
                raise ValueError(
                    "source 必须提供 {namespace, name, uid}，或同时提供 "
                    "source_namespace/source_name/source_uid"
                )
        if self.target is None:
            if all(v is not None for v in (self.target_namespace, self.target_name, self.target_uid)):
                self.target = HandoverJobRefIn(
                    namespace=self.target_namespace, name=self.target_name, uid=self.target_uid
                )
            else:
                raise ValueError(
                    "target 必须提供 {namespace, name, uid}，或同时提供 "
                    "target_namespace/target_name/target_uid"
                )
        if (self.source.namespace, self.source.name, self.source.uid) == (
            self.target.namespace,
            self.target.name,
            self.target.uid,
        ):
            raise ValueError("源 Job 与目标 Job 不能是同一个 Indexed Job")
        return self


class HandoverAdvanceIn(BaseModel):
    """推进下一批；``slots`` 省略时用交接单的 batch_size，再省略则转完剩余。"""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    slots: int | None = Field(
        default=None,
        ge=1,
        le=100000,
        validation_alias=AliasChoices("slots", "batch_size", "amount"),
    )
