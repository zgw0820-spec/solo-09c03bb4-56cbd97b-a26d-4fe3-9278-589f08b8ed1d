"""FastAPI 入口：Pod 摘要接收/暂存、分片核对、暂存查询、演示重置与并行名额交接。"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Body, FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

from .config import Settings, get_settings
from .db import ReportStore
from .handover_service import (
    HandoverHTTPError,
    advance_handover,
    build_snapshot,
    create_or_resume,
    get_snapshot,
)
from .handover_store import HandoverStore
from .k8s_client import K8sClient
from .models import (
    HandoverAdvanceIn,
    HandoverCreateIn,
    PodSummaryReportIn,
    ResetResult,
    VerifyRequest,
)
from .service import run_verification

logger = logging.getLogger("shard_verify")


def create_app(
    settings: Settings | None = None,
    *,
    store: ReportStore | None = None,
    handover_store: HandoverStore | None = None,
    k8s: K8sClient | None = None,
) -> FastAPI:
    settings = settings or get_settings()
    store = store or ReportStore(settings.db_path)
    store.init_schema()
    handover_store = handover_store or HandoverStore(settings.db_path)
    handover_store.init_schema()
    own_k8s = k8s is None
    k8s = k8s or K8sClient(
        settings.k8s_api_base,
        timeout=settings.k8s_timeout_seconds,
        write_timeout=settings.k8s_write_timeout_seconds,
        bearer_token=settings.k8s_bearer_token,
        verify=settings.k8s_verify,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        logger.info("shard-verify starting; db=%s k8s=%s", settings.db_path, settings.k8s_api_base)
        try:
            yield
        finally:
            if own_k8s:
                k8s.close()

    app = FastAPI(
        title="Indexed Job 分片结果核对服务",
        description=(
            "接收 Pod 上报的分片摘要并暂存；核对时实时读取 Kubernetes Indexed Job 的"
            "预期索引与 Pod 状态，只计 UID/Job 归属/索引相符的成功 Pod，"
            "输出缺结果索引、缺报 Pod 与摘要冲突 Pod；控制面失联时返回待核实。"
        ),
        version="1.1.0",
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.state.settings = settings
    app.state.store = store
    app.state.handover_store = handover_store
    app.state.k8s = k8s

    def _raise_handover_error(exc: HandoverHTTPError) -> None:
        raise HTTPException(status_code=exc.http_status, detail=exc.to_detail())

    @app.get("/healthz", tags=["meta"])
    def healthz() -> dict[str, Any]:
        return {"status": "ok", "service": "shard-verify", "version": app.version}

    @app.get("/api/v1/meta", tags=["meta"])
    def meta() -> dict[str, Any]:
        return {
            "service": "shard-verify",
            "version": app.version,
            "demo_mode": settings.demo_mode,
            "k8s_api_base": settings.k8s_api_base,
            "k8s_write_timeout_seconds": settings.k8s_write_timeout_seconds,
            "admin_reset_enabled": settings.admin_reset_enabled,
            "rules": [
                "expected indices = 0..spec.completions-1 for Indexed Job",
                "only Succeeded pods with matching pod UID, Job owner UID and index count",
                "every expected index needs >=1 successful pod even if Job is Complete",
                "all successful pods at one index must report and share one digest",
                "control-plane unreachable => pending_verification while reports keep being accepted",
                "handover: POST /api/v1/handovers with operation_id+amount+source/target refs",
                "handover: both Jobs must be running; each Job joins at most one active handover",
                "handover: source parallelism reduced by amount but never below 1; "
                "occupied=max(parallelism, non-terminal pods incl. terminating)",
                "handover: writes carry UID preconditions; gone/UID-change/finished stops the handover",
                "handover: write response timeout => awaiting_confirmation; same op+params resumes; "
                "same op with different params is rejected; transferred slots counted once",
            ],
            "endpoints": {
                "handover_create_or_resume": ["POST /api/v1/handovers", "POST /api/v1/handover"],
                "handover_list": ["GET /api/v1/handovers"],
                "handover_status": [
                    "GET /api/v1/handovers/{operation_id}",
                    "GET /api/v1/handover/{operation_id}",
                ],
                "handover_advance": [
                    "POST /api/v1/handovers/{operation_id}/advance",
                    "POST /api/v1/handovers/{operation_id}/resume",
                    "POST /api/v1/handovers/{operation_id}/confirm",
                    "POST /api/v1/handovers/{operation_id}",
                ],
                "handover_admin_reset": ["POST /api/v1/admin/handovers/reset"],
            },
        }

    @app.post("/api/v1/reports", response_model=dict, status_code=201, tags=["reports"])
    def submit_report(report: PodSummaryReportIn) -> dict[str, Any]:
        """接收 Pod 上报的分片摘要；落 SQLite 暂存（同一 Pod UID 重复上报以最新摘要为准，历史留痕）。"""
        stored = store.add_report(report)
        logger.info(
            "report staged event=%s job=%s/%s pod=%s index=%s digest=%s",
            stored.get("event_id"),
            report.namespace,
            report.job_name,
            report.pod_uid,
            report.index,
            report.summary_digest[:32],
        )
        return {"accepted": True, "staged": True, "report": stored}

    @app.get("/api/v1/reports", tags=["reports"])
    def list_reports(
        namespace: str | None = Query(None),
        job_name: str | None = Query(None),
        pod_uid: str | None = Query(None),
    ) -> dict[str, Any]:
        rows = store.list_reports(namespace=namespace, job_name=job_name, pod_uid=pod_uid)
        return {"count": len(rows), "reports": rows}

    @app.get("/api/v1/report-events", tags=["reports"])
    def list_report_events(pod_uid: str | None = Query(None)) -> dict[str, Any]:
        events = store.list_events(pod_uid=pod_uid)
        return {"count": len(events), "events": events}

    @app.post("/api/v1/admin/reports/reset", response_model=ResetResult, tags=["admin"])
    def reset_reports(
        namespace: str | None = Query(None),
        job_name: str | None = Query(None),
    ) -> ResetResult:
        """清空暂存摘要（演示/自测用；默认开启，生产可设 ADMIN_RESET_ENABLED=0）。"""
        if not settings.admin_reset_enabled:
            raise HTTPException(status_code=403, detail="admin reset is disabled")
        counts = store.reset(namespace=namespace, job_name=job_name)
        return ResetResult(reset=True, **counts)

    def _verify(namespace: str, job_name: str) -> tuple[dict[str, Any], int]:
        result, status = run_verification(
            store,
            k8s,
            namespace,
            job_name,
            k8s_endpoint=settings.k8s_api_base,
        )
        if status == 404:
            raise HTTPException(status_code=404, detail=result)
        return result, status

    @app.get("/api/v1/jobs/{namespace}/{job_name}/verification", tags=["verify"])
    def verify_job(namespace: str, job_name: str) -> dict[str, Any]:
        result, _ = _verify(namespace, job_name)
        # 待核实/不齐/冲突均为正常业务结论，统一 200，由 body.verification_status 表达。
        return result

    @app.post("/api/v1/verify", tags=["verify"])
    def verify_body(req: VerifyRequest) -> dict[str, Any]:
        result, _ = _verify(req.namespace, req.job_name)
        return result

    @app.get("/api/v1/jobs/{namespace}/{job_name}/reports", tags=["reports"])
    def job_reports(namespace: str, job_name: str) -> dict[str, Any]:
        rows = store.list_reports(namespace=namespace, job_name=job_name)
        return {"namespace": namespace, "job_name": job_name, "count": len(rows), "reports": rows}

    # ------------------------------------------------------------------ #
    # 并行名额交接（emergency parallelism handover）
    # ------------------------------------------------------------------ #

    @app.post("/api/v1/admin/handovers/reset", tags=["admin"])
    def reset_handovers() -> dict[str, int]:
        """清空全部交接单/批次/事件/锁（演示/自测用；受 ADMIN_RESET_ENABLED 控制）。"""
        if not settings.admin_reset_enabled:
            raise HTTPException(status_code=403, detail="admin reset is disabled")
        return handover_store.reset_all()

    @app.post("/api/v1/handovers", tags=["handover"], summary="创建交接；同号同参数续办")
    @app.post("/api/v1/handover", tags=["handover"], include_in_schema=False)
    def create_handover(req: HandoverCreateIn) -> dict[str, Any]:
        """提交操作号、名额数与源/目标 Indexed Job 的 ns/name/UID。

        - 新单：实时预检两边运行态与 UID、计算占用、登记 Job 互斥锁并立即推进首批；
        - 同操作号 + 同参数：幂等续办（对账未决批次并推进一批），已转名额不重复计数；
        - 同操作号 + 不同参数：409 operation_id_param_mismatch。

        正常业务结论（进行中 / 待确认 / 完成 / 停止）统一在 HTTP 200 的 body.status
        中表达；请求级冲突（参数非法、Job 锁定、UID 不符、名额超限）返回 4xx。
        """
        try:
            snapshot = create_or_resume(handover_store, k8s, req)
        except HandoverHTTPError as exc:
            _raise_handover_error(exc)
        logger.info(
            "handover create/resume op=%s amount=%s status=%s transferred=%s",
            req.operation_id, req.amount, snapshot.get("status"), snapshot.get("transferred"),
        )
        return snapshot

    @app.get("/api/v1/handovers", tags=["handover"], summary="列出交接单")
    def list_handovers() -> dict[str, Any]:
        rows = handover_store.list_all()
        items = [build_snapshot(handover_store, h) for h in rows]
        return {"count": len(items), "handovers": items}

    @app.get("/api/v1/handovers/{operation_id}", tags=["handover"], summary="查询交接状态（已转/待转）")
    @app.get("/api/v1/handover/{operation_id}", tags=["handover"], include_in_schema=False)
    def handover_status(operation_id: str) -> dict[str, Any]:
        try:
            return get_snapshot(handover_store, operation_id)
        except HandoverHTTPError as exc:
            _raise_handover_error(exc)

    def _advance(operation_id: str, body: HandoverAdvanceIn | None) -> dict[str, Any]:
        slots = body.slots if body is not None else None
        try:
            snapshot = advance_handover(handover_store, k8s, operation_id, slots=slots)
        except HandoverHTTPError as exc:
            _raise_handover_error(exc)
        logger.info(
            "handover advance op=%s slots=%s status=%s transferred=%s pending=%s",
            operation_id, slots, snapshot.get("status"),
            snapshot.get("transferred"), snapshot.get("pending"),
        )
        return snapshot

    @app.post("/api/v1/handovers/{operation_id}/advance", tags=["handover"], summary="推进下一批（含超时对账）")
    @app.post("/api/v1/handovers/{operation_id}/resume", tags=["handover"], include_in_schema=False)
    @app.post("/api/v1/handovers/{operation_id}/confirm", tags=["handover"], include_in_schema=False)
    @app.post("/api/v1/handovers/{operation_id}", tags=["handover"], include_in_schema=False)
    def advance_handover_route(
        operation_id: str,
        body: HandoverAdvanceIn | None = Body(default=None),
    ) -> dict[str, Any]:
        """推进一批：先对账 ``awaiting_confirmation`` 的未决写入，再执行新批次。

        body 可选 ``{"slots": 1}``（或 ``batch_size``）；省略用交接单默认批次，
        再省略则转完剩余名额。
        """
        return _advance(operation_id, body)

    # 单数前缀的 advance 别名，便于不同调用方习惯。
    @app.post("/api/v1/handover/{operation_id}/advance", tags=["handover"], include_in_schema=False)
    @app.post("/api/v1/handover/{operation_id}/resume", tags=["handover"], include_in_schema=False)
    def advance_handover_alias(
        operation_id: str,
        body: HandoverAdvanceIn | None = Body(default=None),
    ) -> dict[str, Any]:
        return _advance(operation_id, body)

    return app


app = create_app()
