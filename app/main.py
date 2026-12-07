"""FastAPI 入口：Pod 摘要接收/暂存、分片核对、暂存查询与演示重置。"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

from .config import Settings, get_settings
from .db import ReportStore
from .k8s_client import K8sClient
from .models import PodSummaryReportIn, ResetResult, VerifyRequest
from .service import run_verification

logger = logging.getLogger("shard_verify")


def create_app(
    settings: Settings | None = None,
    *,
    store: ReportStore | None = None,
    k8s: K8sClient | None = None,
) -> FastAPI:
    settings = settings or get_settings()
    store = store or ReportStore(settings.db_path)
    store.init_schema()
    own_k8s = k8s is None
    k8s = k8s or K8sClient(
        settings.k8s_api_base,
        timeout=settings.k8s_timeout_seconds,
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
        version="1.0.0",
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
    app.state.k8s = k8s

    @app.get("/healthz", tags=["meta"])
    def healthz() -> dict[str, Any]:
        return {"status": "ok", "service": "shard-verify", "version": app.version}

    @app.get("/api/v1/meta", tags=["meta"])
    def meta() -> dict[str, Any]:
        return {
            "service": "shard-verify",
            "demo_mode": settings.demo_mode,
            "k8s_api_base": settings.k8s_api_base,
            "admin_reset_enabled": settings.admin_reset_enabled,
            "rules": [
                "expected indices = 0..spec.completions-1 for Indexed Job",
                "only Succeeded pods with matching pod UID, Job owner UID and index count",
                "every expected index needs >=1 successful pod even if Job is Complete",
                "all successful pods at one index must report and share one digest",
                "control-plane unreachable => pending_verification while reports keep being accepted",
            ],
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

    return app


app = create_app()
