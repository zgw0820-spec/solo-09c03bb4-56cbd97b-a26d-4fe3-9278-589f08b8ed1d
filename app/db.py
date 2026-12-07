"""SQLite 暂存层：上报事件追加留痕，当前摘要按 (namespace, job_uid, pod_uid) upsert。

核对只使用每个 Pod 的最新一条摘要；report_events 保留全部上报历史，
便于审计“同索引重试”过程中同一 Pod 的重复/修正上报。
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from .models import PodSummaryReportIn


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS report_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace TEXT NOT NULL,
    job_name TEXT NOT NULL,
    job_uid TEXT NOT NULL,
    pod_name TEXT NOT NULL,
    pod_uid TEXT NOT NULL,
    idx INTEGER NOT NULL,
    digest TEXT NOT NULL,
    summary_json TEXT,
    pod_reported_at TEXT,
    source TEXT,
    received_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS reports (
    namespace TEXT NOT NULL,
    job_name TEXT NOT NULL,
    job_uid TEXT NOT NULL,
    pod_name TEXT NOT NULL,
    pod_uid TEXT NOT NULL,
    idx INTEGER NOT NULL,
    digest TEXT NOT NULL,
    summary_json TEXT,
    pod_reported_at TEXT,
    source TEXT,
    first_received_at TEXT NOT NULL,
    last_received_at TEXT NOT NULL,
    event_count INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (namespace, job_uid, pod_uid)
);

CREATE INDEX IF NOT EXISTS idx_reports_job ON reports(namespace, job_name);
CREATE INDEX IF NOT EXISTS idx_events_job ON report_events(namespace, job_name);
"""


class ReportStore:
    def __init__(self, db_path: str):
        self.db_path = db_path
        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def init_schema(self) -> None:
        with self.connect() as conn:
            conn.executescript(SCHEMA_SQL)

    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        data = dict(row)
        if data.get("summary_json"):
            try:
                data["summary"] = json.loads(data.pop("summary_json"))
            except json.JSONDecodeError:
                data["summary"] = None
        else:
            data.pop("summary_json", None)
        return data

    def add_report(self, report: PodSummaryReportIn) -> dict[str, Any]:
        """接收并暂存一条摘要；返回当前暂存记录（含 event_id）。"""
        received_at = utc_now_iso()
        pod_reported_at = report.reported_at.isoformat() if report.reported_at else None
        summary_json = json.dumps(report.summary, ensure_ascii=False) if report.summary is not None else None

        with self.connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO report_events (
                    namespace, job_name, job_uid, pod_name, pod_uid, idx,
                    digest, summary_json, pod_reported_at, source, received_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report.namespace,
                    report.job_name,
                    report.job_uid,
                    report.pod_name,
                    report.pod_uid,
                    report.index,
                    report.summary_digest,
                    summary_json,
                    pod_reported_at,
                    report.source,
                    received_at,
                ),
            )
            event_id = int(cur.lastrowid)

            conn.execute(
                """
                INSERT INTO reports (
                    namespace, job_name, job_uid, pod_name, pod_uid, idx,
                    digest, summary_json, pod_reported_at, source,
                    first_received_at, last_received_at, event_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                ON CONFLICT(namespace, job_uid, pod_uid) DO UPDATE SET
                    job_name = excluded.job_name,
                    pod_name = excluded.pod_name,
                    idx = excluded.idx,
                    digest = excluded.digest,
                    summary_json = excluded.summary_json,
                    pod_reported_at = excluded.pod_reported_at,
                    source = excluded.source,
                    last_received_at = excluded.last_received_at,
                    event_count = reports.event_count + 1
                """,
                (
                    report.namespace,
                    report.job_name,
                    report.job_uid,
                    report.pod_name,
                    report.pod_uid,
                    report.index,
                    report.summary_digest,
                    summary_json,
                    pod_reported_at,
                    report.source,
                    received_at,
                    received_at,
                ),
            )

            row = conn.execute(
                """
                SELECT namespace, job_name, job_uid, pod_name, pod_uid, idx AS "index",
                       digest AS summary_digest, summary_json, pod_reported_at, source,
                       first_received_at, last_received_at, event_count
                FROM reports
                WHERE namespace = ? AND job_uid = ? AND pod_uid = ?
                """,
                (report.namespace, report.job_uid, report.pod_uid),
            ).fetchone()

        stored = self._row_to_dict(row)
        stored["event_id"] = event_id
        stored["staged"] = True
        return stored

    def list_reports(
        self,
        namespace: str | None = None,
        job_name: str | None = None,
        pod_uid: str | None = None,
    ) -> list[dict[str, Any]]:
        sql = """
            SELECT namespace, job_name, job_uid, pod_name, pod_uid, idx AS "index",
                   digest AS summary_digest, summary_json, pod_reported_at, source,
                   first_received_at, last_received_at, event_count
            FROM reports
            WHERE 1 = 1
        """
        params: list[Any] = []
        if namespace:
            sql += " AND namespace = ?"
            params.append(namespace)
        if job_name:
            sql += " AND job_name = ?"
            params.append(job_name)
        if pod_uid:
            sql += " AND pod_uid = ?"
            params.append(pod_uid)
        sql += " ORDER BY namespace, job_name, idx, pod_name"
        with self.connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def list_events(self, pod_uid: str | None = None) -> list[dict[str, Any]]:
        sql = """
            SELECT id AS event_id, namespace, job_name, job_uid, pod_name, pod_uid,
                   idx AS "index", digest AS summary_digest, summary_json,
                   pod_reported_at, source, received_at
            FROM report_events WHERE 1 = 1
        """
        params: list[Any] = []
        if pod_uid:
            sql += " AND pod_uid = ?"
            params.append(pod_uid)
        sql += " ORDER BY id"
        with self.connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def reset(self, namespace: str | None = None, job_name: str | None = None) -> dict[str, int]:
        """清空暂存（演示/测试用）。返回删除条数。"""
        where = ""
        params: list[Any] = []
        if namespace:
            where += " WHERE namespace = ?"
            params.append(namespace)
            if job_name:
                where += " AND job_name = ?"
                params.append(job_name)
        elif job_name:
            where += " WHERE job_name = ?"
            params.append(job_name)

        with self.connect() as conn:
            if where:
                deleted_events = conn.execute(f"DELETE FROM report_events{where}", params).rowcount
                deleted_reports = conn.execute(f"DELETE FROM reports{where}", params).rowcount
            else:
                deleted_events = conn.execute("DELETE FROM report_events").rowcount
                deleted_reports = conn.execute("DELETE FROM reports").rowcount
        return {"deleted_events": int(deleted_events), "deleted_reports": int(deleted_reports)}

    def count_reports(self) -> int:
        with self.connect() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM reports").fetchone()[0])
