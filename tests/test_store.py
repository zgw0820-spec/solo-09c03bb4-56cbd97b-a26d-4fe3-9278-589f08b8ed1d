"""SQLite 暂存层测试：接收、upsert、事件留痕、过滤与重置。"""

from __future__ import annotations

from app.db import ReportStore
from app.models import PodSummaryReportIn


def _report(pod_uid: str = "p0", index: int = 0, digest: str = "sha256:aaa") -> PodSummaryReportIn:
    return PodSummaryReportIn(
        namespace="ns", job_name="j", job_uid="job-1",
        pod_name=f"pod-{pod_uid}", pod_uid=pod_uid, index=index,
        summary_digest=digest, summary={"rows": 1},
    )


def test_add_and_list(tmp_path):
    store = ReportStore(str(tmp_path / "t.db"))
    store.init_schema()
    stored = store.add_report(_report())
    assert stored["event_id"] == 1
    assert stored["event_count"] == 1
    assert stored["summary"] == {"rows": 1}
    rows = store.list_reports(namespace="ns", job_name="j")
    assert len(rows) == 1 and rows[0]["pod_uid"] == "p0"


def test_repeat_report_upserts_latest_and_keeps_events(tmp_path):
    store = ReportStore(str(tmp_path / "t.db"))
    store.init_schema()
    store.add_report(_report(digest="sha256:first"))
    second = store.add_report(_report(digest="sha256:corrected"))
    assert second["summary_digest"] == "sha256:corrected"
    assert second["event_count"] == 2
    rows = store.list_reports()
    assert len(rows) == 1  # 当前态按 (ns, job_uid, pod_uid) 唯一
    assert rows[0]["summary_digest"] == "sha256:corrected"
    events = store.list_events(pod_uid="p0")
    assert [e["summary_digest"] for e in events] == ["sha256:aaa" if False else "sha256:first", "sha256:corrected"]


def test_filter_and_reset(tmp_path):
    store = ReportStore(str(tmp_path / "t.db"))
    store.init_schema()
    store.add_report(_report(pod_uid="p0", index=0))
    store.add_report(_report(pod_uid="p1", index=1))
    assert store.count_reports() == 2
    assert len(store.list_reports(job_name="other")) == 0
    result = store.reset(namespace="ns", job_name="j")
    assert result["deleted_reports"] == 2 and result["deleted_events"] == 2
    assert store.count_reports() == 0


def test_persistence_across_connections(tmp_path):
    db = tmp_path / "persist.db"
    s1 = ReportStore(str(db)); s1.init_schema()
    s1.add_report(_report())
    s2 = ReportStore(str(db))
    assert len(s2.list_reports()) == 1
