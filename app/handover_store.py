"""并行名额交接的 SQLite 持久化层。

四张表：

- ``handovers``          交接单当前态（操作号主键、业务参数指纹、已转/待转计数、
                          源/目标上限与占用快照、状态机）；
- ``handover_steps``      分批记录：每一批的名额数、两条写入腿（源降限/目标提额）
                          的状态与前后值；超时报错的批次停留 ``uncertain``，
                          续办时按集群实况对账，确认后只计数一次；
- ``handover_events``    交接审计事件（创建/计划/写入/待确认/确认/停止/完成）；
- ``handover_job_locks`` Job 级互斥锁：``(namespace, job_name)`` 主键，
  保证每个 Job 同一时间只能参加一笔交接（无论源还是目标）。交接进入
  completed/stopped 后释放锁。

数据库与 ``reports`` 暂存共用同一个 SQLite 文件（``DB_PATH``），表互不干扰；
重启进程后交接单、批次与计数全部可续。
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from typing import Any, Iterator

from .db import utc_now_iso

STATUS_IN_PROGRESS = "in_progress"
STATUS_AWAITING_CONFIRMATION = "awaiting_confirmation"
STATUS_COMPLETED = "completed"
STATUS_STOPPED = "stopped"

STEP_OPEN = "open"
STEP_UNCERTAIN = "uncertain"
STEP_COMMITTED = "committed"
STEP_ABORTED = "aborted"

ACTIVE_STATUSES = (STATUS_IN_PROGRESS, STATUS_AWAITING_CONFIRMATION)


class HandoverLockConflict(RuntimeError):
    """目标 Job 已被另一笔活动交接锁定。"""


class HandoverStoreError(RuntimeError):
    pass


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS handovers (
    operation_id TEXT PRIMARY KEY,
    amount INTEGER NOT NULL,
    batch_size INTEGER,
    params_fingerprint TEXT NOT NULL,
    source_namespace TEXT NOT NULL,
    source_name TEXT NOT NULL,
    source_uid TEXT NOT NULL,
    target_namespace TEXT NOT NULL,
    target_name TEXT NOT NULL,
    target_uid TEXT NOT NULL,
    status TEXT NOT NULL,
    transferred INTEGER NOT NULL DEFAULT 0,
    source_original_parallelism INTEGER NOT NULL,
    target_original_parallelism INTEGER NOT NULL,
    source_current_parallelism INTEGER,
    target_current_parallelism INTEGER,
    source_occupancy_json TEXT,
    target_occupancy_json TEXT,
    stop_reason TEXT,
    stop_detail TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    completed_at TEXT
);

CREATE TABLE IF NOT EXISTS handover_steps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    operation_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    slots INTEGER NOT NULL,
    status TEXT NOT NULL,
    source_leg_json TEXT,
    target_leg_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    confirmed_at TEXT,
    UNIQUE(operation_id, seq)
);

CREATE TABLE IF NOT EXISTS handover_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    operation_id TEXT NOT NULL,
    seq INTEGER,
    kind TEXT NOT NULL,
    message TEXT NOT NULL,
    detail_json TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS handover_job_locks (
    namespace TEXT NOT NULL,
    job_name TEXT NOT NULL,
    job_uid TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    role TEXT NOT NULL,
    locked_at TEXT NOT NULL,
    PRIMARY KEY (namespace, job_name)
);

CREATE INDEX IF NOT EXISTS idx_handover_steps_op ON handover_steps(operation_id, seq);
CREATE INDEX IF NOT EXISTS idx_handover_events_op ON handover_events(operation_id, id);
CREATE INDEX IF NOT EXISTS idx_handover_status ON handovers(status);
"""

_HANDOVER_COLUMNS = [
    "operation_id", "amount", "batch_size", "params_fingerprint",
    "source_namespace", "source_name", "source_uid",
    "target_namespace", "target_name", "target_uid",
    "status", "transferred",
    "source_original_parallelism", "target_original_parallelism",
    "source_current_parallelism", "target_current_parallelism",
    "source_occupancy_json", "target_occupancy_json",
    "stop_reason", "stop_detail", "last_error",
    "created_at", "updated_at", "completed_at",
]

_STEP_COLUMNS = [
    "id", "operation_id", "seq", "slots", "status",
    "source_leg_json", "target_leg_json", "created_at", "updated_at", "confirmed_at",
]


def _loads(value: Any, default: Any = None) -> Any:
    if value is None:
        return default
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return default


def handover_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["source_occupancy"] = _loads(data.pop("source_occupancy_json", None))
    data["target_occupancy"] = _loads(data.pop("target_occupancy_json", None))
    stop_detail = data.get("stop_detail")
    if isinstance(stop_detail, str):
        parsed = _loads(stop_detail)
        # 新版写入结构化 JSON；旧/异常文本保留为 {"message": ...}
        data["stop_detail"] = parsed if isinstance(parsed, dict) else {"message": stop_detail}
    return data


def step_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["source_leg"] = _loads(data.pop("source_leg_json", None), default={"state": "pending"})
    data["target_leg"] = _loads(data.pop("target_leg_json", None), default={"state": "pending"})
    return data


class HandoverStore:
    def __init__(self, db_path: str):
        self.db_path = db_path
        if db_path != ":memory:":
            from pathlib import Path

            Path(db_path).parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def connect(self, *, immediate: bool = False) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        try:
            if immediate:
                conn.execute("BEGIN IMMEDIATE")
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

    # ------------------------------------------------------------------ #
    # handover 单
    # ------------------------------------------------------------------ #

    def get(self, operation_id: str) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                f"SELECT {', '.join(_HANDOVER_COLUMNS)} FROM handovers WHERE operation_id = ?",
                (operation_id,),
            ).fetchone()
        return handover_row_to_dict(row) if row else None

    def list_all(self, *, limit: int = 200) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                f"SELECT {', '.join(_HANDOVER_COLUMNS)} FROM handovers ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [handover_row_to_dict(r) for r in rows]

    def find_lock(self, namespace: str, job_name: str) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT namespace, job_name, job_uid, operation_id, role, locked_at "
                "FROM handover_job_locks WHERE namespace = ? AND job_name = ?",
                (namespace, job_name),
            ).fetchone()
        return dict(row) if row else None

    def create_handover(self, h: dict[str, Any]) -> dict[str, Any]:
        """插入交接单并登记两把 Job 锁；锁冲突抛 HandoverLockConflict。

        整个插入在 ``BEGIN IMMEDIATE`` 事务内完成，两个并发创建只有一个能拿到
        同一 Job 的锁（SQLite 主键 + 立即写锁）。
        """
        now = utc_now_iso()
        try:
            with self.connect(immediate=True) as conn:
                conn.execute(
                    """
                    INSERT INTO handovers (
                        operation_id, amount, batch_size, params_fingerprint,
                        source_namespace, source_name, source_uid,
                        target_namespace, target_name, target_uid,
                        status, transferred,
                        source_original_parallelism, target_original_parallelism,
                        source_current_parallelism, target_current_parallelism,
                        source_occupancy_json, target_occupancy_json,
                        stop_reason, stop_detail, last_error,
                        created_at, updated_at, completed_at
                    ) VALUES (
                        :operation_id, :amount, :batch_size, :params_fingerprint,
                        :source_namespace, :source_name, :source_uid,
                        :target_namespace, :target_name, :target_uid,
                        :status, :transferred,
                        :source_original_parallelism, :target_original_parallelism,
                        :source_current_parallelism, :target_current_parallelism,
                        :source_occupancy_json, :target_occupancy_json,
                        :stop_reason, :stop_detail, :last_error,
                        :created_at, :updated_at, :completed_at
                    )
                    """,
                    {
                        "operation_id": h["operation_id"],
                        "amount": h["amount"],
                        "batch_size": h.get("batch_size"),
                        "params_fingerprint": h["params_fingerprint"],
                        "source_namespace": h["source_namespace"],
                        "source_name": h["source_name"],
                        "source_uid": h["source_uid"],
                        "target_namespace": h["target_namespace"],
                        "target_name": h["target_name"],
                        "target_uid": h["target_uid"],
                        "status": h.get("status", STATUS_IN_PROGRESS),
                        "transferred": h.get("transferred", 0),
                        "source_original_parallelism": h["source_original_parallelism"],
                        "target_original_parallelism": h["target_original_parallelism"],
                        "source_current_parallelism": h.get("source_current_parallelism"),
                        "target_current_parallelism": h.get("target_current_parallelism"),
                        "source_occupancy_json": h.get("source_occupancy_json"),
                        "target_occupancy_json": h.get("target_occupancy_json"),
                        "stop_reason": None,
                        "stop_detail": None,
                        "last_error": None,
                        "created_at": now,
                        "updated_at": now,
                        "completed_at": None,
                    },
                )
                for role, ns, name, uid in (
                    ("source", h["source_namespace"], h["source_name"], h["source_uid"]),
                    ("target", h["target_namespace"], h["target_name"], h["target_uid"]),
                ):
                    conn.execute(
                        """
                        INSERT INTO handover_job_locks (namespace, job_name, job_uid, operation_id, role, locked_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (ns, name, uid, h["operation_id"], role, now),
                    )
        except sqlite3.IntegrityError as exc:
            raise HandoverLockConflict(
                f"Job 锁冲突：{h['operation_id']} 涉及的源/目标 Job 已有活动交接"
            ) from exc
        row = self.get(h["operation_id"])
        assert row is not None
        return row

    def update_fields(self, operation_id: str, **fields: Any) -> dict[str, Any] | None:
        if not fields:
            return self.get(operation_id)
        fields["updated_at"] = utc_now_iso()
        assignments = ", ".join(f"{k} = ?" for k in fields)
        params = list(fields.values()) + [operation_id]
        with self.connect() as conn:
            conn.execute(f"UPDATE handovers SET {assignments} WHERE operation_id = ?", params)
        return self.get(operation_id)

    def release_locks(self, operation_id: str) -> None:
        with self.connect() as conn:
            conn.execute("DELETE FROM handover_job_locks WHERE operation_id = ?", (operation_id,))

    # ------------------------------------------------------------------ #
    # 批次步骤
    # ------------------------------------------------------------------ #

    def next_seq(self, operation_id: str) -> int:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM handover_steps WHERE operation_id = ?",
                (operation_id,),
            ).fetchone()
        return int(row["next_seq"])

    def add_step(
        self,
        operation_id: str,
        *,
        seq: int,
        slots: int,
        source_leg: dict[str, Any] | None = None,
        target_leg: dict[str, Any] | None = None,
        status: str = STEP_OPEN,
    ) -> dict[str, Any]:
        now = utc_now_iso()
        with self.connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO handover_steps (
                    operation_id, seq, slots, status,
                    source_leg_json, target_leg_json, created_at, updated_at, confirmed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL)
                """,
                (
                    operation_id,
                    seq,
                    slots,
                    status,
                    json.dumps(source_leg or {"state": "pending"}, ensure_ascii=False),
                    json.dumps(target_leg or {"state": "pending"}, ensure_ascii=False),
                    now,
                    now,
                ),
            )
            step_id = int(cur.lastrowid)
            row = conn.execute(
                f"SELECT {', '.join(_STEP_COLUMNS)} FROM handover_steps WHERE id = ?", (step_id,)
            ).fetchone()
        return step_row_to_dict(row)

    def get_step(self, step_id: int) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                f"SELECT {', '.join(_STEP_COLUMNS)} FROM handover_steps WHERE id = ?", (step_id,)
            ).fetchone()
        return step_row_to_dict(row) if row else None

    def get_open_step(self, operation_id: str) -> dict[str, Any] | None:
        """返回最近一个尚未提交（open/uncertain）的批次；续办时优先对账它。"""
        with self.connect() as conn:
            row = conn.execute(
                f"SELECT {', '.join(_STEP_COLUMNS)} FROM handover_steps "
                "WHERE operation_id = ? AND status IN (?, ?) ORDER BY seq DESC LIMIT 1",
                (operation_id, STEP_OPEN, STEP_UNCERTAIN),
            ).fetchone()
        return step_row_to_dict(row) if row else None

    def list_steps(self, operation_id: str) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                f"SELECT {', '.join(_STEP_COLUMNS)} FROM handover_steps "
                "WHERE operation_id = ? ORDER BY seq",
                (operation_id,),
            ).fetchall()
        return [step_row_to_dict(r) for r in rows]

    def update_step_legs(
        self,
        step_id: int,
        *,
        status: str | None = None,
        source_leg: dict[str, Any] | None = None,
        target_leg: dict[str, Any] | None = None,
        confirmed: bool = False,
    ) -> dict[str, Any]:
        sets: list[str] = ["updated_at = ?"]
        params: list[Any] = [utc_now_iso()]
        if status is not None:
            sets.append("status = ?")
            params.append(status)
        if source_leg is not None:
            sets.append("source_leg_json = ?")
            params.append(json.dumps(source_leg, ensure_ascii=False))
        if target_leg is not None:
            sets.append("target_leg_json = ?")
            params.append(json.dumps(target_leg, ensure_ascii=False))
        if confirmed:
            sets.append("confirmed_at = ?")
            params.append(utc_now_iso())
        params.append(step_id)
        with self.connect() as conn:
            conn.execute(f"UPDATE handover_steps SET {', '.join(sets)} WHERE id = ?", params)
        step = self.get_step(step_id)
        assert step is not None
        return step

    def commit_step(
        self,
        *,
        operation_id: str,
        step_id: int,
        slots: int,
        source_leg: dict[str, Any],
        target_leg: dict[str, Any],
        source_current: int,
        target_current: int,
        source_occupancy: dict[str, Any] | None,
        target_occupancy: dict[str, Any] | None,
        final_status: str,
    ) -> bool:
        """原子提交一个批次：步骤置 committed + transferred 只加一次 + 状态收尾。

        若步骤已提交（重复/并发续办），返回 False 且不再累加计数，保证
        “已经转入的名额只算一次”。
        """
        now = utc_now_iso()
        with self.connect(immediate=True) as conn:
            row = conn.execute("SELECT status FROM handover_steps WHERE id = ?", (step_id,)).fetchone()
            if row is None:
                raise HandoverStoreError(f"handover step {step_id} 不存在")
            if row["status"] == STEP_COMMITTED:
                return False

            conn.execute(
                """
                UPDATE handover_steps
                   SET status = ?, source_leg_json = ?, target_leg_json = ?,
                       confirmed_at = ?, updated_at = ?
                 WHERE id = ?
                """,
                (
                    STEP_COMMITTED,
                    json.dumps(source_leg, ensure_ascii=False),
                    json.dumps(target_leg, ensure_ascii=False),
                    now,
                    now,
                    step_id,
                ),
            )
            if final_status == STATUS_COMPLETED:
                conn.execute(
                    """
                    UPDATE handovers
                       SET transferred = transferred + ?, status = ?,
                           source_current_parallelism = ?, target_current_parallelism = ?,
                           source_occupancy_json = ?, target_occupancy_json = ?,
                           last_error = NULL, completed_at = ?, updated_at = ?
                     WHERE operation_id = ?
                    """,
                    (
                        slots,
                        STATUS_COMPLETED,
                        source_current,
                        target_current,
                        json.dumps(source_occupancy, ensure_ascii=False) if source_occupancy else None,
                        json.dumps(target_occupancy, ensure_ascii=False) if target_occupancy else None,
                        now,
                        now,
                        operation_id,
                    ),
                )
                conn.execute(
                    "DELETE FROM handover_job_locks WHERE operation_id = ?", (operation_id,)
                )
            else:
                conn.execute(
                    """
                    UPDATE handovers
                       SET transferred = transferred + ?, status = ?,
                           source_current_parallelism = ?, target_current_parallelism = ?,
                           source_occupancy_json = ?, target_occupancy_json = ?,
                           last_error = NULL, updated_at = ?
                     WHERE operation_id = ?
                    """,
                    (
                        slots,
                        STATUS_IN_PROGRESS,
                        source_current,
                        target_current,
                        json.dumps(source_occupancy, ensure_ascii=False) if source_occupancy else None,
                        json.dumps(target_occupancy, ensure_ascii=False) if target_occupancy else None,
                        now,
                        operation_id,
                    ),
                )
            conn.execute(
                """
                INSERT INTO handover_events (operation_id, seq, kind, message, detail_json, created_at)
                VALUES (?, ?, 'batch_committed', ?, ?, ?)
                """,
                (
                    operation_id,
                    None,
                    f"第 {self._seq_of(conn, step_id)} 批 {slots} 个名额已确认转入（累计计数 +{slots}）",
                    json.dumps(
                        {"slots": slots, "source_parallelism": source_current,
                         "target_parallelism": target_current},
                        ensure_ascii=False,
                    ),
                    now,
                ),
            )
        return True

    @staticmethod
    def _seq_of(conn: sqlite3.Connection, step_id: int) -> int:
        row = conn.execute("SELECT seq FROM handover_steps WHERE id = ?", (step_id,)).fetchone()
        return int(row["seq"]) if row else 0

    def mark_uncertain(
        self,
        *,
        operation_id: str,
        step_id: int,
        source_leg: dict[str, Any],
        target_leg: dict[str, Any],
        error_message: str,
        source_current: int | None = None,
        target_current: int | None = None,
    ) -> None:
        """写入回包超时/传输失败：批次与交接单标为“待确认”，计数不变。"""
        now = utc_now_iso()
        with self.connect(immediate=True) as conn:
            conn.execute(
                "UPDATE handover_steps SET status = ?, source_leg_json = ?, target_leg_json = ?, updated_at = ? WHERE id = ?",
                (
                    STEP_UNCERTAIN,
                    json.dumps(source_leg, ensure_ascii=False),
                    json.dumps(target_leg, ensure_ascii=False),
                    now,
                    step_id,
                ),
            )
            sets = ["status = ?", "last_error = ?", "updated_at = ?"]
            params: list[Any] = [STATUS_AWAITING_CONFIRMATION, error_message, now]
            if source_current is not None:
                sets.append("source_current_parallelism = ?")
                params.append(source_current)
            if target_current is not None:
                sets.append("target_current_parallelism = ?")
                params.append(target_current)
            params.append(operation_id)
            conn.execute(f"UPDATE handovers SET {', '.join(sets)} WHERE operation_id = ?", params)
            conn.execute(
                """
                INSERT INTO handover_events (operation_id, seq, kind, message, detail_json, created_at)
                VALUES (?, NULL, 'write_uncertain', ?, ?, ?)
                """,
                (operation_id, f"写入回包结果未知，批次标记为待确认：{error_message}",
                 json.dumps({"step_id": step_id}, ensure_ascii=False), now),
            )

    def stop_handover(
        self,
        *,
        operation_id: str,
        reason: str,
        message: str,
        detail: dict[str, Any] | None = None,
        step_id: int | None = None,
    ) -> dict[str, Any]:
        """发现 Job 消失/换 UID/结束等硬性前置条件破坏：停止交接并释放锁。"""
        now = utc_now_iso()
        detail_json = json.dumps(detail or {}, ensure_ascii=False)
        with self.connect(immediate=True) as conn:
            if step_id is not None:
                conn.execute(
                    "UPDATE handover_steps SET status = ?, updated_at = ? WHERE id = ? "
                    "AND status IN (?, ?)",
                    (STEP_ABORTED, now, step_id, STEP_OPEN, STEP_UNCERTAIN),
                )
            conn.execute(
                """
                UPDATE handovers
                   SET status = ?, stop_reason = ?, stop_detail = ?,
                       last_error = ?, updated_at = ?
                 WHERE operation_id = ?
                """,
                (STATUS_STOPPED, reason, detail_json, message, now, operation_id),
            )
            conn.execute(
                "DELETE FROM handover_job_locks WHERE operation_id = ?", (operation_id,)
            )
            conn.execute(
                """
                INSERT INTO handover_events (operation_id, seq, kind, message, detail_json, created_at)
                VALUES (?, NULL, 'stopped', ?, ?, ?)
                """,
                (
                    operation_id,
                    f"交接停止：{reason} —— {message}",
                    json.dumps({"reason": reason, **(detail or {})}, ensure_ascii=False),
                    now,
                ),
            )
        h = self.get(operation_id)
        assert h is not None
        return h

    def append_event(
        self,
        operation_id: str,
        kind: str,
        message: str,
        *,
        seq: int | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO handover_events (operation_id, seq, kind, message, detail_json, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    operation_id,
                    seq,
                    kind,
                    message,
                    json.dumps(detail, ensure_ascii=False) if detail else None,
                    utc_now_iso(),
                ),
            )

    def list_events(self, operation_id: str, *, limit: int = 100) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT id, operation_id, seq, kind, message, detail_json AS detail, created_at "
                "FROM handover_events WHERE operation_id = ? ORDER BY id DESC LIMIT ?",
                (operation_id, limit),
            ).fetchall()
        events = []
        for r in rows:
            d = dict(r)
            d["detail"] = _loads(d.pop("detail"), default={})
            events.append(d)
        return list(reversed(events))

    def reset_all(self) -> dict[str, int]:
        """清空全部交接数据（演示/自测；受 ADMIN_RESET_ENABLED 开关控制）。"""
        with self.connect() as conn:
            deleted_events = conn.execute("DELETE FROM handover_events").rowcount
            deleted_steps = conn.execute("DELETE FROM handover_steps").rowcount
            deleted_locks = conn.execute("DELETE FROM handover_job_locks").rowcount
            deleted_handovers = conn.execute("DELETE FROM handovers").rowcount
        return {
            "deleted_handovers": int(deleted_handovers),
            "deleted_steps": int(deleted_steps),
            "deleted_events": int(deleted_events),
            "deleted_locks": int(deleted_locks),
        }
