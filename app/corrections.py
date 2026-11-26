"""Deployment status corrections and the compact verification index.

Corrections are addressed by deployment record id and are committed in their
own short-lived transaction.  A committed correction that really changes the
status bumps the verification clock and updates every summary key covering
that deployment's date (plus the global invalidation marker) in the *same*
transaction, so a verifier always sees one consistent committed state.

Corrections deliberately:

* never touch the batch store / batch lock / PREPARE budget;
* never walk batch history;
* treat a same-value submission as a committed no-op (no clock bump);
* treat an aborted ("rollback") submission as nothing at all (no effect);
* do not read or write the two report connections.

A rollback is expressed with ``commit=false`` (aliases ``rollback``/``abort``):
the update is executed and then rolled back, the ledger keeps an
``committed=false`` audit row, and no clock/index state changes.
"""
from __future__ import annotations

import datetime as dt
import json
import threading
from dataclasses import dataclass
from typing import Any

import psycopg

from .verification import (
    AGG_PREFIX,
    INDEX_BASE,
    MARKER_KEY,
    aggregate_key,
    day_index,
    day_keys,
)

_ADVISORY_LOCK_KEY = 815_2026

SCHEMA_SQL = (
    """
    CREATE TABLE IF NOT EXISTS verify_clock (
        id    INTEGER PRIMARY KEY,
        seq   BIGINT NOT NULL
    )
    """,
    """
    INSERT INTO verify_clock (id, seq) VALUES (1, 0)
    ON CONFLICT (id) DO NOTHING
    """,
    """
    CREATE TABLE IF NOT EXISTS verify_index (
        key           TEXT PRIMARY KEY,
        max_seq       BIGINT NOT NULL DEFAULT 0,
        changed_count BIGINT NOT NULL DEFAULT 0,
        payload       JSONB NOT NULL DEFAULT '{}'::jsonb,
        updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS deployment_status_corrections (
        correction_id BIGSERIAL PRIMARY KEY,
        deployment_id INTEGER NOT NULL,
        old_status    TEXT NOT NULL,
        new_status    TEXT NOT NULL,
        committed     BOOLEAN NOT NULL,
        effective     BOOLEAN NOT NULL,
        seq           BIGINT,
        note          TEXT,
        created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
)


class CorrectionNotFound(LookupError):
    code = "deployment_not_found"


class CorrectionUnavailable(RuntimeError):
    code = "deployments_unavailable"


class CorrectionBusy(RuntimeError):
    code = "correction_busy"


class _AbortCorrection(Exception):
    """Raised inside the transaction to force a real rollback."""


@dataclass(frozen=True)
class Correction:
    correction_id: int
    deployment_id: int
    old_status: str
    new_status: str
    committed: bool
    effective: bool
    seq: int | None
    clock_seq: int
    note: str | None
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "correction_id": self.correction_id,
            "deployment_id": self.deployment_id,
            "old_status": self.old_status,
            "new_status": self.new_status,
            "committed": self.committed,
            "effective": self.effective,
            "seq": self.seq,
            "clock_seq": self.clock_seq,
            "note": self.note,
            "created_at": self.created_at,
            "same_value": self.committed and not self.effective,
            "refetch_triggered": self.committed and self.effective,
        }


def ensure_verification_schema(conn: psycopg.Connection) -> None:
    for statement in SCHEMA_SQL:
        conn.execute(statement)


def init_verification(conn: psycopg.Connection) -> int:
    """Idempotent startup hook: ensure schema and build the index once.

    Returns the number of verification-index keys present afterwards.
    """
    conn.execute("SET lock_timeout = '10s'")
    ensure_verification_schema(conn)
    row = conn.execute("SELECT count(*) FROM verify_index").fetchone()
    if row and int(row[0]) > 0:
        return int(row[0])
    exists = conn.execute(
        "SELECT to_regclass('deployments') IS NOT NULL"
    ).fetchone()
    if not exists or not exists[0]:
        return 0
    rebuild_verification_index(conn)
    row = conn.execute("SELECT count(*) FROM verify_index").fetchone()
    return int(row[0]) if row else 0


def read_clock(conn: psycopg.Connection) -> int:
    row = conn.execute("SELECT seq FROM verify_clock WHERE id = 1").fetchone()
    return int(row[0]) if row else 0


def _status_counts(payload: Any) -> dict[str, int]:
    if not isinstance(payload, dict):
        return {}
    raw = payload.get("status_counts")
    if not isinstance(raw, dict):
        return {}
    out: dict[str, int] = {}
    for key, value in raw.items():
        try:
            count = int(value)
        except (TypeError, ValueError):
            continue
        if count > 0:
            out[str(key)] = count
    return out


def rebuild_verification_index(conn: psycopg.Connection) -> int:
    """Rebuild all summary keys from the deployment table (startup only)."""
    seq = read_clock(conn)
    now = dt.datetime.now(dt.timezone.utc)

    leaf_counts: dict[int, dict[str, int]] = {}
    for status, deployed_at in conn.execute(
        "SELECT status, deployed_at FROM deployments"
    ).fetchall():
        day = day_index(deployed_at)
        if day is None:
            continue
        counts = leaf_counts.setdefault(day, {})
        counts[str(status)] = counts.get(str(status), 0) + 1

    # level -> node position -> counts.  Node positions follow the same
    # segment-tree numbering as ``range_keys``: a day's leaf is
    # ``INDEX_BASE + day`` and each parent is ``child // 2``.
    levels: list[dict[int, dict[str, int]]] = [{} for _ in range(10)]
    for day, counts in leaf_counts.items():
        levels[0][INDEX_BASE + day] = dict(counts)
    for level in range(1, 10):
        below = levels[level - 1]
        current = levels[level]
        for position in set(below):
            parent = position // 2
            bucket = current.setdefault(parent, {})
            for status, count in below[position].items():
                bucket[status] = bucket.get(status, 0) + count

    rows: list[tuple[str, int, int, str, dt.datetime]] = []
    total = 0
    for level, buckets in enumerate(levels):
        for position, counts in buckets.items():
            key = aggregate_key(level, position)
            payload = json.dumps({"status_counts": counts, "level": level})
            rows.append((key, seq, 0, payload, now))
            total += sum(counts.values())
    marker_payload = json.dumps({"scope": "global"})
    rows.append((MARKER_KEY, seq, 0, marker_payload, now))

    with conn.transaction():
        conn.execute("DELETE FROM verify_index")
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO verify_index (key, max_seq, changed_count, payload, updated_at) "
                "VALUES (%s, %s, %s, %s::jsonb, %s)",
                rows,
            )
    return total


class CorrectionStore:
    """Per-call short-lived admin connections (never the two report slots)."""

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self._lock = threading.Lock()

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn, autocommit=False, connect_timeout=5)

    def _require_tables(self, conn: psycopg.Connection) -> None:
        row = conn.execute(
            "SELECT to_regclass('deployments') IS NOT NULL, "
            "to_regclass('deployment_status_corrections') IS NOT NULL, "
            "to_regclass('verify_clock') IS NOT NULL, "
            "to_regclass('verify_index') IS NOT NULL"
        ).fetchone()
        if not row or not all(row):
            raise CorrectionUnavailable(
                "部署记录或核验表尚未初始化；请确认服务已完成启动初始化"
                "（SEED_DEPLOYMENTS=1）。"
            )

    # ---- read side ----------------------------------------------------
    def list_corrections(
        self, *, deployment_id: int | None = None, limit: int = 50
    ) -> list[dict[str, Any]]:
        sql = (
            "SELECT correction_id, deployment_id, old_status, new_status, "
            "committed, effective, seq, note, created_at "
            "FROM deployment_status_corrections"
        )
        params: list[Any] = []
        if deployment_id is not None:
            sql += " WHERE deployment_id = %s"
            params.append(deployment_id)
        sql += " ORDER BY correction_id DESC LIMIT %s"
        params.append(limit)
        with self._connect() as conn:
            self._require_tables(conn)
            rows = conn.execute(sql, params).fetchall()
        return [_ledger_row(row) for row in rows]

    # ---- write side ---------------------------------------------------
    def correct(
        self,
        deployment_id: int,
        new_status: str,
        *,
        commit: bool = True,
        note: str | None = None,
    ) -> dict[str, Any]:
        new_status = (new_status or "").strip()
        if not new_status:
            raise ValueError("status 不能为空。")
        if len(new_status) > 64:
            raise ValueError("status 最长 64 字符。")

        with self._lock:
            return self._correct_locked(
                deployment_id, new_status, commit=commit, note=note
            )

    def _correct_locked(
        self,
        deployment_id: int,
        new_status: str,
        *,
        commit: bool,
        note: str | None,
    ) -> dict[str, Any]:
        conn = self._connect()
        aborted: dict[str, Any] | None = None
        try:
            try:
                with conn.transaction():
                    self._require_tables(conn)
                    conn.execute(
                        "SELECT pg_advisory_xact_lock(%s)", (_ADVISORY_LOCK_KEY,)
                    )
                    row = conn.execute(
                        "SELECT status, deployed_at FROM deployments "
                        "WHERE id = %s FOR UPDATE",
                        (deployment_id,),
                    ).fetchone()
                    if row is None:
                        raise CorrectionNotFound(
                            f"部署记录 {deployment_id} 不存在。"
                        )
                    old_status, deployed_at = str(row[0]), row[1]

                    if not commit:
                        # Really execute then roll the whole transaction back.
                        conn.execute(
                            "UPDATE deployments SET status = %s WHERE id = %s",
                            (new_status, deployment_id),
                        )
                        aborted = {
                            "deployment_id": deployment_id,
                            "old_status": old_status,
                            "new_status": new_status,
                            "clock_seq": read_clock(conn),
                        }
                        raise _AbortCorrection()

                    if new_status == old_status:
                        correction_id, created_at, seq = self._record_ledger(
                            conn,
                            deployment_id=deployment_id,
                            old_status=old_status,
                            new_status=new_status,
                            committed=True,
                            effective=False,
                            seq=None,
                            note=note,
                        )
                        clock_seq = read_clock(conn)
                        return _correction_dict(
                            correction_id, deployment_id, old_status, new_status,
                            committed=True, effective=False, seq=seq,
                            clock_seq=clock_seq, note=note, created_at=created_at,
                        )

                    conn.execute(
                        "UPDATE deployments SET status = %s WHERE id = %s",
                        (new_status, deployment_id),
                    )
                    seq_row = conn.execute(
                        "UPDATE verify_clock SET seq = seq + 1 WHERE id = 1 "
                        "RETURNING seq"
                    ).fetchone()
                    seq = int(seq_row[0])
                    self._apply_index_change(
                        conn,
                        deployed_at=deployed_at,
                        old_status=old_status,
                        new_status=new_status,
                        seq=seq,
                    )
                    correction_id, created_at, _ = self._record_ledger(
                        conn,
                        deployment_id=deployment_id,
                        old_status=old_status,
                        new_status=new_status,
                        committed=True,
                        effective=True,
                        seq=seq,
                        note=note,
                    )
                    return _correction_dict(
                        correction_id, deployment_id, old_status, new_status,
                        committed=True, effective=True, seq=seq,
                        clock_seq=seq, note=note, created_at=created_at,
                    )
            except _AbortCorrection:
                # Transaction has rolled back; record the aborted attempt.
                assert aborted is not None
                with conn.transaction():
                    correction_id, created_at, _ = self._record_ledger(
                        conn,
                        deployment_id=deployment_id,
                        old_status=aborted["old_status"],
                        new_status=aborted["new_status"],
                        committed=False,
                        effective=False,
                        seq=None,
                        note=note,
                    )
                return _correction_dict(
                    correction_id,
                    deployment_id,
                    aborted["old_status"],
                    aborted["new_status"],
                    committed=False,
                    effective=False,
                    seq=None,
                    clock_seq=int(aborted["clock_seq"]),
                    note=note,
                    created_at=created_at,
                )
        finally:
            conn.close()

    # ---- helpers ------------------------------------------------------
    @staticmethod
    def _record_ledger(
        conn: psycopg.Connection,
        *,
        deployment_id: int,
        old_status: str,
        new_status: str,
        committed: bool,
        effective: bool,
        seq: int | None,
        note: str | None,
    ) -> tuple[int, str, int | None]:
        row = conn.execute(
            "INSERT INTO deployment_status_corrections "
            "(deployment_id, old_status, new_status, committed, effective, seq, note) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) "
            "RETURNING correction_id, to_char(created_at, 'YYYY-MM-DD\"T\"HH24:MI:SSOF')",
            (deployment_id, old_status, new_status, committed, effective, seq, note),
        ).fetchone()
        assert row is not None
        return int(row[0]), str(row[1]), seq

    @staticmethod
    def _apply_index_change(
        conn: psycopg.Connection,
        *,
        deployed_at: Any,
        old_status: str,
        new_status: str,
        seq: int,
    ) -> None:
        day = day_index(deployed_at)
        if day is None:
            # Outside the indexed year: no in-range 2026 query can see it, so
            # the global marker must not move either.
            return

        keys = day_keys(day)
        for key in keys:
            row = conn.execute(
                "SELECT payload FROM verify_index WHERE key = %s FOR UPDATE",
                (key,),
            ).fetchone()
            counts = _status_counts(row[0]) if row else {}
            remaining = counts.get(old_status, 0) - 1
            if remaining > 0:
                counts[old_status] = remaining
            else:
                counts.pop(old_status, None)
            counts[new_status] = counts.get(new_status, 0) + 1
            payload = json.dumps({"status_counts": counts, "level": _level_of(key)})
            conn.execute(
                "INSERT INTO verify_index "
                "(key, max_seq, changed_count, payload, updated_at) "
                "VALUES (%s, %s, 1, %s::jsonb, now()) "
                "ON CONFLICT (key) DO UPDATE SET "
                "max_seq = GREATEST(verify_index.max_seq, EXCLUDED.max_seq), "
                "changed_count = verify_index.changed_count + 1, "
                "payload = EXCLUDED.payload, updated_at = now()",
                (key, seq, payload),
            )

        conn.execute(
            "INSERT INTO verify_index "
            "(key, max_seq, changed_count, payload, updated_at) "
            "VALUES (%s, %s, 1, '{\"scope\":\"global\"}'::jsonb, now()) "
            "ON CONFLICT (key) DO UPDATE SET "
            "max_seq = GREATEST(verify_index.max_seq, EXCLUDED.max_seq), "
            "changed_count = verify_index.changed_count + 1, updated_at = now()",
            (MARKER_KEY, seq),
        )


def _level_of(key: str) -> int:
    if not key.startswith(AGG_PREFIX):
        return -1
    try:
        return int(key[len(AGG_PREFIX) :].split(":", 1)[0])
    except (ValueError, IndexError):
        return -1


def _correction_dict(
    correction_id: int,
    deployment_id: int,
    old_status: str,
    new_status: str,
    *,
    committed: bool,
    effective: bool,
    seq: int | None,
    clock_seq: int,
    note: str | None,
    created_at: str,
) -> dict[str, Any]:
    return Correction(
        correction_id=correction_id,
        deployment_id=deployment_id,
        old_status=old_status,
        new_status=new_status,
        committed=committed,
        effective=effective,
        seq=seq,
        clock_seq=clock_seq,
        note=note,
        created_at=created_at,
    ).to_dict()


def _ledger_row(row: Any) -> dict[str, Any]:
    return {
        "correction_id": int(row[0]),
        "deployment_id": int(row[1]),
        "old_status": row[2],
        "new_status": row[3],
        "committed": bool(row[4]),
        "effective": bool(row[5]),
        "seq": int(row[6]) if row[6] is not None else None,
        "note": row[7],
        "created_at": str(row[8]),
        "refetch_triggered": bool(row[4]) and bool(row[5]),
    }
