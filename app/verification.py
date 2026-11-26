"""Verification scope, segment-index keys, and index-only batch checks.

A batch pins the SQL and parameters it actually ran (the acceptance snapshot).
Only queries that used the built-in inclusive date-range template, with both
endpoints in 2026, are in scope for correction verification.  For those, the
batch records ``fetch_baseline_seq``: the verification clock value captured in
the *same REPEATABLE READ transaction* as the real ``EXECUTE``.  That number is
the committed state the fetch actually saw.

Verification never re-runs a query and never reads deployment rows or the
correction ledger.  It only reads a compact segment index:

* ``marker:global``  -- invalidation marker, max committed change sequence;
* ``agg:<level>:<pos>`` -- aggregate summary for a whole range of deployment
  dates (level 0 is a single day), also holding its ``max_seq``.

A query's inclusive ``[date_from, date_to]`` range decomposes into at most 14
summary keys for any 2026 range.  Each query is probed with the global
invalidation marker first (a cheap gate); only when the marker is newer than
the query's baseline are its summary keys probed and compared, so a correction
elsewhere in 2026 does not force a refetch.  Every requested key counts as a
probe, including misses, and the cap is 20.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Any, Sequence

import psycopg

from .sqlnorm import normalize_sql
from .templates import TEMPLATES

INDEX_YEAR = 2026
INDEX_START = dt.date(INDEX_YEAR, 1, 1)
INDEX_DAYS = 365
INDEX_BASE = 512  # power of two >= INDEX_DAYS
INDEX_DEPTH = 9  # INDEX_BASE == 2 ** INDEX_DEPTH
PROBE_LIMIT = 20
DATE_RANGE_TEMPLATE = "deployments_between_dates"
DATE_RANGE_PARAMS = ("date_from", "date_to")
MARKER_KEY = "marker:global"
AGG_PREFIX = "agg:"

_DATE_RANGE_SQL = normalize_sql(TEMPLATES[DATE_RANGE_TEMPLATE]["sql"]).text


def aggregate_key(level: int, position: int) -> str:
    return f"{AGG_PREFIX}{level}:{position}"


def day_index(value: dt.date | dt.datetime) -> int | None:
    """0-based day of 2026, or None when outside the indexed year."""
    if isinstance(value, dt.datetime):
        value = value.date()
    if not isinstance(value, dt.date):
        return None
    offset = (value - INDEX_START).days
    if 0 <= offset < INDEX_DAYS:
        return offset
    return None


def day_keys(day: int) -> list[str]:
    """All summary keys a single deployment day contributes to."""
    if not 0 <= day < INDEX_DAYS:
        return []
    return [
        aggregate_key(level, (INDEX_BASE + day) >> level)
        for level in range(INDEX_DEPTH + 1)
    ]


def range_keys(start_day: int, end_day: int) -> list[str]:
    """Canonical segment cover of an inclusive day range (<= 14 keys)."""
    a = start_day + INDEX_BASE
    b = end_day + 1 + INDEX_BASE
    level = 0
    keys: list[str] = []
    while a < b:
        if a & 1:
            keys.append(aggregate_key(level, a))
            a += 1
        if b & 1:
            b -= 1
            keys.append(aggregate_key(level, b))
        a //= 2
        b //= 2
        level += 1
    return keys


def range_key_count(start_day: int, end_day: int) -> int:
    return len(range_keys(start_day, end_day))


def parse_iso_date(value: Any) -> dt.date | None:
    """Accept a date, a datetime, or an ISO date/datetime string."""
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    if not isinstance(value, str):
        return None
    text = value.strip()
    try:
        return dt.date.fromisoformat(text[:10]) if len(text) >= 10 else None
    except ValueError:
        return None


@dataclass(frozen=True)
class QueryScope:
    index: int
    in_scope: bool
    reason: str | None
    template: str | None
    date_from: dt.date | None = None
    date_to: dt.date | None = None
    start_day: int | None = None
    end_day: int | None = None
    baseline_seq: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_index": self.index,
            "in_scope": self.in_scope,
            "scope_reason": self.reason,
            "template": self.template,
            "date_from": self.date_from.isoformat() if self.date_from else None,
            "date_to": self.date_to.isoformat() if self.date_to else None,
            "baseline_seq": self.baseline_seq,
        }


def classify_query(snapshot: dict[str, Any], result: dict[str, Any] | None) -> QueryScope:
    """Decide whether a batch query is covered by correction verification."""
    index = int(snapshot.get("query_index", 0))
    template = snapshot.get("template")

    def out(reason: str) -> QueryScope:
        return QueryScope(index=index, in_scope=False, reason=reason, template=template)

    if template != DATE_RANGE_TEMPLATE:
        return out("not_builtin_date_range_template")
    try:
        canonical = normalize_sql(str(snapshot.get("sql") or "")).text
    except Exception:
        return out("invalid_snapshot_sql")
    if canonical != _DATE_RANGE_SQL:
        return out("template_sql_overridden")
    if tuple(snapshot.get("param_names") or ()) != DATE_RANGE_PARAMS:
        return out("template_param_names_mismatch")

    params = snapshot.get("params")
    if not isinstance(params, (list, tuple)) or len(params) != 2:
        return out("template_param_count_mismatch")
    date_from = parse_iso_date(params[0])
    date_to = parse_iso_date(params[1])
    if date_from is None or date_to is None:
        return out("unparseable_date")
    if date_from.year != INDEX_YEAR or date_to.year != INDEX_YEAR:
        return out("endpoint_outside_2026")
    if date_from > date_to:
        return out("reversed_date_range")
    start_day = day_index(date_from)
    end_day = day_index(date_to)
    assert start_day is not None and end_day is not None

    baseline = None
    if result is not None:
        raw = result.get("fetch_baseline_seq")
        if isinstance(raw, int) and not isinstance(raw, bool):
            baseline = raw
    return QueryScope(
        index=index,
        in_scope=True,
        reason=None,
        template=template,
        date_from=date_from,
        date_to=date_to,
        start_day=start_day,
        end_day=end_day,
        baseline_seq=baseline,
    )


def _publishable(result: dict[str, Any]) -> dict[str, Any]:
    keep = (
        "query_index",
        "session",
        "query_name",
        "binding_version_at_acceptance",
        "status",
        "connection",
        "connection_slot",
        "backend_pid",
        "start_tick",
        "end_tick",
        "completion_tick",
        "last_busy_tick",
        "cache_hit",
        "prepare_count",
        "statement_name",
        "params",
        "columns",
        "rows",
        "records",
        "row_count",
        "fetch_baseline_seq",
    )
    return {key: result[key] for key in keep if key in result}


class BatchVerifier:
    """Read-only, single-snapshot verification by batch id."""

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    def _missing_tables(self) -> list[str]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT to_regclass('verify_clock') IS NOT NULL, "
                "to_regclass('verify_index') IS NOT NULL"
            ).fetchone()
        if not row:
            return ["verify_clock", "verify_index"]
        return [
            name
            for name, present in zip(("verify_clock", "verify_index"), row)
            if not present
        ]

    def _connect(self) -> psycopg.Connection:
        # autocommit=False so ``with conn.transaction()`` opens a real block
        # where the isolation level below applies to the whole verification.
        return psycopg.connect(self.dsn, autocommit=False, connect_timeout=5)

    @staticmethod
    def _read_state(
        conn: psycopg.Connection,
        in_scope: Sequence[QueryScope],
        probe_plan: dict[int, list[str]],
        values: dict[str, int],
    ) -> tuple[int, int]:
        """One committed state: clock, marker gate, then each query's cover.

        The global marker only gates: if it is not newer than a query's
        baseline, nothing anywhere has been corrected since that fetch, so the
        query is published with a single probe.  Once the marker is newer, the
        query's full inclusive-range segment cover is probed (<= 14 keys, so
        <= 15 probes with the marker, under the cap of 20).  The verdict is
        based on those range keys alone: a correction outside the range bumps
        the marker but leaves the range keys untouched, so the original result
        still stands.  ``max_seq`` never decreases, so a change that was later
        reverted still forces a refetch.
        """
        row = conn.execute("SELECT seq FROM verify_clock WHERE id = 1").fetchone()
        state_seq = int(row[0]) if row else 0
        marker_row = conn.execute(
            "SELECT max_seq FROM verify_index WHERE key = %s", (MARKER_KEY,)
        ).fetchone()
        marker = int(marker_row[0]) if marker_row is not None else 0
        values[MARKER_KEY] = marker

        for scope in in_scope:
            assert scope.start_day is not None and scope.end_day is not None
            keys = [MARKER_KEY]
            if marker > int(scope.baseline_seq or 0):
                keys.extend(range_keys(scope.start_day, scope.end_day))
            # Hard cap: never probe more than 20 keys for one query.  For 2026
            # the worst cover is 14 + marker, so this only defends a future
            # wider index; truncation is reported rather than hidden.
            probe_plan[scope.index] = keys[:PROBE_LIMIT]

        wanted = sorted(
            {k for keys in probe_plan.values() for k in keys if k != MARKER_KEY}
        )
        if wanted:
            rows = conn.execute(
                "SELECT key, max_seq FROM verify_index WHERE key = ANY(%s::text[])",
                (wanted,),
            ).fetchall()
            for key, max_seq in rows:
                values[key] = int(max_seq)
        return state_seq, marker

    def verify(self, batch: dict[str, Any]) -> dict[str, Any]:
        if batch.get("status") != "completed":
            return {
                "batch_id": batch.get("batch_id"),
                "batch_status": batch.get("status"),
                "verifiable": False,
                "reason": "batch_not_completed",
                "message": (
                    "只有已完成（completed）的批次才能按批号核验；"
                    "本批的状态未产出可核验的取数回执。"
                ),
            }
        missing = self._missing_tables()
        if missing:
            return {
                "batch_id": batch.get("batch_id"),
                "batch_status": batch.get("status"),
                "verifiable": False,
                "reason": "verification_index_unavailable",
                "message": (
                    "核验时钟/索引不存在，无法确定已提交状态；"
                    "请确认服务启动时已初始化核验索引（SEED_DEPLOYMENTS=1）。"
                ),
                "missing_tables": missing,
            }
        snapshots: Sequence[dict[str, Any]] = batch.get("snapshot") or []
        results_by_index = {
            int(item.get("query_index", -1)): item
            for item in (batch.get("queries") or [])
        }
        scopes = [
            classify_query(snap, results_by_index.get(int(snap.get("query_index", 0))))
            for snap in snapshots
        ]
        probe_plan: dict[int, list[str]] = {}
        values: dict[str, int] = {}
        state_seq = 0
        marker = 0

        in_scope = [s for s in scopes if s.in_scope and s.baseline_seq is not None]
        conn = self._connect()
        try:
            with conn.transaction():
                conn.execute(
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
                )
                state_seq, marker = self._read_state(
                    conn, in_scope, probe_plan, values
                )
        finally:
            conn.close()
        items: list[dict[str, Any]] = []
        refetch: list[int] = []
        publish: list[int] = []

        for scope in scopes:
            result = results_by_index.get(scope.index)
            base = scope.to_dict()
            if not scope.in_scope:
                base.update(
                    {
                        "probe_count": 0,
                        "probe_limit": PROBE_LIMIT,
                        "probes": [],
                        "needs_refetch": False,
                        "action": "not_covered",
                    }
                )
                items.append(base)
                continue
            if scope.baseline_seq is None:
                base.update(
                    {
                        "probe_count": 0,
                        "probe_limit": PROBE_LIMIT,
                        "probes": [],
                        "needs_refetch": True,
                        "action": "refetch",
                        "reason": "baseline_missing",
                    }
                )
                refetch.append(scope.index)
                items.append(base)
                continue

            keys = probe_plan[scope.index]
            full_cover = 1 + len(range_keys(scope.start_day, scope.end_day))
            baseline = int(scope.baseline_seq)
            probes = []
            changed = False
            for key in keys:
                hit = key in values
                seq_at_key = values.get(key, 0)
                probes.append({"key": key, "hit": hit, "max_seq": seq_at_key})
                if key != MARKER_KEY and seq_at_key > baseline:
                    changed = True
            base.update(
                {
                    "probe_count": len(keys),
                    "probe_limit": PROBE_LIMIT,
                    "probes": probes,
                    "probe_hits": sum(1 for p in probes if p["hit"]),
                    "probe_misses": sum(1 for p in probes if not p["hit"]),
                    "probe_truncated": full_cover > len(keys),
                    "changed_after_fetch": changed,
                    "needs_refetch": changed,
                    "action": "refetch" if changed else "publish_original",
                }
            )
            if changed:
                refetch.append(scope.index)
            else:
                publish.append(scope.index)
                if result is not None:
                    base["original_result"] = _publishable(result)
            items.append(base)

        return {
            "batch_id": batch.get("batch_id"),
            "batch_status": batch.get("status"),
            "verifiable": True,
            "delivery": {
                # Everything that is not withheld ships its original rows: both
                # in-scope queries that passed verification and out-of-scope
                # queries (which correction verification does not cover).
                "publish_results": [
                    {
                        "query_index": item["query_index"],
                        "action": item["action"],
                        "original_result": _publishable(
                            results_by_index[item["query_index"]]
                        ),
                    }
                    for item in items
                    if not item["needs_refetch"]
                    and item["query_index"] in results_by_index
                ],
                "refetch_only": [
                    {"query_index": index, "original_result_withheld": True}
                    for index in refetch
                ],
            },
            "verification": {
                "state_seq": state_seq,
                "global_marker_seq": marker,
                "snapshot_isolation": "REPEATABLE READ, READ ONLY (one committed state)",
                "scope": (
                    "built-in deployments_between_dates template used verbatim; "
                    "both endpoints in 2026 inclusive"
                ),
                "probe_limit_per_query": PROBE_LIMIT,
                "max_range_keys_2026": 14,
                "queries": items,
                "refetch_query_indices": refetch,
                "publish_query_indices": publish,
                "queries_rerun": 0,
                "deployment_rows_read": 0,
                "correction_ledger_rows_read": 0,
            },
        }
