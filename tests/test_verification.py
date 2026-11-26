"""Correction-ledger + batch-verification tests against real PostgreSQL.

Covers: scope (only the built-in inclusive date-range template with 2026
endpoints), committed correction -> refetch by query index, change-then-revert
still refetching, same-value and rolled-back submissions not triggering
refetch, corrections outside a query's range, corrections submitted while a
batch is in flight, per-query probe cap/accounting, no re-execution, and the
correction path not walking batch history or touching the PREPARE budget.
"""
from __future__ import annotations

import threading

from app.verification import PROBE_LIMIT, range_key_count, range_keys


def put_binding(client, session, name, *, template=None, sql=None):
    body = {}
    if template:
        body["template"] = template
    if sql:
        body["sql"] = sql
    return client.put(f"/api/sessions/{session}/bindings/{name}", json=body)


def q(session, name, params, *, duration=1, deadline=10):
    return {
        "session": session,
        "name": name,
        "params": params,
        "arrival_tick": 0,
        "duration_ticks": duration,
        "deadline_tick": deadline,
    }


def run_batch(client, items, max_prepares=8):
    resp = client.post(
        "/api/batches", json={"queries": items, "max_prepares": max_prepares}
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


def verify(client, batch_id):
    resp = client.get(f"/api/batches/{batch_id}/verify")
    assert resp.status_code == 200, resp.text
    return resp.json()


def correct(client, deployment_id, status, **extra):
    body = {"status": status, **extra}
    return client.post(f"/api/deployments/{deployment_id}/status", json=body)


def deployment_on(client, date):
    rows = client.get("/api/deployments", params={"date": date}).json()["records"]
    assert rows, f"seed has no deployments on {date}"
    return rows[0]


def other_status(current):
    return "rolled_back" if current != "rolled_back" else "success"


# ---------------------------------------------------------------------------
# pure range-key helpers
# ---------------------------------------------------------------------------
def test_range_keys_cover_is_within_probe_budget():
    worst = 0
    for start in range(0, 365):
        for end in range(start, 365):
            keys = range_keys(start, end)
            assert len(keys) == len(set(keys))
            worst = max(worst, len(keys))
            assert len(keys) + 1 <= PROBE_LIMIT  # marker + summary keys
    assert worst == 14


# ---------------------------------------------------------------------------
# scope
# ---------------------------------------------------------------------------
def test_scope_only_builtin_inclusive_date_range_with_2026_endpoints(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    put_binding(client, "v", "svc", template="deployments_by_service")
    put_binding(client, "v", "day", template="deployments_by_date")
    put_binding(client, "v", "custom", template="deployments_between_dates")
    # A template binding whose SQL was overridden is not the verbatim template.
    put_binding(
        client,
        "v",
        "override",
        template="deployments_between_dates",
        sql=(
            "SELECT id FROM deployments WHERE deployed_at::date BETWEEN $1 AND $2"
        ),
    )

    rec = run_batch(
        client,
        [
            q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"}),
            q("v", "svc", {"service": "api-gateway"}),
            q("v", "day", {"date": "2026-11-10"}),
            q("v", "override", ["2026-11-01", "2026-11-15"]),
        ],
    )
    out = verify(client, rec["batch_id"])["verification"]
    by_index = {item["query_index"]: item for item in out["queries"]}
    assert by_index[0]["in_scope"] is True
    assert by_index[0]["date_from"] == "2026-11-01"
    assert by_index[0]["date_to"] == "2026-11-15"
    for idx, reason in (
        (1, "not_builtin_date_range_template"),
        (2, "not_builtin_date_range_template"),
        (3, "template_sql_overridden"),
    ):
        assert by_index[idx]["in_scope"] is False
        assert by_index[idx]["scope_reason"] == reason
        assert by_index[idx]["action"] == "not_covered"


def test_scope_excludes_endpoints_outside_2026(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    rec = run_batch(
        client,
        [
            q("v", "rng", {"date_from": "2025-12-01", "date_to": "2026-01-31"}),
            q("v", "rng", {"date_from": "2026-12-01", "date_to": "2027-01-31"}),
        ],
    )
    by_index = {
        i["query_index"]: i
        for i in verify(client, rec["batch_id"])["verification"]["queries"]
    }
    assert by_index[0]["in_scope"] is False
    assert by_index[0]["scope_reason"] == "endpoint_outside_2026"
    assert by_index[1]["in_scope"] is False
    assert by_index[1]["scope_reason"] == "endpoint_outside_2026"


# ---------------------------------------------------------------------------
# committed correction -> refetch only the affected query
# ---------------------------------------------------------------------------
def test_committed_correction_refetches_affected_query_only(client):
    put_binding(client, "v", "in", template="deployments_between_dates")
    put_binding(client, "v", "out", template="deployments_between_dates")
    rec = run_batch(
        client,
        [
            q("v", "in", {"date_from": "2026-11-01", "date_to": "2026-11-15"}),
            q("v", "out", {"date_from": "2026-11-20", "date_to": "2026-11-25"}),
        ],
    )
    before = verify(client, rec["batch_id"])["verification"]
    assert before["refetch_query_indices"] == []

    target = deployment_on(client, "2026-11-10")
    resp = correct(client, target["id"], other_status(target["status"]))
    assert resp.status_code == 200
    corr = resp.json()["correction"]
    assert corr["committed"] is True and corr["effective"] is True
    assert corr["refetch_triggered"] is True
    assert corr["seq"] is not None

    after = verify(client, rec["batch_id"])
    out = after["verification"]
    assert out["refetch_query_indices"] == [0]
    assert out["publish_query_indices"] == [1]
    by_index = {item["query_index"]: item for item in out["queries"]}
    assert by_index[0]["needs_refetch"] is True
    assert "original_result" not in by_index[0]
    assert by_index[1]["needs_refetch"] is False
    # The unaffected query ships its original result unchanged.
    assert by_index[1]["original_result"]["row_count"] >= 1
    assert by_index[1]["original_result"]["rows"] == rec["queries"][1]["rows"]


def test_correction_outside_query_range_does_not_trigger_refetch(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    rec = run_batch(
        client, [q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})]
    )
    before = verify(client, rec["batch_id"])["verification"]["state_seq"]
    # A committed correction on another date still bumps the global marker but
    # must not force this query to refetch.
    target = deployment_on(client, "2026-11-20")
    assert correct(client, target["id"], other_status(target["status"])).status_code == 200
    out = verify(client, rec["batch_id"])["verification"]
    assert out["refetch_query_indices"] == []
    assert out["state_seq"] > before
    assert out["queries"][0]["action"] == "publish_original"


def test_change_then_revert_still_refetches(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    rec = run_batch(
        client, [q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})]
    )
    target = deployment_on(client, "2026-11-10")
    original = target["status"]
    changed = other_status(original)

    assert correct(client, target["id"], changed).status_code == 200
    # Change back to the original value: a committed, effective correction.
    back = correct(client, target["id"], original)
    assert back.json()["correction"]["effective"] is True
    row = client.get("/api/deployments", params={"date": "2026-11-10"}).json()["records"]
    assert next(r for r in row if r["id"] == target["id"])["status"] == original

    out = verify(client, rec["batch_id"])["verification"]
    assert out["refetch_query_indices"] == [0]


# ---------------------------------------------------------------------------
# same-value / rollback do not trigger anything
# ---------------------------------------------------------------------------
def test_same_value_submission_is_committed_noop(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    rec = run_batch(
        client, [q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})]
    )
    seq_before = verify(client, rec["batch_id"])["verification"]["state_seq"]
    target = deployment_on(client, "2026-11-10")

    resp = correct(client, target["id"], target["status"])
    assert resp.status_code == 200
    corr = resp.json()["correction"]
    assert corr["committed"] is True
    assert corr["effective"] is False
    assert corr["same_value"] is True
    assert corr["seq"] is None

    out = verify(client, rec["batch_id"])["verification"]
    assert out["state_seq"] == seq_before
    assert out["refetch_query_indices"] == []


def test_rollback_submission_has_no_effect(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    rec = run_batch(
        client, [q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})]
    )
    target = deployment_on(client, "2026-11-10")
    seq_before = verify(client, rec["batch_id"])["verification"]["state_seq"]

    resp = correct(client, target["id"], other_status(target["status"]), commit=False)
    assert resp.status_code == 200
    corr = resp.json()["correction"]
    assert corr["committed"] is False
    assert corr["effective"] is False
    assert corr["refetch_triggered"] is False

    status_now = next(
        r
        for r in client.get("/api/deployments", params={"date": "2026-11-10"}).json()[
            "records"
        ]
        if r["id"] == target["id"]
    )["status"]
    assert status_now == target["status"]

    out = verify(client, rec["batch_id"])["verification"]
    assert out["state_seq"] == seq_before
    assert out["refetch_query_indices"] == []
    # The attempt is still auditable in the ledger.
    ledger = client.get(
        "/api/deployments/corrections", params={"deployment_id": target["id"]}
    ).json()
    assert any(c["committed"] is False for c in ledger["corrections"])


# ---------------------------------------------------------------------------
# batch-in-flight correction keeps the original receipt
# ---------------------------------------------------------------------------
def test_correction_committed_while_fetch_runs_is_detected(client):
    """A correction commits *during* the batch fetch and is still detected.

    Query #0 is the in-scope date-range template; query #1 keeps the batch in
    flight with ``pg_sleep``.  #0 executes first in a REPEATABLE READ snapshot,
    so its recorded baseline is the pre-correction commit, while the batch as a
    whole is still running when the correction commits.  Verification must list
    only query #0 for refetch and the original batch receipt must stay
    readable and unchanged.
    """
    from app import state
    from app.runtime import ResolvedQuery
    from app.sqlnorm import map_params

    put_binding(client, "v", "rng", template="deployments_between_dates")
    put_binding(
        client,
        "v",
        "slow",
        sql=(
            "SELECT id, service, status, deployed_at FROM deployments "
            "WHERE deployed_at::date BETWEEN $1 AND $2 "
            "AND (SELECT pg_sleep(0.8)) IS NULL"
        ),
    )

    def build(index, name, params, duration, arrival=0, deadline=30):
        binding = state.bindings.get("v", name)
        return ResolvedQuery(
            index=index,
            session="v",
            name=name,
            binding_version=binding.version,
            template=binding.template,
            sql=binding.sql,
            key=binding.key,
            statement_name=binding.statement_name,
            param_names=list(binding.param_names),
            positional_params=map_params(params, binding.param_names),
            arrival=arrival,
            duration=duration,
            deadline=deadline,
        )

    resolved = [
        build(0, "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"}, 1),
        build(1, "slow", ["2026-11-01", "2026-11-15"], 2, arrival=1),
    ]
    captured: dict = {}

    def run():
        captured["record"] = state.runtime.submit_batch(
            resolved=resolved, max_prepares=2
        )

    target = deployment_on(client, "2026-11-10")
    worker = threading.Thread(target=run)
    worker.start()
    # Wait until PostgreSQL is executing the slow fetch (batch in flight), then
    # commit a correction while the batch is still running.
    wait_for_active_sleep(client)
    assert state.runtime.batch_lock.locked()
    corr = correct(client, target["id"], other_status(target["status"]))
    assert corr.status_code == 200
    correction = corr.json()["correction"]
    worker.join(timeout=30)
    assert not worker.is_alive()

    rec = captured["record"]
    assert rec["status"] == "completed"
    out = verify(client, rec["batch_id"])["verification"]
    assert out["refetch_query_indices"] == [0]
    by_index = {i["query_index"]: i for i in out["queries"]}
    assert by_index[1]["in_scope"] is False
    # The in-scope query's baseline is older than the correction commit: the
    # fetch saw the old committed state.
    assert by_index[0]["baseline_seq"] < correction["seq"]
    # Original receipt is unchanged and readable by batch id after the commit.
    receipt = client.get(f"/api/batches/{rec['batch_id']}")
    assert receipt.status_code == 200
    assert receipt.json()["queries"][0]["rows"] == rec["queries"][0]["rows"]
    assert receipt.json()["queries"][0]["row_count"] == rec["queries"][0]["row_count"]


def test_correction_before_batch_acceptance_is_the_baseline(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    target = deployment_on(client, "2026-11-10")
    corr = correct(client, target["id"], other_status(target["status"]))
    assert corr.status_code == 200
    assert corr.json()["correction"]["seq"] == verify_clock(client)

    rec = run_batch(
        client, [q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})]
    )
    out = verify(client, rec["batch_id"])["verification"]
    assert out["refetch_query_indices"] == []
    assert out["queries"][0]["baseline_seq"] == corr.json()["correction"]["seq"]


def wait_for_active_sleep(client, timeout=15.0):
    """Block until one backend is executing pg_sleep (fetch truly in flight)."""
    import time

    import psycopg

    from app import state

    deadline = time.time() + timeout
    while time.time() < deadline:
        with psycopg.connect(state.settings.database_url, autocommit=True) as conn:
            row = conn.execute(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE query ILIKE 'EXECUTE %' AND state = 'active' "
                "AND pid <> pg_backend_pid() "
                "AND now() - query_start > interval '0.15 seconds'"
            ).fetchone()
        if row and int(row[0]) > 0:
            return
        time.sleep(0.02)
    raise AssertionError("slow fetch never became active")


def verify_clock(client) -> int:  # noqa: D401
    from app import state

    with state.runtime.slots[0].lock:
        state.runtime.slots[0].ensure_conn_locked()
        row = state.runtime.slots[0].conn.execute(
            "SELECT seq FROM verify_clock WHERE id = 1"
        ).fetchone()
    return int(row[0])


# ---------------------------------------------------------------------------
# ledger invariants: no rerun, probe accounting, batch history untouched
# ---------------------------------------------------------------------------
def test_verification_reruns_nothing_and_reports_probe_accounting(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    rec = run_batch(
        client, [q("v", "rng", {"date_from": "2026-01-02", "date_to": "2026-09-12"})]
    )
    target = deployment_on(client, "2026-11-10")  # outside that range
    assert correct(client, target["id"], other_status(target["status"])).status_code == 200

    pids_before = {
        c["connection_slot"]: c["backend_pid"]
        for c in client.get("/api/connections").json()["connections"]
    }
    out = verify(client, rec["batch_id"])["verification"]
    assert out["queries_rerun"] == 0
    assert out["deployment_rows_read"] == 0
    assert out["correction_ledger_rows_read"] == 0
    # Range 2026-01-02..2026-09-12 is the worst case: all 14 summary keys.
    item = out["queries"][0]
    assert item["probe_count"] == 1 + range_key_count(1, 254)
    assert item["probe_count"] <= PROBE_LIMIT
    assert item["probe_count"] == len(item["probes"])
    assert item["probe_misses"] == sum(1 for p in item["probes"] if not p["hit"])
    # Out-of-range correction: marker bumped but this query publishes as-is.
    assert item["action"] == "publish_original"
    # No connection was touched/reconnected by verification.
    pids_after = {
        c["connection_slot"]: c["backend_pid"]
        for c in client.get("/api/connections").json()["connections"]
    }
    assert pids_after == pids_before


def test_correction_does_not_touch_batch_history_or_prepare_budget(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    rec = run_batch(
        client, [q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})]
    )
    listing_before = client.get("/api/batches").json()["batches"]
    cache_before = client.get("/api/cache").json()

    target = deployment_on(client, "2026-11-10")
    body = correct(client, target["id"], other_status(target["status"])).json()
    assert body["batch_history_walked"] is False
    assert body["prepare_budget_consumed"] == 0
    assert body["batch_lock_taken"] is False

    assert client.get("/api/batches").json()["batches"] == listing_before
    assert client.get("/api/cache").json() == cache_before
    assert client.get(f"/api/batches/{rec['batch_id']}").json()["actual_prepares"] == 1

    # PREPARE budget of a following batch is unaffected: warm cache, 0 needed.
    again = run_batch(
        client,
        [q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})],
        max_prepares=0,
    )
    assert again["actual_prepares"] == 0


def test_verify_unknown_and_unfinished_batches(client):
    assert client.get("/api/batches/deadbeef/verify").status_code == 404

    put_binding(client, "v", "rng", template="deployments_between_dates")
    # A rejected batch is stored but has no fetch receipt to verify.
    rejected = client.post(
        "/api/batches",
        json={
            "queries": [
                q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})
            ],
            "max_prepares": 0,
        },
    )
    assert rejected.status_code == 422
    out = verify(client, rejected.json()["batch_id"])
    assert out["verifiable"] is False
    assert out["reason"] == "batch_not_completed"


def test_bulk_corrections_by_record_id(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    rec = run_batch(
        client, [q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})]
    )
    rows = client.get("/api/deployments", params={"date": "2026-11-10"}).json()["records"]
    payload = {
        "corrections": [
            {"deployment_id": rows[0]["id"], "status": other_status(rows[0]["status"])},
            {"deployment_id": rows[1]["id"], "status": rows[1]["status"]},
            {"deployment_id": rows[2]["id"], "status": other_status(rows[2]["status"]),
             "commit": False},
        ]
    }
    resp = client.post("/api/deployments/corrections", json=payload)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["count"] == 3
    assert [c["correction"]["effective"] for c in body["corrections"]] == [True, False, False]
    assert body["batch_history_walked"] is False

    out = verify(client, rec["batch_id"])["verification"]
    assert out["refetch_query_indices"] == [0]

    missing = client.post(
        "/api/deployments/corrections",
        json={"corrections": [{"deployment_id": 999999, "status": "x"}]},
    )
    assert missing.status_code == 404


def test_rebuild_index_matches_live_state_and_verification(client):
    """A rebuild from the deployment table reproduces the maintained index."""
    import datetime as dt

    import psycopg

    from app import state
    from app.corrections import rebuild_verification_index
    from app.verification import aggregate_key, day_index

    put_binding(client, "v", "rng", template="deployments_between_dates")
    rec = run_batch(
        client, [q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})]
    )
    rows = client.get("/api/deployments", params={"date": "2026-11-10"}).json()["records"]
    for row in rows[:2]:
        assert correct(client, row["id"], other_status(row["status"])).status_code == 200

    leaf = aggregate_key(0, 512 + day_index(dt.date(2026, 11, 10)))
    with psycopg.connect(state.settings.database_url, autocommit=True) as conn:
        before = conn.execute(
            "SELECT payload FROM verify_index WHERE key = %s", (leaf,)
        ).fetchone()[0]
        conn.execute("SELECT pg_advisory_lock(1)")
        try:
            rebuild_verification_index(conn)
            after = conn.execute(
                "SELECT payload FROM verify_index WHERE key = %s", (leaf,)
            ).fetchone()[0]
        finally:
            conn.execute("SELECT pg_advisory_unlock(1)")

    assert before["status_counts"] == after["status_counts"]
    out = verify(client, rec["batch_id"])["verification"]
    assert out["refetch_query_indices"] == [0]


def test_corrections_serialize_and_keep_index_consistent(client):
    put_binding(client, "v", "rng", template="deployments_between_dates")
    rec = run_batch(
        client, [q("v", "rng", {"date_from": "2026-11-01", "date_to": "2026-11-15"})]
    )
    rows = client.get("/api/deployments", params={"date": "2026-11-10"}).json()["records"]
    errors: list[Exception] = []

    def worker(row):
        try:
            resp = correct(client, row["id"], other_status(row["status"]))
            assert resp.status_code == 200, resp.text
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(r,)) for r in rows[:4]]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors

    out = verify(client, rec["batch_id"])["verification"]
    assert out["refetch_query_indices"] == [0]
    # The per-day summary leaf must equal the actual 2026-11-10 status counts.
    from app import state
    from app.verification import aggregate_key, day_index

    import psycopg

    leaf = aggregate_key(0, 512 + day_index(__import__("datetime").date(2026, 11, 10)))
    with psycopg.connect(state.settings.database_url, autocommit=True) as conn:
        payload = conn.execute(
            "SELECT payload FROM verify_index WHERE key = %s", (leaf,)
        ).fetchone()[0]
    expected: dict[str, int] = {}
    for r in client.get("/api/deployments", params={"date": "2026-11-10"}).json()[
        "records"
    ]:
        expected[r["status"]] = expected.get(r["status"], 0) + 1
    assert payload["status_counts"] == expected


def test_execute_error_inside_fetch_transaction_still_recovers(client):
    """Division by zero happens at EXECUTE inside the new transaction block."""
    put_binding(client, "e", "div", sql="SELECT 1 / $1 AS x")
    put_binding(client, "e", "ok", template="deployments_between_dates")

    bad = client.post(
        "/api/batches",
        json={
            "queries": [q("e", "div", [0])],
            "max_prepares": 1,
        },
    )
    assert bad.status_code == 500
    body = bad.json()
    assert body["status"] == "error"
    assert body["error"]["sqlstate"] == "22012"
    assert body["queries"][0]["status"] == "error"

    # The connection survived the aborted transaction and the service works.
    good = run_batch(
        client, [q("e", "ok", {"date_from": "2026-11-01", "date_to": "2026-11-15"})]
    )
    assert good["status"] == "completed"
    out = verify(client, good["batch_id"])["verification"]
    assert out["refetch_query_indices"] == []


def test_missing_verification_tables_degrade_cleanly(client, monkeypatch):
    """A database without the verification schema must not 500."""
    import uuid

    import psycopg

    from app import state
    from app.corrections import CorrectionStore, CorrectionUnavailable
    from app.verification import BatchVerifier

    name = f"no_verify_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(state.settings.database_url, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')
    from psycopg.conninfo import make_conninfo

    admin = state.settings.database_url
    dsn = make_conninfo(admin, dbname=name)
    try:
        verifier = BatchVerifier(dsn)
        record = {
            "batch_id": "b1",
            "status": "completed",
            "snapshot": [
                {
                    "query_index": 0,
                    "template": "deployments_between_dates",
                    "sql": (
                        "SELECT id FROM deployments "
                        "WHERE deployed_at::date BETWEEN $1 AND $2"
                    ),
                    "param_names": ["date_from", "date_to"],
                    "params": ["2026-11-01", "2026-11-15"],
                }
            ],
            "queries": [{"query_index": 0, "fetch_baseline_seq": 0}],
        }
        out = verifier.verify(record)
        assert out["verifiable"] is False
        assert out["reason"] == "verification_index_unavailable"

        store = CorrectionStore(dsn)
        try:
            store.correct(1, "success")
        except CorrectionUnavailable:
            pass
        else:  # pragma: no cover - defensive
            raise AssertionError("expected CorrectionUnavailable")

        # Route surfaces 503 rather than 500 when the schema is absent.
        monkeypatch.setattr(state, "corrections", store)
        resp = client.post("/api/deployments/1/status", json={"status": "success"})
        assert resp.status_code == 503
        assert resp.json()["detail"]["code"] == "deployments_unavailable"
    finally:
        state.corrections = CorrectionStore(admin)
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
