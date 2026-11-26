#!/usr/bin/env python3
"""Live walkthrough: deployment-status corrections + verification by batch id.

Targets a running server (default http://127.0.0.1:8000). Standard library only:

    python scripts/demo_corrections.py
    BASE_URL=http://localhost:8000 python scripts/demo_corrections.py
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
FAILURES: list[str] = []


def check(label: str, condition: bool, detail: str = "") -> None:
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {label}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        FAILURES.append(label + (f" ({detail})" if detail else ""))


def call(method: str, path: str, body=None):
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def wait_ready() -> None:
    for _ in range(60):
        try:
            status, body = call("GET", "/health")
            if status == 200 and body.get("status") == "ok":
                print(f"server ready at {BASE}")
                return
        except Exception:  # noqa: BLE001
            pass
        time.sleep(1)
    print(f"server not ready at {BASE}; start it with: python scripts/serve_local.py")
    sys.exit(2)


def put_binding(session, name, **body):
    return call("PUT", f"/api/sessions/{session}/bindings/{name}", body)


def q(session, name, params, *, duration=1, arrival=0, deadline=20):
    return {
        "session": session,
        "name": name,
        "params": params,
        "arrival_tick": arrival,
        "duration_ticks": duration,
        "deadline_tick": deadline,
    }


def verify(batch_id):
    return call("GET", f"/api/batches/{batch_id}/verify")


def by_index(verification):
    return {item["query_index"]: item for item in verification["queries"]}


def other_status(current: str) -> str:
    return "rolled_back" if current != "rolled_back" else "success"


def day_records(date: str):
    _, body = call("GET", f"/api/deployments?date={date}&limit=20")
    return body["records"]


def main() -> int:
    wait_ready()
    token = uuid.uuid4().hex[:8]
    session = f"v-{token}"

    print("\n=== 1. prepare bindings (in-scope range template + out-of-scope others) ===")
    put_binding(session, "win", template="deployments_between_dates")
    put_binding(session, "win2", template="deployments_between_dates")
    put_binding(session, "far", template="deployments_between_dates")
    put_binding(session, "svc", template="deployments_by_service")
    put_binding(session, "day", template="deployments_by_date")
    _, docs = call("GET", "/openapi.json")
    paths = docs.get("paths", {})
    for path in (
        "/api/deployments/{deployment_id}/status",
        "/api/deployments/corrections",
        "/api/batches/{batch_id}/verify",
    ):
        check(f"/docs exposes {path}", path in paths)

    print("\n=== 2. completed batch with mixed scope ===")
    _, batch = call(
        "POST",
        "/api/batches",
        {
            "max_prepares": 8,
            "queries": [
                q(session, "win", {"date_from": "2026-11-01", "date_to": "2026-11-15"}),
                q(session, "far", {"date_from": "2027-01-01", "date_to": "2027-01-31"}),
                q(session, "win2", {"date_from": "2026-11-01", "date_to": "2026-11-15"}),
                q(session, "svc", {"service": "api-gateway"}),
                q(session, "day", {"date": "2026-11-10"}),
            ],
        },
    )
    check("batch completed", batch.get("status") == "completed", str(batch)[:200])
    batch_id = batch["batch_id"]
    baselines = [item.get("fetch_baseline_seq") for item in batch["queries"]]
    print(f"  batch_id={batch_id} fetch_baseline_seq={baselines}")

    st, before = verify(batch_id)
    check("verify returns 200", st == 200)
    v = before["verification"]
    check("nothing to refetch before any correction", v["refetch_query_indices"] == [])
    scope = by_index(v)
    check("query #0 (2026 range) in scope", scope[0]["in_scope"] is True)
    check("query #1 (endpoints only in 2027) not covered",
          scope[1]["in_scope"] is False
          and scope[1]["scope_reason"] == "endpoint_outside_2026"
          and scope[1]["action"] == "not_covered")
    check("query #2 (same 2026 range) in scope",
          scope[2]["in_scope"] is True)
    check("query #3/#4 (service/date templates) out of scope",
          scope[3]["scope_reason"] == "not_builtin_date_range_template"
          and scope[4]["scope_reason"] == "not_builtin_date_range_template")

    print("\n=== 3. committed correction inside the range ===")
    target = day_records("2026-11-10")[0]
    st, corrected = call(
        "POST",
        f"/api/deployments/{target['id']}/status",
        {"status": other_status(target["status"]), "note": f"demo-{token}"},
    )
    corr = corrected["correction"]
    print(f"  corrected record #{target['id']} {corr['old_status']} -> {corr['new_status']}"
          f" seq={corr['seq']}")
    check("correction committed and effective",
          st == 200 and corr["committed"] and corr["effective"] and corr["refetch_triggered"])
    check("correction did not walk batches or use PREPARE budget",
          corrected["batch_history_walked"] is False
          and corrected["prepare_budget_consumed"] == 0
          and corrected["batch_lock_taken"] is False)

    st, after = verify(batch_id)
    v = after["verification"]
    check("in-scope queries #0 and #2 need refetch",
          v["refetch_query_indices"] == [0, 2], str(v["refetch_query_indices"]))
    check("out-of-scope queries are not refetched",
          v["publish_query_indices"] == [])
    check("no query was rerun", v["queries_rerun"] == 0)
    check("no deployment rows or ledger read", v["deployment_rows_read"] == 0
          and v["correction_ledger_rows_read"] == 0)
    published = {item["query_index"]: item for item in after["delivery"]["publish_results"]}
    refetch_delivery = {item["query_index"] for item in after["delivery"]["refetch_only"]}
    check("delivery: refetch lists exactly the in-scope query indices",
          refetch_delivery == {0, 2})
    check("delivery: out-of-scope query #3 ships original rows",
          published[3]["original_result"]["rows"] == batch["queries"][3]["rows"])
    check("delivery: out-of-scope query #4 ships original rows",
          published[4]["original_result"]["rows"] == batch["queries"][4]["rows"])
    item0 = by_index(v)[0]
    check("query #0 probes within the 20-key cap",
          item0["probe_count"] <= item0["probe_limit"] == 20,
          f"probe_count={item0['probe_count']}")
    check("probe accounting includes misses",
          item0["probe_hits"] + item0["probe_misses"] == item0["probe_count"])

    print("\n=== 4. same-value submit and rollback do not trigger refetch ===")
    cur = next(r for r in day_records("2026-11-10") if r["id"] == target["id"])
    _, same = call(
        "POST", f"/api/deployments/{cur['id']}/status", {"status": cur["status"]}
    )
    check("same-value submit is a committed no-op",
          same["correction"]["committed"] is True
          and same["correction"]["effective"] is False
          and same["correction"]["seq"] is None)
    rollback_status = other_status(
        next(r for r in day_records("2026-11-10") if r["id"] == target["id"])["status"]
    )
    _, rolled = call(
        "POST",
        f"/api/deployments/{cur['id']}/status",
        {"status": rollback_status, "commit": False},
    )
    check("rollback submission has no effect",
          rolled["correction"]["committed"] is False)
    _, v2 = verify(batch_id)
    check("same-value/rollback add no refetch and leave the clock alone",
          v2["verification"]["refetch_query_indices"] == [0, 2]
          and v2["verification"]["state_seq"] == v["state_seq"])
    still = next(r for r in day_records("2026-11-10") if r["id"] == target["id"])
    check("rollback left the stored status untouched",
          still["status"] == cur["status"])
    _, ledger = call("GET", f"/api/deployments/corrections?deployment_id={target['id']}")
    check("ledger keeps committed + aborted attempts",
          any(c["committed"] for c in ledger["corrections"])
          and any(not c["committed"] for c in ledger["corrections"]))

    print("\n=== 5. change then revert still refetches (max_seq never decreases) ===")
    original = cur["status"]
    revert_to = other_status(original)
    call("POST", f"/api/deployments/{cur['id']}/status", {"status": revert_to})
    _, back = call("POST", f"/api/deployments/{cur['id']}/status", {"status": original})
    check("second change back to the original status is effective",
          back["correction"]["effective"] is True)
    _, v3 = verify(batch_id)
    check("queries #0/#2 still listed for refetch after revert",
          v3["verification"]["refetch_query_indices"] == [0, 2])
    now = next(r for r in day_records("2026-11-10") if r["id"] == target["id"])
    check("stored status equals the fetched original", now["status"] == original)

    print("\n=== 6. correction outside the range does not refetch ===")
    other_date = day_records("2026-11-20")[0]
    _, out = call(
        "POST",
        f"/api/deployments/{other_date['id']}/status",
        {"status": other_status(other_date["status"])},
    )
    _, v4 = verify(batch_id)
    check("one more committed correction elsewhere bumps state",
          v4["verification"]["state_seq"] > v3["verification"]["state_seq"])
    check("query #0 (2026-11-01..15) still refetches; query #2 same range too",
          v4["verification"]["refetch_query_indices"] == [0, 2])

    print("\n=== 7. correction committed while a fetch is in flight ===")
    put_binding(
        session,
        "slow",
        sql=(
            "SELECT id, status FROM deployments "
            "WHERE deployed_at::date BETWEEN $1 AND $2 "
            "AND (SELECT pg_sleep(1.2)) IS NULL"
        ),
    )
    _, slow = None, {}
    captured: dict = {}

    def submit_slow():
        captured["result"] = call(
            "POST",
            "/api/batches",
            {
                "max_prepares": 2,
                "queries": [
                    q(session, "win", {"date_from": "2026-11-01", "date_to": "2026-11-15"}),
                    q(session, "slow", ["2026-11-01", "2026-11-15"], arrival=1, duration=2),
                ],
            },
        )

    worker = threading.Thread(target=submit_slow)
    worker.start()
    time.sleep(0.45)  # let the slow EXECUTE start; batch is still holding the lock
    target2 = day_records("2026-11-11")[0]
    _, during = call(
        "POST",
        f"/api/deployments/{target2['id']}/status",
        {"status": other_status(target2["status"])},
    )
    worker.join(timeout=120)
    st, slow = captured.get("result", (0, {}))
    check("slow in-flight batch completed", slow.get("status") == "completed", str(slow)[:200])
    check("correction committed while the batch was running",
          during.get("correction", {}).get("committed") is True)
    _, v5 = verify(slow["batch_id"])
    check("in-flight-batch correction is detected for its range query",
          v5["verification"]["refetch_query_indices"] == [0])
    _, receipt = call("GET", f"/api/batches/{slow['batch_id']}")
    check("original batch receipt still readable by batch id",
          receipt["queries"][0]["rows"] == slow["queries"][0]["rows"])

    print("\n=== 8. batch history and PREPARE budget untouched; verification is read-only ===")
    _, listing = call("GET", "/api/batches?limit=200")
    check("batch history still lists the batches",
          {b["batch_id"] for b in listing["batches"]} >= {batch_id, slow["batch_id"]})
    _, reused = call(
        "POST",
        "/api/batches",
        {
            "max_prepares": 0,
            "queries": [
                q(session, "win", {"date_from": "2026-11-01", "date_to": "2026-11-15"})
            ],
        },
    )
    check("a 0-PREPARE batch still runs after corrections (budget/caches intact)",
          reused.get("actual_prepares") == 0, str(reused)[:200])
    _, health = call("GET", "/health")
    check("both PostgreSQL connections alive after corrections",
          len(health["connections"]) == 2
          and all(c["connected"] for c in health["connections"]))

    print("\n" + "=" * 60)
    if FAILURES:
        print(f"DEMO FINISHED WITH {len(FAILURES)} FAILED CHECKS:")
        for f in FAILURES:
            print(" -", f)
        return 1
    print("ALL CORRECTION/VERIFICATION DEMO CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
