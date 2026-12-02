"""End-to-end tests for timeout / recovery 补收 (shift handover).

Covers the task invariants:

* claim returns the dispatch number;
* on-time completion writes only a recovery and re-reports are idempotent;
* completion exactly at the 30-minute deadline is late;
* a late receipt yields both records, timeout before recovery, with the
  timeout stamped at the deadline and the recovery at first registration;
* lazy/bounded reconciliation back-fills timeouts even when nobody queried
  at the deadline or the service was down;
* cursor pagination survives an app restart and drains a downtime backlog
  page by page without one request waiting for the whole batch;
* concurrent in-process reports/queries never duplicate records;
* only dispatches at/after go-live are tracked.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from app.main import create_app

UTC = timezone.utc
T0 = datetime(2026, 12, 2, 10, 0, 0, tzinfo=UTC)
GO_LIVE = "2020-01-01T00:00:00Z"  # far enough back that every simulated day is in scope


class FakeClock:
    """Controllable server clock (whole-second resolution like the app)."""

    def __init__(self, start: datetime = T0):
        self.now_dt = start

    def __call__(self) -> datetime:
        return self.now_dt

    def advance(self, minutes: int = 0, seconds: int = 0) -> datetime:
        self.now_dt += timedelta(minutes=minutes, seconds=seconds)
        return self.now_dt

    def iso(self) -> str:
        return self.now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.fixture()
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture()
def client(tmp_path, clock: FakeClock) -> TestClient:
    app = create_app(
        db_path=str(tmp_path / "track.db"),
        clock=clock,
        go_live_at=GO_LIVE,
        sweep_interval=0,  # deterministic tests drive reconciliation explicitly
        reconcile_batch=5,
    )
    with TestClient(app) as c:
        yield c


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def make_utc_site(client: TestClient, code: str) -> int:
    """A full-day UTC window so any simulated instant is claimable."""
    r = client.post(
        "/sites",
        json={
            "code": code,
            "name": f"UTC vault {code}",
            "timezone": "UTC",
            "window_start": "00:00",
            "window_end": "23:59",
        },
    )
    assert r.status_code == 201, r.text
    return r.json()["id"]


def claim_at(client: TestClient, at: datetime, code: str | None = None) -> dict:
    if code is not None:
        make_utc_site(client, code)
    r = client.post("/claims", params={"at": iso(at)})
    assert r.status_code == 200, r.text
    return r.json()


def record_types(body: dict) -> list[str]:
    return [r["record_type"] for r in body["records"]]


# ------------------------------------------------------------------- claim no.

def test_claim_returns_dispatch_number(client: TestClient, clock: FakeClock):
    task = claim_at(client, clock.now_dt, code="num-site")
    assert isinstance(task["dispatch_id"], int)
    assert task["dispatch_id"] > 0
    assert task["dispatch_no"] == f"DISP-{task['dispatch_id']:08d}"

    listed = client.get("/dispatches").json()
    match = [d for d in listed if d["dispatch_id"] == task["dispatch_id"]]
    assert len(match) == 1
    assert match[0]["dispatch_no"] == task["dispatch_no"]


# ------------------------------------------------------------- on-time path

def test_on_time_completion_only_recovery_and_replay_keeps_first_time(
    client: TestClient, clock: FakeClock
):
    task = claim_at(client, clock.now_dt, code="ontime-site")
    did, dno = task["dispatch_id"], task["dispatch_no"]

    clock.advance(minutes=5)
    r1 = client.post(f"/dispatches/{did}/complete")
    assert r1.status_code == 200, r1.text
    body = r1.json()
    assert body["tracked"] is True
    assert body["late"] is False
    assert body["idempotent_replay"] is False
    assert record_types(body) == ["recovery"]
    assert body["registered_at_utc"] == clock.iso()
    recovery_at = body["registered_at_utc"]
    assert body["deadline_at_utc"] == iso(T0 + timedelta(minutes=30))

    # Re-report using the display number and a later server time.
    clock.advance(minutes=2)
    r2 = client.post(f"/dispatches/{dno}/complete")
    assert r2.status_code == 200, r2.text
    replay = r2.json()
    assert replay["idempotent_replay"] is True
    assert replay["registered_at_utc"] == recovery_at  # first registration wins
    assert record_types(replay) == ["recovery"]

    trail = client.get(f"/dispatches/{did}/records").json()
    assert record_types(trail) == ["recovery"]
    rec = trail["records"][0]
    assert rec["dispatch_no"] == dno
    assert rec["site_code"] == task["site_code"]
    assert rec["occurred_at_utc"] == recovery_at

    # Even a sweep well after the deadline must not add a timeout for an
    # on-time completion (recovery strictly before deadline).
    clock.advance(minutes=30)
    sweep = client.post("/records/reconcile").json()
    assert sweep["timeouts_created"] == 0
    trail2 = client.get(f"/dispatches/{did}/records").json()
    assert record_types(trail2) == ["recovery"]


# ------------------------------------------------------------- boundary rule

def test_completion_exactly_at_deadline_counts_as_late(
    client: TestClient, clock: FakeClock
):
    task = claim_at(client, clock.now_dt, code="boundary-exact")
    did = task["dispatch_id"]
    clock.advance(minutes=30)  # == dispatched + 30m exactly

    body = client.post(f"/dispatches/{did}/complete").json()
    assert body["late"] is True
    assert body["deadline_at_utc"] == "2026-12-02T10:30:00Z"
    assert record_types(body) == ["timeout", "recovery"]
    timeout_rec, recovery_rec = body["records"]
    # Timeout is stamped with the deadline; recovery with first registration.
    assert timeout_rec["record_type"] == "timeout"
    assert timeout_rec["occurred_at_utc"] == "2026-12-02T10:30:00Z"
    assert recovery_rec["occurred_at_utc"] == clock.iso() == "2026-12-02T10:30:00Z"
    # Timeout precedes recovery both in the type ordering and the sequence.
    assert timeout_rec["sequence"] < recovery_rec["sequence"]
    assert timeout_rec["site_code"] == task["site_code"]
    assert timeout_rec["dispatch_id"] == did


def test_completion_one_second_before_deadline_is_on_time(
    client: TestClient, clock: FakeClock
):
    task = claim_at(client, clock.now_dt, code="boundary-early")
    clock.advance(minutes=29, seconds=59)
    body = client.post(f"/dispatches/{task['dispatch_id']}/complete").json()
    assert body["late"] is False
    assert record_types(body) == ["recovery"]


# ------------------------------------------------------------- late receipt

def test_late_receipt_without_prior_sweep_creates_ordered_pair(
    client: TestClient, clock: FakeClock
):
    task = claim_at(client, clock.now_dt, code="late-pair")
    did = task["dispatch_id"]
    clock.advance(minutes=35)

    body = client.post(f"/dispatches/{did}/complete").json()
    assert body["late"] is True
    assert body["deadline_at_utc"] == "2026-12-02T10:30:00Z"
    assert record_types(body) == ["timeout", "recovery"]
    timeout_rec, recovery_rec = body["records"]
    assert timeout_rec["occurred_at_utc"] == "2026-12-02T10:30:00Z"
    assert recovery_rec["occurred_at_utc"] == clock.iso() == "2026-12-02T10:35:00Z"
    assert timeout_rec["registered_at_utc"] == clock.iso()
    assert recovery_rec["registered_at_utc"] == clock.iso()

    # Many re-reports and sweeps must not duplicate anything.
    for _ in range(5):
        assert client.post(f"/dispatches/{did}/complete").status_code == 200
        assert client.post("/records/reconcile").status_code == 200

    trail = client.get(f"/dispatches/{did}/records").json()
    assert len(trail["records"]) == 2
    assert record_types(trail) == ["timeout", "recovery"]

    feed = client.get("/records", params={"reconcile": "false"}).json()
    mine = [i for i in feed["items"] if i["dispatch_id"] == did]
    assert len(mine) == 2


def test_timeout_can_be_backfilled_by_sweep_then_late_recovery_follows(
    client: TestClient, clock: FakeClock
):
    task = claim_at(client, clock.now_dt, code="sweep-first")
    did = task["dispatch_id"]

    # Deadline passes while nobody queries and (simulated) service is down.
    clock.advance(minutes=31)
    sweep = client.post("/records/reconcile").json()
    assert sweep["scanned"] == 1
    assert sweep["timeouts_created"] == 1
    assert sweep["pending_timeouts"] == 0

    trail = client.get(f"/dispatches/{did}/records").json()
    assert record_types(trail) == ["timeout"]
    assert trail["records"][0]["occurred_at_utc"] == "2026-12-02T10:30:00Z"

    # Sweeping again is a no-op.
    again = client.post("/records/reconcile").json()
    assert again["timeouts_created"] == 0

    # The backup program finally reports: recovery is appended after the
    # already-collected timeout, still in the right order.
    body = client.post(f"/dispatches/{did}/complete").json()
    assert record_types(body) == ["timeout", "recovery"]
    assert body["records"][0]["occurred_at_utc"] == "2026-12-02T10:30:00Z"
    assert body["records"][1]["occurred_at_utc"] == clock.iso()


# ------------------------------------------------------------- cursor paging

def test_cursor_pagination_walks_all_and_resumes_after_restart(
    client: TestClient, tmp_path, clock: FakeClock
):
    svc = client.app.state.service
    # 20 distinct dispatches, all due; sweep creates 20 timeouts; complete 7
    # of them late -> 27 records total.
    for i in range(20):
        svc.create_site(f"bulk-{i:02d}", f"Bulk {i}", "UTC", "00:00", "23:59")
        svc.claim(at=T0 + timedelta(minutes=i))

    clock.advance(minutes=60)
    sweep = svc.reconcile_timeouts(limit=100)
    assert sweep["timeouts_created"] == 20

    # Complete the first seven bulk dispatches through the service with a
    # fixed registration instant.
    dispatches = client.get("/dispatches").json()
    bulk = [d for d in dispatches if d["site_code"].startswith("bulk-")]
    assert len(bulk) == 20
    for d in bulk[:7]:
        res = svc.report_completion(d["dispatch_id"], now=T0 + timedelta(minutes=60))
        assert res["late"] is True

    def walk(c: TestClient, start_cursor: str | None = None):
        cursor = start_cursor
        seqs: list[int] = []
        pages = 0
        for _ in range(50):
            params = {"limit": 10, "reconcile": "false"}
            if cursor:
                params["cursor"] = cursor
            page = c.get("/records", params=params).json()
            seqs.extend(item["sequence"] for item in page["items"])
            pages += 1
            cursor = page["next_cursor"]
            if not page["items"]:
                break
        return seqs, pages

    seqs, pages = walk(client)
    assert len(seqs) == 27
    assert len(seqs) == len(set(seqs))
    assert seqs == sorted(seqs)
    assert pages == 4  # 10 + 10 + 7 + empty probe

    # Grab the cursor after the second page, then simulate a process restart
    # by building a fresh app/handle on the same database file.
    page1 = client.get("/records", params={"limit": 10, "reconcile": "false"}).json()
    page2 = client.get(
        "/records",
        params={"limit": 10, "reconcile": "false", "cursor": page1["next_cursor"]},
    ).json()
    resume_cursor = page2["next_cursor"]
    assert len(page2["items"]) == 10
    # The cursor after page 2 points at the 20th collected sequence; a
    # restarted process must continue with exactly the remaining sequences.
    expected_remaining = seqs[20:]

    db_path = client.app.state.service.db.path
    app2 = create_app(
        db_path=db_path,
        clock=FakeClock(T0 + timedelta(hours=2)),
        go_live_at=GO_LIVE,
        sweep_interval=0,
        reconcile_batch=5,
    )
    with TestClient(app2) as c2:
        rest, _ = walk(c2, start_cursor=resume_cursor)
    assert rest == expected_remaining
    assert len(rest) == 7


def test_bounded_first_page_then_cursor_drains_downtime_backlog(
    client: TestClient, clock: FakeClock
):
    """12 overdue dispatches, no records.  The first page may only back-fill
    one bounded batch (5); cursor pages then drain the rest while a
    completion report is served in the middle."""
    svc = client.app.state.service
    backlog_ids: list[int] = []
    for i in range(12):
        code = f"backlog-{i:02d}"
        svc.create_site(code, code, "UTC", "00:00", "23:59")
        task = svc.claim(at=T0 - timedelta(minutes=60 + i * 10))
        backlog_ids.append(task["dispatch_id"])

    # First handover page: page-sized bounded reconcile batch = 5.
    started = time.monotonic()
    first = client.get("/records", params={"limit": 5}).json()
    elapsed = time.monotonic() - started
    assert elapsed < 10
    assert first["reconciled"]["timeouts_created"] == 5
    assert first["reconciled"]["pending_timeouts"] == 7
    assert len(first["items"]) == 5

    # While the backlog is still draining, the backup program reports one
    # not-yet-swept dispatch (the newest, backlog-00) by number.
    mid_id = backlog_ids[0]
    complete = client.post(f"/dispatches/{mid_id}/complete")
    assert complete.status_code == 200, complete.text
    cb = complete.json()
    assert cb["late"] is True
    assert record_types(cb) == ["timeout", "recovery"]

    # Keep paging with cursors until the log is exhausted.
    cursor = first["next_cursor"]
    collected: list[int] = [i["sequence"] for i in first["items"]]
    for _ in range(100):
        params = {"limit": 5}
        if cursor:
            params["cursor"] = cursor
        page = client.get("/records", params=params).json()
        collected.extend(i["sequence"] for i in page["items"])
        cursor = page["next_cursor"]
        if not page["items"]:
            break

    # 12 timeout rows + 1 recovery row, every sequence exactly once.
    assert sorted(collected) == list(range(1, 14))
    assert len(set(collected)) == 13

    # Every backlog dispatch has exactly one timeout; the reported one also
    # has exactly one recovery.
    conn = sqlite3.connect(client.app.state.service.db.path)
    try:
        timeout_count = conn.execute(
            "SELECT COUNT(*) FROM backup_records WHERE record_type='timeout'"
        ).fetchone()[0]
        recovery_count = conn.execute(
            "SELECT COUNT(*) FROM backup_records WHERE record_type='recovery'"
        ).fetchone()[0]
        dupes = conn.execute(
            """
            SELECT dispatch_id, record_type, COUNT(*) c
              FROM backup_records
             GROUP BY dispatch_id, record_type
            HAVING c > 1
            """
        ).fetchall()
    finally:
        conn.close()
    assert timeout_count == 12
    assert recovery_count == 1
    assert dupes == []


# ------------------------------------------------------------- concurrency

def test_concurrent_reports_and_queries_in_process_no_duplicates(
    client: TestClient, clock: FakeClock
):
    task = claim_at(client, clock.now_dt - timedelta(hours=2), code="race-site")
    did = task["dispatch_id"]
    errors: list[str] = []
    barrier = threading.Barrier(12)

    def report_worker() -> None:
        barrier.wait()
        for _ in range(20):
            r = client.post(f"/dispatches/{did}/complete")
            if r.status_code != 200:
                errors.append(f"report {r.status_code}: {r.text}")

    def query_worker() -> None:
        barrier.wait()
        for _ in range(20):
            client.get("/records", params={"reconcile": "false"})
            client.post("/records/reconcile")

    threads = [threading.Thread(target=report_worker) for _ in range(6)]
    threads += [threading.Thread(target=query_worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    assert not any(t.is_alive() for t in threads)
    assert errors == []

    trail = client.get(f"/dispatches/{did}/records").json()
    assert record_types(trail) == ["timeout", "recovery"]
    conn = sqlite3.connect(client.app.state.service.db.path)
    try:
        counts = dict(
            conn.execute(
                "SELECT record_type, COUNT(*) FROM backup_records WHERE dispatch_id=? GROUP BY record_type",
                (did,),
            ).fetchall()
        )
    finally:
        conn.close()
    assert counts == {"timeout": 1, "recovery": 1}


# ------------------------------------------------------------- filters/errors

def test_records_filters_by_type_and_dispatch(client: TestClient, clock: FakeClock):
    t1 = claim_at(client, clock.now_dt - timedelta(minutes=40), code="filter-1")
    t2 = claim_at(client, clock.now_dt - timedelta(minutes=40), code="filter-2")
    # Both claims land on distinct UTC sites created by claim_at; advance the
    # shared clock so report registration is late for both.
    clock.advance(minutes=45)
    client.post(f"/dispatches/{t1['dispatch_id']}/complete")
    client.post(f"/dispatches/{t2['dispatch_id']}/complete")

    timeouts = client.get("/records", params={"type": "timeout", "reconcile": "false"}).json()
    assert all(i["record_type"] == "timeout" for i in timeouts["items"])
    assert {i["dispatch_id"] for i in timeouts["items"]} == {
        t1["dispatch_id"],
        t2["dispatch_id"],
    }

    only_t1 = client.get(
        "/records", params={"dispatch_id": t1["dispatch_id"], "reconcile": "false"}
    ).json()
    assert {i["dispatch_id"] for i in only_t1["items"]} == {t1["dispatch_id"]}
    assert record_types({"records": only_t1["items"]}) == ["timeout", "recovery"]


def test_error_cases(client: TestClient):
    assert client.post("/dispatches/nope/complete").status_code == 400
    assert client.post("/dispatches/999999/complete").status_code == 404
    assert client.get("/dispatches/999999/records").status_code == 404
    assert client.get("/records", params={"cursor": "not-a-cursor"}).status_code == 400
    assert client.get("/records", params={"type": "bogus"}).status_code == 400
    assert client.get("/records", params={"limit": 9999}).status_code == 422


def test_admin_tracking_endpoint(client: TestClient):
    info = client.get("/admin/tracking").json()
    assert info["timeout_after_minutes"] == 30
    assert info["go_live_at_utc"] == GO_LIVE
    ok = client.put("/admin/tracking", json={"go_live_at": "2026-06-01T00:00:00Z"})
    assert ok.status_code == 200
    assert ok.json()["go_live_at_utc"] == "2026-06-01T00:00:00Z"
    bad = client.put("/admin/tracking", json={"go_live_at": "not-a-time"})
    assert bad.status_code == 400


# ------------------------------------------------------------- go-live scope

def test_dispatches_before_go_live_are_not_tracked(tmp_path):
    # Default go-live = first boot (real now, 2026-12); a 2020 dispatch is
    # therefore outside the tracking scope.
    app = create_app(db_path=str(tmp_path / "legacy.db"), sweep_interval=0)
    with TestClient(app) as c:
        make_utc_site(c, "legacy-utc")
        r = c.post("/claims", params={"at": "2020-01-01T12:00:00Z"})
        assert r.status_code == 200, r.text
        did = r.json()["dispatch_id"]

        done = c.post(f"/dispatches/{did}/complete").json()
        assert done["tracked"] is False
        assert done["records"] == []

        sweep = c.post("/records/reconcile").json()
        assert sweep["timeouts_created"] == 0
        page = c.get("/records").json()
        assert page["items"] == []
        trail = c.get(f"/dispatches/{did}/records").json()
        assert trail["tracked"] is False
        assert trail["records"] == []
