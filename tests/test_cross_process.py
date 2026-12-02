"""Cross-process safety: two OS processes share one SQLite database file and
concurrently re-report completions, run reconciliation and page records.

This is the strongest form of the "两个进程共用数据库时，重报和查询并发也不能
产生重复记录" requirement; the in-process thread test lives in
``test_reconciliation.py``.
"""

from __future__ import annotations

import multiprocessing as mp
import sqlite3
from datetime import datetime, timedelta, timezone

from app.db import Database
from app.service import Service
from app.tracking import RECOVERY, TIMEOUT

UTC = timezone.utc


def _setup_db(path: str) -> int:
    db = Database(path)
    db.init()
    svc = Service(db)
    svc.set_go_live("2020-01-01T00:00:00Z")
    svc.create_site("mp-site", "Multi-process vault", "UTC", "00:00", "23:59")
    # A dispatch from two hours ago is well past the 30-minute deadline, so
    # every completion report is a late receipt producing the pair.
    past = datetime.now(tz=UTC) - timedelta(hours=2)
    task = svc.claim(at=past)
    assert task is not None
    return task["dispatch_id"]


def _worker(path: str, dispatch_id: int, barrier, outq, worker_id: int) -> None:
    try:
        db = Database(path)
        svc = Service(db)  # real server clock, default 30-minute threshold
        barrier.wait(timeout=30)
        for _ in range(15):
            # Re-report the same dispatch over and over ...
            svc.report_completion(dispatch_id)
            # ... run the bounded back-fill sweep ...
            svc.reconcile_timeouts(limit=50)
            # ... and page the record log.
            page = svc.list_records(limit=20, reconcile=False)
            assert "items" in page
        outq.put(("ok", worker_id))
    except Exception as exc:  # noqa: BLE001 - reported back to the parent
        outq.put(("error", worker_id, repr(exc)))


def test_two_processes_concurrent_reports_and_sweeps_create_no_duplicates(tmp_path):
    path = str(tmp_path / "multi-process.db")
    dispatch_id = _setup_db(path)

    ctx = mp.get_context("fork")
    barrier = ctx.Barrier(2)
    outq = ctx.Queue()
    procs = [
        ctx.Process(
            target=_worker,
            args=(path, dispatch_id, barrier, outq, worker_id),
            name=f"mp-worker-{worker_id}",
        )
        for worker_id in range(2)
    ]
    for proc in procs:
        proc.start()
    for proc in procs:
        proc.join(timeout=90)

    for proc in procs:
        assert proc.exitcode == 0, f"worker {proc.name} exited {proc.exitcode}"

    results = [outq.get(timeout=10) for _ in procs]
    assert all(r[0] == "ok" for r in results), results

    conn = sqlite3.connect(path)
    try:
        rows = conn.execute(
            """
            SELECT record_type, COUNT(*) AS c
              FROM backup_records
             WHERE dispatch_id = ?
             GROUP BY record_type
            """,
            (dispatch_id,),
        ).fetchall()
        duplicate_groups = conn.execute(
            """
            SELECT dispatch_id, record_type, COUNT(*) AS c
              FROM backup_records
             GROUP BY dispatch_id, record_type
            HAVING c > 1
            """
        ).fetchall()
        sequences = [r[0] for r in conn.execute("SELECT id FROM backup_records")]
    finally:
        conn.close()

    counts = {record_type: count for record_type, count in rows}
    assert counts == {TIMEOUT: 1, RECOVERY: 1}
    assert duplicate_groups == []
    assert len(sequences) == len(set(sequences)) == 2
