"""Business logic: window materialization, claiming, window edits, and the
timeout/recovery collection (补收) for dispatched backups."""

from __future__ import annotations

import sqlite3
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

from .db import Database
from .scheduling import (
    compute_segments,
    format_utc,
    get_timezone,
    hhmm,
    local_date_at,
    parse_hhmm,
)
from .tracking import (
    DEFAULT_PAGE_LIMIT,
    DEFAULT_RECONCILE_BATCH,
    DEFAULT_TIMEOUT_MINUTES,
    MAX_RECONCILE_LIMIT,
    MAX_PAGE_LIMIT,
    RECORD_TYPES,
    RECOVERY,
    TIMEOUT,
    decode_cursor,
    deadline_for,
    encode_cursor,
    format_dispatch_no,
    is_late,
    normalize_instant,
    parse_dispatch_ref,
    parse_utc_instant,
    record_dict,
)

UTC = timezone.utc
WINDOW_FLOOR_MIN = 1  # a window must contain at least one minute

GO_LIVE_KEY = "go_live_at"


def now_utc() -> datetime:
    return datetime.now(tz=UTC).replace(microsecond=0)


def validate_window(start_min: int, end_min: int) -> None:
    if not (0 <= start_min < end_min <= 24 * 60):
        raise ValueError(
            "window must satisfy 0 <= start < end <= 24:00 and not cross midnight"
        )
    if end_min - start_min < WINDOW_FLOOR_MIN:
        raise ValueError("window must be at least one minute long")


class Service:
    def __init__(
        self,
        db: Database,
        *,
        clock=None,
        timeout_minutes: int = DEFAULT_TIMEOUT_MINUTES,
        reconcile_batch: int = DEFAULT_RECONCILE_BATCH,
    ):
        self.db = db
        # Clock seam: production uses the real UTC clock; tests inject a
        # controllable clock to exercise the exact 30-minute boundary.
        self._clock = clock or now_utc
        self.timeout_minutes = int(timeout_minutes)
        if self.timeout_minutes < 1:
            raise ValueError("timeout_minutes must be >= 1")
        self.reconcile_batch = int(reconcile_batch)
        if self.reconcile_batch < 1:
            raise ValueError("reconcile_batch must be >= 1")

    def now(self) -> datetime:
        """The server-side current instant (whole-second UTC)."""
        instant = self._clock()
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=UTC)
        return instant.astimezone(UTC).replace(microsecond=0)

    # ------------------------------------------------------------- go-live

    def _meta_get(self, key: str) -> str | None:
        with self.db.connection() as conn:
            row = conn.execute(
                "SELECT value FROM system_meta WHERE key = ?", (key,)
            ).fetchone()
        return row["value"] if row is not None else None

    def _meta_set(self, key: str, value: str) -> None:
        with self.db.lock, self.db.connection() as conn:
            conn.execute(
                """
                INSERT INTO system_meta (key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value = excluded.value, updated_at = excluded.updated_at
                """,
                (key, value, format_utc(self.now())),
            )

    def get_go_live(self) -> str:
        """Tracking cutoff (fixed-width UTC).

        The first time the tracking feature runs against a database the
        cutoff is stamped at the current server instant — the real go-live
        moment; later deployments/restarts keep the persisted value.
        """
        existing = self._meta_get(GO_LIVE_KEY)
        if existing is not None:
            return existing
        ts = format_utc(self.now())
        self._meta_set(GO_LIVE_KEY, ts)
        return ts

    def set_go_live(self, value: str | datetime) -> str:
        ts = format_utc(normalize_instant(value))
        self._meta_set(GO_LIVE_KEY, ts)
        return ts

    def tracking_info(self) -> dict:
        return {
            "go_live_at_utc": self.get_go_live(),
            "timeout_after_minutes": self.timeout_minutes,
            "reconcile_batch": self.reconcile_batch,
        }

    def _is_tracked(self, dispatched_utc: str) -> bool:
        return dispatched_utc >= self.get_go_live()

    # ------------------------------------------------------------------ sites

    def create_site(
        self, code: str, name: str, timezone_name: str, start: str, end: str
    ) -> dict:
        tz = get_timezone(timezone_name)  # raises ValueError on unknown zone
        start_min, end_min = parse_hhmm(start), parse_hhmm(end)
        validate_window(start_min, end_min)
        ts = format_utc(self.now())
        with self.db.lock, self.db.connection() as conn:
            try:
                cur = conn.execute(
                    """
                    INSERT INTO sites
                        (code, name, timezone, start_min, end_min, window_ver,
                         updated_at)
                    VALUES (?, ?, ?, ?, ?, 1, ?)
                    """,
                    (code, name, timezone_name, start_min, end_min, ts),
                )
            except sqlite3.IntegrityError as exc:
                raise ValueError(f"site code {code!r} already exists") from exc
            site_id = cur.lastrowid
        return self.get_site(site_id)

    def list_sites(self) -> list[dict]:
        with self.db.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM sites ORDER BY code"
            ).fetchall()
        return [_site_dict(row) for row in rows]

    def get_site(self, site_id: int) -> dict:
        with self.db.connection() as conn:
            row = conn.execute(
                "SELECT * FROM sites WHERE id = ?", (site_id,)
            ).fetchone()
        if row is None:
            raise KeyError(f"site {site_id} not found")
        return _site_dict(row)

    def update_window(self, site_id: int, start: str, end: str) -> dict:
        """Commit a new minute-granular window.

        Already dispatched tasks are untouched.  Materialized days from the
        current local day onward are invalidated so the next claim (or
        schedule view) regenerates them from the new window; past days keep
        the segments that were in force at the time.
        """
        start_min, end_min = parse_hhmm(start), parse_hhmm(end)
        validate_window(start_min, end_min)
        ts = format_utc(self.now())
        with self.db.lock, self.db.connection() as conn:
            row = conn.execute(
                "SELECT * FROM sites WHERE id = ?", (site_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"site {site_id} not found")
            conn.execute(
                """
                UPDATE sites
                   SET start_min = ?, end_min = ?,
                       window_ver = window_ver + 1, updated_at = ?
                 WHERE id = ?
                """,
                (start_min, end_min, ts, site_id),
            )
            today = local_date_at(
                self.now(), get_timezone(row["timezone"])
            ).isoformat()
            conn.execute(
                "DELETE FROM window_segments WHERE site_id = ? AND local_date >= ?",
                (site_id, today),
            )
            conn.execute(
                "DELETE FROM daily_windows WHERE site_id = ? AND local_date >= ?",
                (site_id, today),
            )
        return self.get_site(site_id)

    # ------------------------------------------------------------- materialize

    def ensure_day(
        self, conn: sqlite3.Connection, site: sqlite3.Row, day: date
    ) -> sqlite3.Row:
        """Make sure (site, day) is materialized for the current window ver."""
        day_str = day.isoformat()
        row = conn.execute(
            "SELECT * FROM daily_windows WHERE site_id = ? AND local_date = ?",
            (site["id"], day_str),
        ).fetchone()
        if row is not None and row["window_ver"] == site["window_ver"]:
            return row

        tz = get_timezone(site["timezone"])
        segments = compute_segments(
            tz, day, site["start_min"], site["end_min"]
        )
        if row is not None:  # stale version: replace
            conn.execute(
                "DELETE FROM window_segments WHERE site_id = ? AND local_date = ?",
                (site["id"], day_str),
            )
            conn.execute(
                "DELETE FROM daily_windows WHERE site_id = ? AND local_date = ?",
                (site["id"], day_str),
            )
        status = "open" if segments else "skipped"
        conn.execute(
            """
            INSERT INTO daily_windows
                (site_id, local_date, window_ver, status)
            VALUES (?, ?, ?, ?)
            """,
            (site["id"], day_str, site["window_ver"], status),
        )
        for seg_index, seg_start, seg_end in segments:
            conn.execute(
                """
                INSERT INTO window_segments
                    (site_id, local_date, seg_index, start_utc, end_utc)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    site["id"],
                    day_str,
                    seg_index,
                    format_utc(seg_start),
                    format_utc(seg_end),
                ),
            )
        return conn.execute(
            "SELECT * FROM daily_windows WHERE site_id = ? AND local_date = ?",
            (site["id"], day_str),
        ).fetchone()

    def ensure_current_days(self, conn: sqlite3.Connection, at: datetime) -> None:
        """Materialize today's local window for every site (set-based claim)."""
        sites = conn.execute("SELECT * FROM sites").fetchall()
        for site in sites:
            tz = get_timezone(site["timezone"])
            day = local_date_at(at, tz)
            self.ensure_day(conn, site, day)

    # ------------------------------------------------------------------ claim

    def claim(self, at: datetime | None = None) -> dict | None:
        """Hand out one task: an in-window site not dispatched on its local day.

        The selection itself is one indexed SQL query over materialized
        segments — no per-site scanning by the caller.  A single
        ``BEGIN IMMEDIATE`` transaction plus the UNIQUE(site_id, local_date)
        index makes concurrent claims safe; losing the race (or finding
        nothing) returns ``None``.

        The returned ``dispatch_id`` / ``dispatch_no`` is the 派发编号 the
        backup program must later report completion with.
        """
        instant = (at if at is not None else self.now()).astimezone(UTC)
        instant = instant.replace(microsecond=0)
        now_str = format_utc(instant)
        # Manual transaction control (BEGIN IMMEDIATE), so the connection is
        # opened explicitly and closed in finally instead of via the context
        # manager, which would double-manage the transaction.
        with self.db.lock:
            conn = self.db.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    self.ensure_current_days(conn, instant)
                    row = conn.execute(
                        """
                        SELECT s.id AS site_id, s.code, s.name, s.timezone,
                               s.start_min, s.end_min, ws.local_date,
                               ws.seg_index, ws.start_utc, ws.end_utc
                          FROM window_segments ws
                          JOIN sites s ON s.id = ws.site_id
                         WHERE ws.start_utc <= ? AND ? < ws.end_utc
                           AND NOT EXISTS (
                                 SELECT 1 FROM dispatches d
                                  WHERE d.site_id = ws.site_id
                                    AND d.local_date = ws.local_date
                           )
                         ORDER BY ws.start_utc, ws.site_id, ws.seg_index
                         LIMIT 1
                        """,
                        (now_str, now_str),
                    ).fetchone()
                    if row is None:
                        conn.execute("COMMIT")
                        return None
                    dispatch_id: int
                    try:
                        cur = conn.execute(
                            """
                            INSERT INTO dispatches
                                (site_id, local_date, dispatched_utc,
                                 start_min, end_min)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (
                                row["site_id"],
                                row["local_date"],
                                now_str,
                                row["start_min"],
                                row["end_min"],
                            ),
                        )
                        dispatch_id = cur.lastrowid
                    except sqlite3.IntegrityError:
                        # Another worker won the race (e.g. separate process).
                        conn.execute("ROLLBACK")
                        return None
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
            finally:
                conn.close()
        return {
            "dispatch_id": dispatch_id,
            "dispatch_no": format_dispatch_no(dispatch_id),
            "site_id": row["site_id"],
            "site_code": row["code"],
            "site_name": row["name"],
            "timezone": row["timezone"],
            "local_date": row["local_date"],
            "segment_index": row["seg_index"],
            "window_start": hhmm(row["start_min"]),
            "window_end": hhmm(row["end_min"]),
            "segment_start_utc": row["start_utc"],
            "segment_end_utc": row["end_utc"],
            "dispatched_at_utc": now_str,
        }

    # ------------------------------------------------------------------ views

    def list_dispatches(
        self, site_id: int | None = None, local_date: str | None = None
    ) -> list[dict]:
        clauses, params = [], []
        if site_id is not None:
            clauses.append("d.site_id = ?")
            params.append(site_id)
        if local_date is not None:
            # validate format
            date.fromisoformat(local_date)
            clauses.append("d.local_date = ?")
            params.append(local_date)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self.db.connection() as conn:
            rows = conn.execute(
                f"""
                SELECT d.*, s.code AS site_code, s.name AS site_name,
                       s.timezone
                  FROM dispatches d
                  JOIN sites s ON s.id = d.site_id
                {where}
                 ORDER BY d.dispatched_utc, d.id
                """,
                params,
            ).fetchall()
        return [
            {
                "dispatch_id": r["id"],
                "dispatch_no": format_dispatch_no(r["id"]),
                "site_id": r["site_id"],
                "site_code": r["site_code"],
                "site_name": r["site_name"],
                "timezone": r["timezone"],
                "local_date": r["local_date"],
                "dispatched_at_utc": r["dispatched_utc"],
                "window_start": hhmm(r["start_min"]),
                "window_end": hhmm(r["end_min"]),
            }
            for r in rows
        ]

    def day_schedule(self, site_id: int, day: date) -> dict:
        """Inspect the materialized window for one site/local day (for demos)."""
        with self.db.lock, self.db.connection() as conn:
            site = conn.execute(
                "SELECT * FROM sites WHERE id = ?", (site_id,)
            ).fetchone()
            if site is None:
                raise KeyError(f"site {site_id} not found")
            dw = self.ensure_day(conn, site, day)
            segs = conn.execute(
                """
                SELECT seg_index, start_utc, end_utc
                  FROM window_segments
                 WHERE site_id = ? AND local_date = ?
                 ORDER BY seg_index
                """,
                (site_id, day.isoformat()),
            ).fetchall()
        return {
            "site_id": site["id"],
            "site_code": site["code"],
            "timezone": site["timezone"],
            "local_date": day.isoformat(),
            "window_start": hhmm(site["start_min"]),
            "window_end": hhmm(site["end_min"]),
            "window_version": site["window_ver"],
            "status": dw["status"],
            "segments": [
                {
                    "segment_index": r["seg_index"],
                    "start_utc": r["start_utc"],
                    "end_utc": r["end_utc"],
                }
                for r in segs
            ],
        }

    # ------------------------------------------------------------- tracking

    def _get_dispatch_row(self, conn: sqlite3.Connection, dispatch_id: int) -> sqlite3.Row | None:
        return conn.execute(
            """
            SELECT d.*, s.code AS site_code, s.name AS site_name
              FROM dispatches d
              JOIN sites s ON s.id = d.site_id
             WHERE d.id = ?
            """,
            (dispatch_id,),
        ).fetchone()

    @staticmethod
    def _insert_record_if_absent(
        conn: sqlite3.Connection,
        *,
        dispatch_id: int,
        site_id: int,
        site_code: str,
        dispatch_no: str,
        record_type: str,
        occurred_at_utc: str,
        registered_at_utc: str,
    ) -> bool:
        """Insert one record unless (dispatch, type) already exists.

        Callers hold a ``BEGIN IMMEDIATE`` write lock, so the existence check
        and insert are serialized against every other process/thread; the
        UNIQUE(dispatch_id, record_type) index remains the hard backstop and
        an IntegrityError is treated as "already present".
        """
        exists = conn.execute(
            """
            SELECT 1 FROM backup_records
             WHERE dispatch_id = ? AND record_type = ?
            """,
            (dispatch_id, record_type),
        ).fetchone()
        if exists is not None:
            return False
        try:
            cur = conn.execute(
                """
                INSERT INTO backup_records
                    (dispatch_id, site_id, site_code, dispatch_no, record_type,
                     occurred_at_utc, registered_at_utc)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    dispatch_id,
                    site_id,
                    site_code,
                    dispatch_no,
                    record_type,
                    occurred_at_utc,
                    registered_at_utc,
                ),
            )
            return (cur.rowcount or 0) > 0
        except sqlite3.IntegrityError:
            return False

    def _records_for_dispatch(self, dispatch_id: int) -> list[dict]:
        with self.db.connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM backup_records
                 WHERE dispatch_id = ?
                 ORDER BY CASE record_type WHEN 'timeout' THEN 0 ELSE 1 END, id
                """,
                (dispatch_id,),
            ).fetchall()
        return [record_dict(r) for r in rows]

    def dispatch_records(self, dispatch_ref: str | int) -> dict:
        """The timeout + recovery trail for one dispatch, timeout first."""
        try:
            dispatch_id = parse_dispatch_ref(dispatch_ref)
        except ValueError as exc:
            raise ValueError(str(exc)) from exc
        go_live = self.get_go_live()
        with self.db.connection() as conn:
            d = self._get_dispatch_row(conn, dispatch_id)
            if d is None:
                raise KeyError(f"dispatch {dispatch_ref!r} not found")
            deadline_str = format_utc(
                deadline_for(d["dispatched_utc"], self.timeout_minutes)
            )
            tracked = d["dispatched_utc"] >= go_live
        return {
            "dispatch_id": d["id"],
            "dispatch_no": format_dispatch_no(d["id"]),
            "site_id": d["site_id"],
            "site_code": d["site_code"],
            "site_name": d["site_name"],
            "local_date": d["local_date"],
            "dispatched_at_utc": d["dispatched_utc"],
            "deadline_at_utc": deadline_str,
            "tracked": tracked,
            "records": self._records_for_dispatch(d["id"]),
        }

    def report_completion(
        self, dispatch_ref: str | int, *, now: datetime | None = None
    ) -> dict:
        """Register a backup completion reported by dispatch number.

        The server clock at the *first* registration is the authoritative
        recovery time.  Repeated reports (or concurrent reports from another
        process) are idempotent: the stored recovery is never rewritten and
        no duplicate row is ever inserted.  When the first registration is at
        or after the deadline the timeout row is ensured in the same short
        transaction, so a late receipt makes both records queryable together
        with timeout ordered first.

        Dispatches older than the configured go-live are outside the tracking
        scope: the report is accepted but no tracking records are written.
        """
        try:
            dispatch_id = parse_dispatch_ref(dispatch_ref)
        except ValueError as exc:
            raise ValueError(str(exc)) from exc
        # Resolve the tracking cutoff before opening the write transaction so
        # go-live seeding (a separate short connection) cannot nest a write
        # inside the BEGIN IMMEDIATE transaction below.
        go_live = self.get_go_live()

        reg_dt = (now if now is not None else self.now()).astimezone(UTC)
        reg_dt = reg_dt.replace(microsecond=0)
        reg_str = format_utc(reg_dt)

        with self.db.lock:
            conn = self.db.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    d = self._get_dispatch_row(conn, dispatch_id)
                    if d is None:
                        # Raised into the handler below, which rolls back.
                        raise KeyError(f"dispatch {dispatch_ref!r} not found")

                    deadline_dt = deadline_for(
                        d["dispatched_utc"], self.timeout_minutes
                    )
                    deadline_str = format_utc(deadline_dt)
                    tracked = d["dispatched_utc"] >= go_live

                    first_registration = False
                    timeout_created = False
                    late = False
                    recovery_at_str: str | None = None

                    if tracked:
                        existing_recovery = conn.execute(
                            """
                            SELECT occurred_at_utc FROM backup_records
                             WHERE dispatch_id = ? AND record_type = ?
                            """,
                            (d["id"], RECOVERY),
                        ).fetchone()
                        # The authoritative recovery time is the first
                        # registration; a brand-new report is registered now.
                        recovery_at_str = (
                            existing_recovery["occurred_at_utc"]
                            if existing_recovery is not None
                            else reg_str
                        )
                        late = is_late(recovery_at_str, deadline_str)
                        dispatch_no = format_dispatch_no(d["id"])

                        # For a late receipt ensure the timeout row first, so
                        # the registration sequence itself orders timeout
                        # before recovery for a freshly created pair.
                        if late:
                            timeout_created = self._insert_record_if_absent(
                                conn,
                                dispatch_id=d["id"],
                                site_id=d["site_id"],
                                site_code=d["site_code"],
                                dispatch_no=dispatch_no,
                                record_type=TIMEOUT,
                                occurred_at_utc=deadline_str,
                                registered_at_utc=reg_str,
                            )

                        first_registration = self._insert_record_if_absent(
                            conn,
                            dispatch_id=d["id"],
                            site_id=d["site_id"],
                            site_code=d["site_code"],
                            dispatch_no=dispatch_no,
                            record_type=RECOVERY,
                            occurred_at_utc=reg_str,
                            registered_at_utc=reg_str,
                        )
                        # Re-read the authoritative time (a concurrent winner
                        # may have registered the recovery first).
                        recovery_row = conn.execute(
                            """
                            SELECT occurred_at_utc FROM backup_records
                             WHERE dispatch_id = ? AND record_type = ?
                            """,
                            (d["id"], RECOVERY),
                        ).fetchone()
                        recovery_at_str = recovery_row["occurred_at_utc"]
                        late = is_late(recovery_at_str, deadline_str)
                    conn.execute("COMMIT")
                except Exception:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                    raise
            finally:
                conn.close()

        if not tracked:
            return {
                "dispatch_id": d["id"],
                "dispatch_no": format_dispatch_no(d["id"]),
                "site_id": d["site_id"],
                "site_code": d["site_code"],
                "local_date": d["local_date"],
                "tracked": False,
                "deadline_at_utc": deadline_str,
                "registered_at_utc": None,
                "late": None,
                "idempotent_replay": True,
                "records": [],
            }

        records = self._records_for_dispatch(d["id"])
        return {
            "dispatch_id": d["id"],
            "dispatch_no": format_dispatch_no(d["id"]),
            "site_id": d["site_id"],
            "site_code": d["site_code"],
            "local_date": d["local_date"],
            "tracked": True,
            "deadline_at_utc": deadline_str,
            # Authoritative first registration time (never moved by replays).
            "registered_at_utc": recovery_at_str,
            "late": late,
            "idempotent_replay": not first_registration,
            "timeout_created_this_call": timeout_created,
            "records": records,
        }

    def _due_timeout_predicate(self, go_live: str, now_str: str) -> tuple[str, list]:
        """SQL fragment selecting tracked, due dispatches missing a timeout
        and without an on-time recovery.  Deadline arithmetic is done in SQL
        on our fixed-width UTC strings (lexicographic order == chronological).
        """
        thr = self.timeout_minutes
        fragment = """
               d.dispatched_utc >= ?
           AND d.dispatched_utc <=
               strftime('%Y-%m-%dT%H:%M:%SZ', ?, ?)
           AND NOT EXISTS (
                 SELECT 1 FROM backup_records r
                  WHERE r.dispatch_id = d.id AND r.record_type = 'timeout'
           )
           AND NOT EXISTS (
                 SELECT 1 FROM backup_records r
                  WHERE r.dispatch_id = d.id AND r.record_type = 'recovery'
                    AND r.occurred_at_utc <
                        strftime('%Y-%m-%dT%H:%M:%SZ', d.dispatched_utc, ?)
           )
        """
        params = [go_live, now_str, f"-{thr} minutes", f"+{thr} minutes"]
        return fragment, params

    def reconcile_timeouts(
        self, *, now: datetime | None = None, limit: int | None = None
    ) -> dict:
        """Back-fill timeout records for one bounded batch of due dispatches.

        This is the 补收 sweep: it works even when nobody queried at the
        deadline and even after a downtime, because the timeout timestamp is
        recomputed as the historical deadline.  The batch cap keeps each call
        short so a large backlog can be drained page by page / by the
        background sweeper without blocking report or query requests.

        Idempotent: every insert is preceded by an existence check inside a
        ``BEGIN IMMEDIATE`` write transaction and the
        UNIQUE(dispatch_id, record_type) index is the hard backstop, so
        concurrent sweeps from two processes never create duplicates.
        """
        instant = (now if now is not None else self.now()).astimezone(UTC)
        instant = instant.replace(microsecond=0)
        now_str = format_utc(instant)
        batch = min(int(limit or self.reconcile_batch), MAX_RECONCILE_LIMIT)
        go_live = self.get_go_live()
        where, params = self._due_timeout_predicate(go_live, now_str)

        created = 0
        scanned = 0
        with self.db.lock:
            conn = self.db.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    rows = conn.execute(
                        f"""
                        SELECT d.id AS dispatch_id, d.site_id, d.dispatched_utc,
                               s.code AS site_code
                          FROM dispatches d
                          JOIN sites s ON s.id = d.site_id
                         WHERE {where}
                         ORDER BY d.dispatched_utc, d.id
                         LIMIT ?
                        """,
                        (*params, batch),
                    ).fetchall()
                    scanned = len(rows)
                    for row in rows:
                        deadline_str = format_utc(
                            deadline_for(row["dispatched_utc"], self.timeout_minutes)
                        )
                        inserted = self._insert_record_if_absent(
                            conn,
                            dispatch_id=row["dispatch_id"],
                            site_id=row["site_id"],
                            site_code=row["site_code"],
                            dispatch_no=format_dispatch_no(row["dispatch_id"]),
                            record_type=TIMEOUT,
                            occurred_at_utc=deadline_str,
                            registered_at_utc=now_str,
                        )
                        created += 1 if inserted else 0

                    remaining = conn.execute(
                        f"""
                        SELECT COUNT(*) AS n
                          FROM dispatches d
                          JOIN sites s ON s.id = d.site_id
                         WHERE {where}
                        """,
                        params,
                    ).fetchone()["n"]
                    conn.execute("COMMIT")
                except Exception:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                    raise
            finally:
                conn.close()

        return {
            "at_utc": now_str,
            "batch": batch,
            "scanned": scanned,
            "timeouts_created": created,
            "pending_timeouts": int(remaining),
        }

    def list_records(
        self,
        *,
        cursor: str | None = None,
        limit: int = DEFAULT_PAGE_LIMIT,
        dispatch_id: int | None = None,
        site_id: int | None = None,
        record_type: str | None = None,
        reconcile: bool = True,
    ) -> dict:
        """Cursor page over the record log (registration-id order).

        When ``reconcile`` is true (the handover default), one bounded
        page-sized timeout back-fill batch runs before the read, so a page
        after downtime reflects newly due timeouts without waiting for the
        whole backlog.
        """
        after_id = decode_cursor(cursor)  # ValueError -> HTTP 400 in the route
        if not (1 <= limit <= MAX_PAGE_LIMIT):
            raise ValueError(f"limit must be between 1 and {MAX_PAGE_LIMIT}")
        if record_type is not None and record_type not in RECORD_TYPES:
            raise ValueError(
                f"record_type must be one of {RECORD_TYPES}, got {record_type!r}"
            )

        reconciled = None
        if reconcile:
            reconciled = self.reconcile_timeouts(limit=limit)

        clauses = ["r.id > ?"]
        params: list = [after_id]
        if dispatch_id is not None:
            clauses.append("r.dispatch_id = ?")
            params.append(dispatch_id)
        if site_id is not None:
            clauses.append("r.site_id = ?")
            params.append(site_id)
        if record_type is not None:
            clauses.append("r.record_type = ?")
            params.append(record_type)
        where = " AND ".join(clauses)

        with self.db.connection() as conn:
            rows = conn.execute(
                f"""
                SELECT r.*
                  FROM backup_records r
                 WHERE {where}
                 ORDER BY r.id ASC
                 LIMIT ?
                """,
                (*params, limit + 1),
            ).fetchall()

        has_more = len(rows) > limit
        page_rows = rows[:limit]
        items = [record_dict(r) for r in page_rows]
        next_cursor = encode_cursor(page_rows[-1]["id"]) if page_rows else None
        return {
            "items": items,
            "page_size": limit,
            "cursor": cursor,
            "next_cursor": next_cursor,
            "has_more": has_more,
            "reconciled": reconciled,
        }


def _site_dict(row: sqlite3.Row) -> dict:
    return {
        "id": row["id"],
        "code": row["code"],
        "name": row["name"],
        "timezone": row["timezone"],
        "window_start": hhmm(row["start_min"]),
        "window_end": hhmm(row["end_min"]),
        "window_version": row["window_ver"],
        "updated_at": row["updated_at"],
    }
