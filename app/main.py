"""FastAPI dispatch + timeout/recovery API for daily snapshot backups.

Endpoints
---------
GET  /health
GET  /sites
POST /sites
PATCH /sites/{id}/window
POST /claims                       ?at=2026-11-01T06:45:00Z (demo override)
GET  /dispatches                   ?site_id=&local_date=
GET  /sites/{id}/schedule          ?local_date=2026-11-01 (segment inspection)

Shift-handover tracking (补收):
GET  /admin/tracking               go-live cutoff + timeout window config
PUT  /admin/tracking               {"go_live_at": "2026-12-02T00:00:00Z"}
POST /dispatches/{ref}/complete    backup reports completion by dispatch number
GET  /dispatches/{ref}/records     timeout + recovery trail (timeout first)
GET  /records                      cursor feed (?cursor=&limit=&type=&reconcile=)
POST /records/reconcile            bounded one-batch timeout back-fill trigger
"""

from __future__ import annotations

import logging
import os
import threading
from contextlib import asynccontextmanager
from datetime import date

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .db import Database
from .service import Service, now_utc, parse_utc_instant
from .scheduling import format_utc
from .tracking import (
    DEFAULT_PAGE_LIMIT,
    DEFAULT_RECONCILE_BATCH,
    DEFAULT_TIMEOUT_MINUTES,
    MAX_PAGE_LIMIT,
    MAX_RECONCILE_LIMIT,
)

logger = logging.getLogger("backup-dispatch")

# Container images set BACKUP_DB_PATH=/data explicitly (see Dockerfile);
# a relative default keeps local runs and the test suite writable.
DB_PATH = os.environ.get("BACKUP_DB_PATH", "./data/backups.db")


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError:
        logger.warning("invalid integer env %s=%r, using %s", name, raw, default)
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError:
        logger.warning("invalid float env %s=%r, using %s", name, raw, default)
        return default


DEFAULT_TIMEOUT_MINUTES_CFG = _env_int(
    "BACKUP_TIMEOUT_MINUTES", DEFAULT_TIMEOUT_MINUTES
)
DEFAULT_RECONCILE_BATCH_CFG = _env_int(
    "BACKUP_RECONCILE_BATCH", DEFAULT_RECONCILE_BATCH
)
# Seconds between background drain rounds; 0 disables the sweeper (tests).
DEFAULT_SWEEP_INTERVAL_CFG = _env_float("BACKUP_SWEEP_INTERVAL_SECONDS", 30.0)
DEFAULT_GO_LIVE_AT = os.environ.get("BACKUP_GO_LIVE_AT") or None

SEED_SITES = [
    # code, name, IANA zone, window start, window end
    ("ny-fallback", "New York vault", "America/New_York", "01:30", "02:30"),
    ("eu-fallback", "London vault", "Europe/London", "01:15", "02:15"),
    ("sh-fixed", "Shanghai vault", "Asia/Shanghai", "02:00", "03:00"),
    ("ny-skip", "New York gap vault", "America/New_York", "02:10", "02:50"),
]


# --------------------------------------------------------------------- models

class SiteCreate(BaseModel):
    code: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._-]+$")
    name: str = Field(min_length=1, max_length=128)
    timezone: str = Field(min_length=1, max_length=64)
    window_start: str = Field(description="Local wall clock HH:MM")
    window_end: str = Field(description="Local wall clock HH:MM, same local day")


class WindowUpdate(BaseModel):
    window_start: str
    window_end: str


class TrackingUpdate(BaseModel):
    go_live_at: str = Field(
        description="UTC instant (ISO-8601, Z optional) marking tracking go-live"
    )


# ---------------------------------------------------------------- background

def sweep_loop(service: Service, interval: float, stop: threading.Event) -> None:
    """Drain due timeout batches in the background.

    At startup (and each interval) it processes bounded batches until the
    backlog is clear; every batch is its own short transaction, so report
    and page requests never wait for the whole backlog.  All writes are
    idempotent, so multiple processes running this loop stay safe.
    """
    while not stop.is_set():
        try:
            while not stop.is_set():
                result = service.reconcile_timeouts(limit=service.reconcile_batch)
                if result["timeouts_created"] == 0 or result["pending_timeouts"] == 0:
                    break
        except Exception:  # noqa: BLE001 - the loop must survive a bad batch
            logger.exception("timeout sweep iteration failed")
        if stop.wait(interval):
            break


# ---------------------------------------------------------------- app wiring

def create_app(
    db_path: str = DB_PATH,
    *,
    clock=None,
    timeout_minutes: int | None = None,
    reconcile_batch: int | None = None,
    go_live_at: str | None = None,
    sweep_interval: float | None = None,
) -> FastAPI:
    db = Database(db_path)
    db.init()
    service = Service(
        db,
        clock=clock,
        timeout_minutes=timeout_minutes
        if timeout_minutes is not None
        else DEFAULT_TIMEOUT_MINUTES_CFG,
        reconcile_batch=reconcile_batch
        if reconcile_batch is not None
        else DEFAULT_RECONCILE_BATCH_CFG,
    )
    # Explicit go-live (factory/tests/compose env) is persisted up front.
    effective_go_live = go_live_at if go_live_at is not None else DEFAULT_GO_LIVE_AT
    if effective_go_live:
        try:
            service.set_go_live(effective_go_live)
        except ValueError as exc:
            raise ValueError(f"invalid BACKUP_GO_LIVE_AT: {exc}") from exc

    effective_sweep = (
        sweep_interval if sweep_interval is not None else DEFAULT_SWEEP_INTERVAL_CFG
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # Seed demo sites only on an empty database; restarts keep state.
        if not service.list_sites():
            for code, name, tz, start, end in SEED_SITES:
                service.create_site(code, name, tz, start, end)
        # Stamp the real go-live on first boot of the tracking feature.
        service.get_go_live()

        stop_event = threading.Event()
        sweeper: threading.Thread | None = None
        if effective_sweep and effective_sweep > 0:
            sweeper = threading.Thread(
                target=sweep_loop,
                args=(service, effective_sweep, stop_event),
                name="timeout-sweeper",
                daemon=True,
            )
            sweeper.start()
        try:
            yield
        finally:
            stop_event.set()
            if sweeper is not None:
                sweeper.join(timeout=2)

    app = FastAPI(
        title="Daily snapshot dispatch + timeout/recovery API",
        version="1.1.0",
        lifespan=lifespan,
    )
    app.state.service = service

    @app.get("/health")
    def health():
        return {"status": "ok", "utc_now": format_utc(now_utc())}

    @app.get("/admin/tracking")
    def get_tracking():
        return service.tracking_info()

    @app.put("/admin/tracking")
    def update_tracking(payload: TrackingUpdate):
        try:
            go_live = service.set_go_live(payload.go_live_at)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return service.tracking_info() | {"go_live_at_utc": go_live}

    @app.get("/sites")
    def list_sites():
        return service.list_sites()

    @app.post("/sites", status_code=201)
    def create_site(payload: SiteCreate):
        try:
            return service.create_site(
                payload.code,
                payload.name,
                payload.timezone,
                payload.window_start,
                payload.window_end,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.patch("/sites/{site_id}/window")
    def update_window(site_id: int, payload: WindowUpdate):
        try:
            return service.update_window(
                site_id, payload.window_start, payload.window_end
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/claims")
    def claim(at: str | None = Query(default=None, description="UTC instant override for demos")):
        try:
            instant = parse_utc_instant(at) if at is not None else None
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        task = service.claim(instant)
        if task is None:
            raise HTTPException(
                status_code=409,
                detail="no site is currently inside an unclaimed daily window",
            )
        return task

    @app.get("/dispatches")
    def list_dispatches(
        site_id: int | None = None,
        local_date: str | None = Query(default=None, description="YYYY-MM-DD local date"),
    ):
        if local_date is not None:
            try:
                date.fromisoformat(local_date)
            except ValueError as exc:
                raise HTTPException(
                    status_code=400, detail="local_date must be YYYY-MM-DD"
                ) from exc
        try:
            return service.list_dispatches(site_id, local_date)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/sites/{site_id}/schedule")
    def day_schedule(
        site_id: int,
        local_date: str = Query(description="YYYY-MM-DD local date"),
    ):
        try:
            day = date.fromisoformat(local_date)
        except ValueError as exc:
            raise HTTPException(
                status_code=400, detail="local_date must be YYYY-MM-DD"
            ) from exc
        try:
            return service.day_schedule(site_id, day)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    # ------------------------------------------------- timeout / recovery

    @app.post("/dispatches/{dispatch_ref}/complete")
    def report_completion(dispatch_ref: str):
        """Backup program reports completion by the dispatch number from
        ``POST /claims``.  First server registration wins; re-reports are
        idempotent."""
        try:
            return service.report_completion(dispatch_ref)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/dispatches/{dispatch_ref}/records")
    def dispatch_records(dispatch_ref: str):
        """Timeout + recovery records for one dispatch; timeout first."""
        try:
            return service.dispatch_records(dispatch_ref)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/records")
    def list_records(
        cursor: str | None = Query(default=None, description="Opaque cursor from the previous page"),
        limit: int = Query(default=DEFAULT_PAGE_LIMIT, ge=1, le=MAX_PAGE_LIMIT),
        dispatch_id: int | None = None,
        site_id: int | None = None,
        record_type: str | None = Query(
            default=None, alias="type", description="Filter: timeout or recovery"
        ),
        reconcile: bool = Query(
            default=True,
            description="Run one bounded timeout back-fill batch before reading",
        ),
    ):
        try:
            return service.list_records(
                cursor=cursor,
                limit=limit,
                dispatch_id=dispatch_id,
                site_id=site_id,
                record_type=record_type,
                reconcile=reconcile,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/records/reconcile")
    def reconcile_records(
        limit: int | None = Query(
            default=None, ge=1, le=MAX_RECONCILE_LIMIT,
            description="Maximum number of due dispatches to back-fill in this batch",
        ),
    ):
        """Explicit bounded 补收 sweep (also run automatically by GET /records
        and the background sweeper)."""
        return service.reconcile_timeouts(limit=limit)

    return app


app = create_app()
