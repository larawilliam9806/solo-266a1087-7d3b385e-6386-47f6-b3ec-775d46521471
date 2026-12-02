"""Timeout / recovery tracking for dispatched backups.

A dispatch is handed out by ``POST /claims`` and its numeric ``dispatch_id``
(also exposed as the display number ``DISP-00000001``) is what the backup
program uses to report completion via ``POST /dispatches/{ref}/complete``.

Rules (see the shift-handover requirement):

* A dispatch becomes due for a timeout ``TIMEOUT_AFTER_MINUTES`` (default 30)
  after ``dispatched_utc``.  Completion registered **exactly** at the deadline
  is still late, so the on-time test is strictly ``recovery_at < deadline``.
* The timeout record stores the **deadline instant** in ``occurred_at_utc``.
* The recovery record stores the **first server registration instant**; later
  re-reports are idempotent and never move that time.
* Each dispatch has at most one row of each type, enforced by
  ``UNIQUE(dispatch_id, record_type)`` plus ``BEGIN IMMEDIATE`` transactions;
  concurrent re-report / reconciliation / query from several processes can
  therefore never produce duplicate records.

The cursor feed paginates by the monotonic registration ``id`` (not by the
event timestamp).  Back-filled timeouts carry their historical deadline in
``occurred_at_utc`` but receive a fresh registration id, so out-of-order
backfill always lands at the tail of the log and a cursor survives restarts.
For one late dispatch the timeout is inserted before the recovery (and the
per-dispatch view additionally orders by type rank), so timeout always comes
first.
"""

from __future__ import annotations

import base64
import json
from datetime import datetime, timedelta, timezone
from typing import Any

from .scheduling import format_utc

UTC = timezone.utc

TIMEOUT = "timeout"
RECOVERY = "recovery"
RECORD_TYPES: tuple[str, ...] = (TIMEOUT, RECOVERY)
# Tie-break when a timeout and a recovery share the same instant (completion
# exactly on the deadline): timeout must sort before recovery.
TYPE_RANK: dict[str, int] = {TIMEOUT: 0, RECOVERY: 1}

DEFAULT_TIMEOUT_MINUTES = 30
DEFAULT_RECONCILE_BATCH = 100
DEFAULT_PAGE_LIMIT = 50
MAX_PAGE_LIMIT = 200
MAX_RECONCILE_LIMIT = 500
CURSOR_VERSION = 1
DISPATCH_NO_PREFIX = "DISP-"


def parse_utc_instant(value: str) -> datetime:
    """Parse an ISO-8601 instant; a missing offset is treated as UTC."""
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, AttributeError) as exc:
        raise ValueError(f"invalid UTC instant: {value!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).replace(microsecond=0)


def normalize_instant(value: str | datetime) -> datetime:
    """Parse an ISO instant (``Z`` accepted; naive treated as UTC) and floor
    to whole seconds, matching the storage format."""
    if isinstance(value, datetime):
        dt = value
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC).replace(microsecond=0)
    return parse_utc_instant(value)


def deadline_for(dispatched_utc: str | datetime, timeout_minutes: int) -> datetime:
    """The timeout deadline = dispatch instant + the allowed duration."""
    return normalize_instant(dispatched_utc) + timedelta(minutes=timeout_minutes)


def is_late(recovery_at: datetime | str, deadline: datetime | str) -> bool:
    """True when completion was registered at/after the deadline.

    Equality counts as late ("恰在截止时登记也算迟到").
    """
    return normalize_instant(recovery_at) >= normalize_instant(deadline)


def format_dispatch_no(dispatch_id: int) -> str:
    """Human-facing dispatch number returned by the claim endpoint."""
    return f"{DISPATCH_NO_PREFIX}{int(dispatch_id):08d}"


def parse_dispatch_ref(ref: str | int) -> int:
    """Resolve a dispatch reference to its numeric primary key.

    Accepts the bare id (``12`` / ``"12"``) and the display number
    (``DISP-00000012``).
    """
    if isinstance(ref, int):
        return ref
    text = str(ref).strip()
    if not text:
        raise ValueError("empty dispatch number")
    if text.isdigit():
        return int(text)
    if text.startswith(DISPATCH_NO_PREFIX):
        suffix = text[len(DISPATCH_NO_PREFIX):]
        if suffix.isdigit():
            return int(suffix)
    raise ValueError(f"invalid dispatch number: {ref!r}")


def encode_cursor(after_id: int) -> str:
    """Opaque, URL-safe cursor encoding the last seen record sequence id."""
    payload = json.dumps(
        {"v": CURSOR_VERSION, "id": int(after_id)}, separators=(",", ":")
    )
    return (
        base64.urlsafe_b64encode(payload.encode("utf-8"))
        .decode("ascii")
        .rstrip("=")
    )


def decode_cursor(cursor: str | None) -> int:
    """Return the last seen record id encoded in ``cursor`` (0 = start)."""
    if cursor is None or cursor == "":
        return 0
    try:
        raw = cursor.encode("ascii")
        padded = raw + b"=" * (-len(raw) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))
        after_id = int(data["id"])
        if data.get("v") != CURSOR_VERSION or after_id < 0:
            raise ValueError("bad cursor payload")
        return after_id
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError) as exc:
        raise ValueError(f"invalid cursor: {cursor!r}") from exc


def record_dict(row: Any) -> dict:
    """Serialize a ``backup_records`` row (joined columns are accepted)."""
    return {
        "record_id": row["id"],
        # Monotonic registration sequence; this is the cursor position.
        "sequence": row["id"],
        "dispatch_id": row["dispatch_id"],
        "dispatch_no": row["dispatch_no"],
        "site_id": row["site_id"],
        "site_code": row["site_code"],
        "record_type": row["record_type"],
        # ``type`` is an alias for callers using the Chinese-spec vocabulary.
        "type": row["record_type"],
        "occurred_at_utc": row["occurred_at_utc"],
        "registered_at_utc": row["registered_at_utc"],
    }


def format_deadline(dispatched_utc: str | datetime, timeout_minutes: int) -> str:
    return format_utc(deadline_for(dispatched_utc, timeout_minutes))
