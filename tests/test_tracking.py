"""Unit tests for timeout/deadline/cursor/dispatch-number helpers."""

from datetime import datetime, timedelta, timezone

import pytest

from app.tracking import (
    MAX_PAGE_LIMIT,
    RECORD_TYPES,
    decode_cursor,
    deadline_for,
    encode_cursor,
    format_dispatch_no,
    is_late,
    parse_dispatch_ref,
)

UTC = timezone.utc
T0 = datetime(2026, 12, 2, 10, 0, 0, tzinfo=UTC)


def test_deadline_is_exactly_30_minutes_after_dispatch():
    assert deadline_for(T0, 30) == T0 + timedelta(minutes=30)
    assert deadline_for("2026-12-02T10:00:00Z", 30).isoformat() == (
        "2026-12-02T10:30:00+00:00"
    )


@pytest.mark.parametrize(
    "offset_seconds,expected_late",
    [
        (0, True),       # exactly at the deadline counts as late
        (-1, False),     # one second before is on time
        (1, True),
        (60, True),
        (-60, False),
    ],
)
def test_late_boundary_equality_counts_as_late(offset_seconds, expected_late):
    deadline = T0 + timedelta(minutes=30)
    recovery = deadline + timedelta(seconds=offset_seconds)
    assert is_late(recovery, deadline) is expected_late


def test_is_late_accepts_strings():
    assert is_late("2026-12-02T10:30:00Z", "2026-12-02T10:30:00Z") is True
    assert is_late("2026-12-02T10:29:59Z", "2026-12-02T10:30:00Z") is False


def test_dispatch_number_format_and_ref_parsing():
    assert format_dispatch_no(1) == "DISP-00000001"
    assert format_dispatch_no(123456789) == "DISP-123456789"
    assert parse_dispatch_ref(7) == 7
    assert parse_dispatch_ref("7") == 7
    assert parse_dispatch_ref("DISP-00000007") == 7
    with pytest.raises(ValueError):
        parse_dispatch_ref("not-a-number")
    with pytest.raises(ValueError):
        parse_dispatch_ref("")


def test_cursor_round_trip_and_opaque_token():
    token = encode_cursor(12345)
    assert token != "12345"
    assert " " not in token
    assert decode_cursor(token) == 12345
    assert decode_cursor(None) == 0
    assert decode_cursor("") == 0
    # Different positions encode differently.
    assert encode_cursor(1) != encode_cursor(2)


@pytest.mark.parametrize("bad", ["!!!", "abc", "eyJ2IjoxfQ", "not-base64!!"])
def test_invalid_cursor_raises(bad):
    with pytest.raises(ValueError):
        decode_cursor(bad)


def test_record_type_vocabulary():
    assert RECORD_TYPES == ("timeout", "recovery")
    assert MAX_PAGE_LIMIT == 200
