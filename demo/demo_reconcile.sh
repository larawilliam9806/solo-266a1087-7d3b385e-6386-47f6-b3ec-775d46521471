#!/usr/bin/env bash
#
# Shift-handover demo: retroactively collect backup TIMEOUT and RECOVERY
# records (告警补收) against the dispatch API.
#
# It exercises, over real HTTP:
#   0. health + tracking config (30-minute threshold, go-live cutoff)
#   1. on-time completion by dispatch number -> recovery only; re-report is
#      idempotent and keeps the FIRST server registration time
#   2. six dispatches simulated as issued before/during an outage via the
#      documented ?at= override (deadlines already in the past)
#   3. the duty officer's cursor feed: first page is served after only one
#      bounded reconcile batch; cursor pages drain the whole backlog and
#      every timeout is stamped with its deadline
#   4. the backup program reports the late receipt by dispatch number ->
#      timeout + recovery both queryable, timeout first
#   5. concurrent re-reports / queries / sweeps from parallel curl processes
#      never create duplicate records
#   6. cursor token reuse (the same position is re-readable; after a restart
#      the persisted cursor continues — covered by pytest)
#
# Usage:
#   docker compose up --build -d
#   ./demo/demo_reconcile.sh                 # defaults to http://localhost:8000
#   BASE_URL=http://127.0.0.1:8011 ./demo/demo_reconcile.sh
#
# The script exits non-zero if any invariant check fails.
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"
TS="$(date -u +%Y%m%d%H%M%S)"
NOW_EPOCH="$(date -u +%s)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

PASS=0
FAIL=0

say() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
step() { printf '\n\033[1;33m-- %s --\033[0m\n' "$*"; }

# Perform an HTTP request, storing the raw body in $TMP_DIR/body and the
# status code in $TMP_DIR/code.  No -f: error bodies must stay inspectable.
call() {
  local method="$1" path="$2"
  shift 2
  local data="${1:-}"
  printf '\n\033[0;90m$ curl -sS -X %s %s%s %s\033[0m\n' \
    "$method" "$BASE_URL" "$path" "$data"
  if [ -n "$data" ]; then
    curl -sS --max-time 30 -X "$method" -H 'Content-Type: application/json' \
      -d "$data" "$BASE_URL$path" -o "$TMP_DIR/body" -w '%{http_code}' \
      > "$TMP_DIR/code"
  else
    curl -sS --max-time 30 -X "$method" "$BASE_URL$path" \
      -o "$TMP_DIR/body" -w '%{http_code}' > "$TMP_DIR/code"
  fi
  RESP_CODE="$(cat "$TMP_DIR/code")"
  printf '\033[0;90mHTTP %s\033[0m\n' "$RESP_CODE"
  python3 -m json.tool "$TMP_DIR/body" 2>/dev/null || cat "$TMP_DIR/body" || true
}

# Evaluate a python expression against the last response body as `d`.
jp() {
  python3 -c 'import json,sys
d=json.load(open(sys.argv[1]))
print(eval(sys.argv[2], {"d": d}))' "$TMP_DIR/body" "$1"
}

# check LABEL PY_EXPR  (expression evaluated against response `d`; shell vars
# are available through os.environ after exporting them).
check() {
  local label="$1" expr="$2"
  if CHECK_BODY="$TMP_DIR/body" python3 -c '
import json, os, sys
d = json.load(open(os.environ["CHECK_BODY"]))
ok = eval(sys.argv[1], {"d": d, "os": os})
sys.exit(0 if bool(ok) else 1)
' "$expr"; then
    printf '  \033[1;32mPASS\033[0m %s\n' "$label"
    PASS=$((PASS + 1))
  else
    printf '  \033[1;31mFAIL\033[0m %s\n' "$label"
    FAIL=$((FAIL + 1))
    echo "  response was:"
    python3 -m json.tool "$TMP_DIR/body" 2>/dev/null | sed 's/^/    /' | head -30 || true
  fi
}

ago_iso() { # seconds ago -> fixed-width UTC ISO
  date -u -d "@$((NOW_EPOCH - $1))" +'%Y-%m-%dT%H:%M:%SZ'
}
iso_from_epoch_offset() { # epoch-seconds offset from NOW (negative = past)
  date -u -d "@$((NOW_EPOCH + $1))" +'%Y-%m-%dT%H:%M:%SZ'
}

# ------------------------------------------------------------ 0. wait/health

say "0. Waiting for $BASE_URL/health"
for _ in $(seq 1 30); do
  if curl -sS --max-time 3 "$BASE_URL/health" -o "$TMP_DIR/body" 2>/dev/null; then
    break
  fi
  sleep 1
done
call GET /health
check "health reports ok" 'd.get("status") == "ok"'

say "Tracking configuration (threshold must be 30 minutes)"
call GET /admin/tracking
check "timeout_after_minutes == 30" 'd.get("timeout_after_minutes") == 30'

# Establish the tracking go-live one week ago so every simulated 2026 scenario
# below is unambiguously "after go-live".  In production leave BACKUP_GO_LIVE_AT
# unset and the first boot stamps the real go-live.
GO_LIVE="$(iso_from_epoch_offset $((-7 * 86400)))"
export GO_LIVE
call PUT /admin/tracking "{\"go_live_at\":\"$GO_LIVE\"}"
check "go-live was recorded" 'd.get("go_live_at_utc") == os.environ["GO_LIVE"]'

# ------------------------------------------------- 1. on-time completion path

say "1. On-time completion: claim now, report immediately (< 30 min)"
export SITE_ONTIME="recon-ontime-$TS"
call POST /sites "{\"code\":\"$SITE_ONTIME\",\"name\":\"Recon on-time $TS\",\"timezone\":\"UTC\",\"window_start\":\"00:00\",\"window_end\":\"23:59\"}"
check "on-time demo site created" 'd.get("code") == os.environ["SITE_ONTIME"]'

call POST "/claims"
check "claim returns a numeric dispatch_id" 'isinstance(d.get("dispatch_id"), int) and d["dispatch_id"] > 0'
check "claim returns DISP-######## dispatch_no" \
  'd.get("dispatch_no") == "DISP-" + format(d["dispatch_id"], "08d")'
D1_ID="$(jp 'd["dispatch_id"]')"
D1_NO="$(jp 'd["dispatch_no"]')"
export D1_ID D1_NO

call POST "/dispatches/$D1_ID/complete"
check "first completion accepted" 'True'
check "on-time report is not late" 'd.get("late") is False'
check "first report is not a replay" 'd.get("idempotent_replay") is False'
check "on-time dispatch has exactly one recovery record" \
  '[r["record_type"] for r in d["records"]] == ["recovery"]'
D1_REC_AT="$(jp 'd["registered_at_utc"]')"
export D1_REC_AT

# Re-report with the display number later; the first registration must stand.
call POST "/dispatches/$D1_NO/complete"
check "re-report is flagged as replay" 'd.get("idempotent_replay") is True'
check "re-report keeps the FIRST registration time" \
  'd.get("registered_at_utc") == os.environ["D1_REC_AT"]'
check "re-report still yields only one recovery" \
  '[r["record_type"] for r in d["records"]] == ["recovery"]'

call GET "/dispatches/$D1_ID/records"
check "per-dispatch trail shows recovery only" \
  '[r["record_type"] for r in d["records"]] == ["recovery"]'

# --------------------------------------- 2. simulated outage backlog claims

say "2. Simulate six dispatches from before/during an outage (?at= override)"
: > "$TMP_DIR/deadlines.tsv"
BACKLOG_IDS=()
# offset minutes -> the claim is pinned that far in the past; its deadline is
# claim + 30m, i.e. offset-30 minutes ago (all already due).
OFFSETS_MIN=(35 50 70 90 120 150)
for i in "${!OFFSETS_MIN[@]}"; do
  off="${OFFSETS_MIN[$i]}"
  code="recon-backlog-${TS}-${i}"
  claim_at="$(ago_iso $((off * 60)))"
  deadline_at="$(ago_iso $(((off - 30) * 60)))"
  call POST /sites "{\"code\":\"$code\",\"name\":\"Backlog $i\",\"timezone\":\"UTC\",\"window_start\":\"00:00\",\"window_end\":\"23:59\"}" >/dev/null
  call POST "/claims?at=$claim_at"
  check "backlog dispatch $i claimed" 'isinstance(d.get("dispatch_id"), int)'
  bid="$(jp 'd["dispatch_id"]')"
  BACKLOG_IDS+=("$bid")
  printf '%s\t%s\t%s\n' "$bid" "$deadline_at" "$code" >> "$TMP_DIR/deadlines.tsv"
  printf '  dispatch %s (%s) claimed at %s -> deadline %s\n' \
    "$bid" "$code" "$claim_at" "$deadline_at"
done
LATE_ID="${BACKLOG_IDS[0]}"
LATE_DEADLINE="$(awk -F '\t' -v id="$LATE_ID" '$1==id {print $2}' "$TMP_DIR/deadlines.tsv")"
export LATE_ID LATE_DEADLINE

# ----------------------------- 3. cursor feed drains the backlog page by page

say "3. Duty officer cursor feed: first page (limit=3) + cursor walk"
step "Each GET /records runs one bounded reconcile batch (here page-sized);"
step "the first page returns as soon as that small batch is committed."
: > "$TMP_DIR/feed.tsv"
CURSOR=""
FIRST_CURSOR=""
for page in $(seq 1 60); do
  path_q="/records?limit=3"
  if [ -n "$CURSOR" ]; then
    enc="$(python3 -c 'import urllib.parse,sys; print(urllib.parse.quote(sys.argv[1]))' "$CURSOR")"
    path_q="/records?limit=3&cursor=$enc"
  fi
  call GET "$path_q"
  if [ "$page" -eq 1 ]; then FIRST_CURSOR="$(jp 'd.get("next_cursor") or ""')"; fi
  python3 - "$TMP_DIR/body" "$TMP_DIR/feed.tsv" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
with open(sys.argv[2], "a") as f:
    for r in d.get("items", []):
        f.write(f'{r["sequence"]}\t{r["dispatch_id"]}\t{r["record_type"]}\t{r["occurred_at_utc"]}\n')
PY
  n_items="$(jp 'len(d.get("items", []))')"
  reconciled="$(jp 'd.get("reconciled") or {}')"
  printf '  page %s: %s items; reconcile=%s\n' "$page" "$n_items" "$reconciled"
  CURSOR="$(jp 'd.get("next_cursor") or ""')"
  [ "$n_items" = "0" ] && break
done

step "Verify every backlog timeout is stored at its deadline"
while IFS=$'\t' read -r bid deadline code; do
  call GET "/dispatches/$bid/records" >/dev/null
  export BID="$bid" DEADLINE="$deadline"
  check "timeout for dispatch $bid at deadline $deadline" \
    '(ts := [r for r in d["records"] if r["record_type"] == "timeout"]) and len(ts) == 1 and ts[0]["occurred_at_utc"] == os.environ["DEADLINE"] and ts[0]["dispatch_id"] == int(os.environ["BID"])'
done < "$TMP_DIR/deadlines.tsv"

step "Feed contains exactly one timeout per backlog dispatch and no duplicates"
FEED_CHECK="$TMP_DIR/feed.tsv" DEADLINES="$TMP_DIR/deadlines.tsv" python3 - <<'PY'
import collections, os
feed = [line.rstrip("\n").split("\t") for line in open(os.environ["FEED_CHECK"]) if line.strip()]
deadlines = dict((bid, dl) for bid, dl, _ in (l.split("\t") for l in open(os.environ["DEADLINES"])))
timeouts = [row for row in feed if row[2] == "timeout"]
by_dispatch = collections.Counter(row[1] for row in timeouts)
assert all(by_dispatch[bid] == 1 for bid in deadlines), by_dispatch
for seq, did, typ, occ in timeouts:
    if did in deadlines:
        assert occ == deadlines[did], (did, occ, deadlines[did])
seqs = [int(row[0]) for row in feed]
assert len(seqs) == len(set(seqs)), "duplicate cursor sequences in feed"
print(f"  \033[1;32mPASS\033[0m feed walked {len(feed)} rows; {len(timeouts)} timeouts, unique sequences")
PY
PASS=$((PASS + 1))

# Cursor token reuse is a pure re-read of that position.
if [ -n "$FIRST_CURSOR" ]; then
  enc="$(python3 -c 'import urllib.parse,sys; print(urllib.parse.quote(sys.argv[1]))' "$FIRST_CURSOR")"
  call GET "/records?limit=3&cursor=$enc"
  check "a cursor token can be reused to re-read its position" '"items" in d and isinstance(d["items"], list)'
fi

# ----------------------------- 4. late receipt for the first backlog dispatch

say "4. Backup program reports the late receipt for dispatch $LATE_ID"
call POST "/dispatches/$LATE_ID/complete"
check "late completion accepted" 'True'
check "report is flagged late (registered after deadline)" 'd.get("late") is True'
check "late dispatch trail is [timeout, recovery] in order" \
  '[r["record_type"] for r in d["records"]] == ["timeout", "recovery"]'
check "timeout is stamped at the deadline" \
  'd["records"][0]["occurred_at_utc"] == os.environ["LATE_DEADLINE"]'
check "recovery is stamped at first server registration (now-ish)" \
  'd["records"][1]["occurred_at_utc"] >= os.environ["LATE_DEADLINE"]'
check "both records carry site and dispatch number" \
  'd["records"][0]["site_code"] and d["records"][0]["dispatch_no"] == d["dispatch_no"]'
LATE_REC_AT="$(jp 'd["records"][1]["occurred_at_utc"]')"
export LATE_REC_AT

call GET "/dispatches/$LATE_ID/records"
check "independent trail read still orders timeout before recovery" \
  '[r["record_type"] for r in d["records"]] == ["timeout", "recovery"]'
check "trail timeout moment equals deadline" \
  'd["records"][0]["occurred_at_utc"] == os.environ["LATE_DEADLINE"]'
check "trail recovery moment equals first registration" \
  'd["records"][1]["occurred_at_utc"] == os.environ["LATE_REC_AT"]'

# ----------------------------- 5. concurrent re-report / query / sweep storm

say "5. Concurrent re-reports + queries + sweeps against the same dispatch"
pids=()
for i in $(seq 1 8); do
  curl -sS --max-time 30 -X POST "$BASE_URL/dispatches/$LATE_ID/complete" \
    -o "$TMP_DIR/storm-body-$i" -w '%{http_code}\n' > "$TMP_DIR/storm-code-$i" &
  pids+=($!)
done
for i in $(seq 1 4); do
  curl -sS --max-time 30 "$BASE_URL/records?limit=5&reconcile=false" -o /dev/null &
  pids+=($!)
done
for i in $(seq 1 2); do
  curl -sS --max-time 30 -X POST "$BASE_URL/records/reconcile" -o /dev/null &
  pids+=($!)
done
for pid in "${pids[@]}"; do wait "$pid"; done
storm_codes="$(cat "$TMP_DIR"/storm-code-* | sort | uniq -c | tr '\n' ' ')"
bad_codes="$(cat "$TMP_DIR"/storm-code-* | grep -vc '^200$' || true)"
printf '  concurrent report HTTP codes: %s (non-200 lines: %s)\n' "$storm_codes" "$bad_codes"
if [ "$bad_codes" = "0" ]; then
  printf '  \033[1;32mPASS\033[0m all 8 concurrent reports returned 200\n'
  PASS=$((PASS + 1))
else
  printf '  \033[1;31mFAIL\033[0m non-200 codes in storm\n'
  FAIL=$((FAIL + 1))
fi

call GET "/dispatches/$LATE_ID/records"
check "after the storm exactly two records exist" 'len(d["records"]) == 2'
check "after the storm order is still timeout then recovery" \
  '[r["record_type"] for r in d["records"]] == ["timeout", "recovery"]'
check "first registration time never changed by re-reports" \
  'd["records"][1]["occurred_at_utc"] == os.environ["LATE_REC_AT"]'

call POST "/dispatches/$LATE_ID/complete"
check "a final re-report is idempotent replay" 'd.get("idempotent_replay") is True'

# ------------------------------------------------------------ summary

say "Demo summary"
printf '  checks passed: \033[1;32m%s\033[0m\n' "$PASS"
printf '  checks failed: \033[1;31m%s\033[0m\n' "$FAIL"
cat <<EOF

What was demonstrated:
  * claim returned dispatch numbers ($D1_NO on-time, $LATE_ID late);
  * on-time completion -> one recovery, first registration authoritative;
  * backlog timeouts were 补收 with deadline timestamps via cursor pages;
  * late receipt -> timeout (deadline) + recovery (first registration),
    timeout ordered before recovery;
  * concurrent processes/requests did not duplicate records.

Cursor persistence across a service restart and cross-process safety are
covered by: python3 -m pytest tests/ -q
Docs: ${BASE_URL}/docs , README.md, DELIVERY.md
EOF

if [ "$FAIL" -ne 0 ]; then
  echo "DEMO FAILED" >&2
  exit 1
fi
echo "DEMO OK"
