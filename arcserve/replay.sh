#!/usr/bin/env bash
# Replay two controlled comparison rounds against a fresh single-process
# archive service, using only the bundled local data.
#
# Round A ("continuous"): two readers stream the whole batch concurrently
#   while ingestion is still running; receipts must be byte-identical.
# Round B ("pause"): one reader pauses after a few entries and reconnects via
#   its persisted cursor; a second independent reader reads the entire batch
#   after ingestion ends; both receipts must again match the manifest and
#   each other.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
ARC="$ROOT/arc"
WORK="${1:-$ROOT/work}"
TARGET_MIB="${2:-192}"
CHUNK="${3:-4096}"

SOCK="$WORK/svc.sock"
DATA="$WORK/data"
STORE="$WORK/store"
rm -rf "$WORK"
mkdir -p "$DATA" "$STORE"

echo "==> generating self-contained batch (target ${TARGET_MIB} MiB)"
"$ARC" gen "$DATA" "$TARGET_MIB"

echo "==> starting single-process service"
"$ARC" serve "$SOCK" "$STORE" 2>"$WORK/server.log" &
SVCPID=$!
trap 'kill $SVCPID 2>/dev/null || true' EXIT
for _ in $(seq 1 50); do [ -S "$SOCK" ] && break; sleep 0.1; done

# ---------------------------------------------------------------------------
echo "==> round A: two continuous readers during ingestion"
mkdir -p "$WORK/a1" "$WORK/a2"
"$ARC" read "$SOCK" "$WORK/a1/cursor" "$WORK/a1/receipt" verify &
P1=$!
"$ARC" read "$SOCK" "$WORK/a2/cursor" "$WORK/a2/receipt" verify &
P2=$!
sleep 0.3
"$ARC" ingest "$SOCK" "$DATA" "$CHUNK" >"$WORK/a-ingest.log" 2>&1
wait "$P1" "$P2"
diff -u "$DATA/manifest.txt" "$WORK/a1/receipt"
diff -u "$DATA/manifest.txt" "$WORK/a2/receipt"
diff -q "$WORK/a1/receipt" "$WORK/a2/receipt"
echo "    round A: both continuous receipts match the manifest"

# ---------------------------------------------------------------------------
echo "==> round B: one pausing reader + one independent full reader"
mkdir -p "$WORK/b1" "$WORK/b2" "$WORK/b2/recovered"
# Reader 1 pauses early, sleeps, reconnects and resumes from its cursor.
"$ARC" read "$SOCK" "$WORK/b1/cursor" "$WORK/b1/receipt" verify \
    "pause-after:3:2" &
P3=$!
# Reader 2 starts only after ingestion already completed, reads independently.
"$ARC" read "$SOCK" "$WORK/b2/cursor" "$WORK/b2/receipt" \
    "recover:$WORK/b2/recovered" &
P4=$!
wait "$P3" "$P4"
diff -u "$DATA/manifest.txt" "$WORK/b1/receipt"
diff -u "$DATA/manifest.txt" "$WORK/b2/receipt"
diff -q "$WORK/b1/receipt" "$WORK/b2/receipt"
echo "    round B: pause/resume and independent full reader both match"

MEMBERS=$(grep -c MEMBER "$DATA/manifest.txt" || true)
GOT=$(find "$WORK/b2/recovered" -type f | wc -l)
[ "$MEMBERS" -eq "$GOT" ] || { echo "recovered count $GOT != $MEMBERS"; exit 1; }
echo "    recovered $GOT healthy member file(s); corrupt members produced none"

echo
echo "==> peak resident memory of the service process:"
awk '/VmHWM/{print "    VmHWM (peak RSS): "$2" kB"}' "/proc/$SVCPID/status" 2>/dev/null || \
    grep VmHWM "$WORK/server.log" || true
echo "ALL ROUNDS OK"
