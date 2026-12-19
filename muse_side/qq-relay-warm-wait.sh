#!/usr/bin/env bash
# Warm wait for the QQ worker: after finishing a batch, keep the worker
# alive and watching for follow-up bursts for a while, so a follow-up
# message does not pay a cold start. While this runs it touches the
# warm marker every few seconds; qq-relay-watch.sh sees the fresh
# marker and stays silent (no duplicate wake).
#
# Usage: qq-relay-warm-wait.sh [WAIT_SECS=1200]
# Prints:
#   NEW_MESSAGES + one JSON payload line (same shape as the hook wake
#                  payload) when a burst is waiting
#   IDLE_TIMEOUT   nothing arrived within WAIT_SECS
set -uo pipefail

REPO="${QQ_MUSE_RELAY_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
LOCAL_DIR="${RELAY_INBOX_DIR:-$HOME/messaging-relay/inbox}"
PROC_DIR="${RELAY_PROC_DIR:-$HOME/messaging-relay/processing}"
MARKER="$HOME/hooks/state/qq-relay-warm"
TIMING_LOG="${RELAY_TIMING_LOG:-$HOME/messaging-relay/timing.log}"
SUMMARY_HELPER="$REPO/muse_side/qq-relay-burst-summary.py"
FETCH="$REPO/muse_client/fetch_inbox.py"
WAIT_SECS="${1:-1200}"
mkdir -p "$LOCAL_DIR" "$PROC_DIR" "$(dirname "$MARKER")" "$(dirname "$TIMING_LOG")"
touch "$MARKER"

end=$(( $(date +%s) + WAIT_SECS ))
while [ "$(date +%s)" -lt "$end" ]; do
  remaining=$(( end - $(date +%s) ))
  wait_arg=4
  [ "$remaining" -lt 4 ] && wait_arg="$remaining"
  [ "$wait_arg" -lt 1 ] && wait_arg=1
  python3 "$FETCH" --wait "$wait_arg" --local-dir "$LOCAL_DIR" >/dev/null 2>&1 || true
  files=()
  for f in "$LOCAL_DIR"/*.json; do
    [ -e "$f" ] && files+=("$f")
  done
  if [ "${#files[@]}" -gt 0 ]; then
    date +'%s.%N wake warm' >> "$TIMING_LOG" || true
    touch "$MARKER"
    echo "NEW_MESSAGES"
    python3 "$SUMMARY_HELPER" --pending 0 --inbox "${#files[@]}" \
      --dir "$PROC_DIR" --inbox-dir "$LOCAL_DIR" "${files[@]}" 2>/dev/null \
      || echo '{"bursts":[]}'
    exit 0
  fi
  # Stranded-claim rescue: a burst claimed into processing/ whose
  # worker exited without replying (e.g. it deferred to a parallel
  # worker on the same scene) is invisible to the inbox poll above
  # and to the watch script while this warm worker keeps the
  # marker fresh — the burst then waits for stale-claim recycle
  # (2026-12-18: one @ waited 12 min this way). A claim untouched
  # for >150 s with a live warm worker watching is stranded, not
  # in progress (long generations refresh via the send path's
  # consume; a duplicate rescue is harmless because the send
  # script consumes the burst file and the second send fails).
  # Touch rescued files so another warm worker does not re-rescue.
  # Expedited rescue (2026-12-19 warm/cold race): a worker that
  # deferred after this burst was claimed, with no gen_start since,
  # means the claim is orphaned NOW — rescue after 20 s instead of
  # 150 s. Same when a previous rescue produced no gen_start within
  # 45 s (the rescuing worker yielded again): re-rescue instead of
  # waiting for stale-claim recycle. That race cost one reply
  # 150 s + 90 s of pure waiting.
  now_epoch=$(date +%s)
  read -r last_defer last_rescue last_gen last_wake last_ack <<EOF2
$(awk '$2=="defer"{d=$1} $2=="rescue"{r=$1} $2=="gen_start"{g=$1} $2=="wake"{w=$1} $2=="ack"{a=$1} END{printf "%d %d %d %d %d", d, r, g, w, a}' "$TIMING_LOG" 2>/dev/null)
EOF2
  stranded=()
  for f in "$PROC_DIR"/*.json; do
    [ -e "$f" ] || continue
    mtime=$(stat -c %Y "$f" 2>/dev/null || echo 0)
    age=$(( now_epoch - mtime ))
    if [ "$age" -gt 150 ]; then stranded+=("$f"); continue; fi
    if [ "$age" -gt 20 ] && [ "$last_defer" -ge "$mtime" ] \
       && [ "$last_gen" -lt "$last_defer" ]; then
      stranded+=("$f"); continue
    fi
    # Silent-exit orphan (2026-12-19 second race): a worker was
    # woken for this claim but left neither gen_start, ack, nor
    # defer. Workers write gen_start when they START handling a
    # burst (and ack before slow work), so a claim older than 30 s
    # with a wake but no gen_start/ack since the claim is orphaned.
    if [ "$age" -gt 30 ] && [ "$last_wake" -ge $(( mtime - 5 )) ] \
       && [ "$last_gen" -lt "$mtime" ] && [ "$last_ack" -lt "$mtime" ]; then
      stranded+=("$f"); continue
    fi
    if [ "$last_rescue" -gt "$last_gen" ] \
       && [ $(( now_epoch - last_rescue )) -gt 45 ] \
       && [ "$mtime" -le $(( last_rescue + 10 )) ]; then
      stranded+=("$f"); continue
    fi
  done
  if [ "${#stranded[@]}" -gt 0 ]; then
    for f in "${stranded[@]}"; do touch "$f" 2>/dev/null || true; done
    printf '%s rescue n=%s\n' "$(date +'%s.%N')" "${#stranded[@]}" \
      >> "$TIMING_LOG" || true
    touch "$MARKER"
    echo "NEW_MESSAGES"
    python3 "$SUMMARY_HELPER" --pending "${#stranded[@]}" --inbox 0 \
      --dir "$PROC_DIR" --inbox-dir "$LOCAL_DIR" "${stranded[@]}" 2>/dev/null \
      || echo '{"bursts":[]}'
    exit 0
  fi
  touch "$MARKER"
done
rm -f "$MARKER"
echo "IDLE_TIMEOUT"
