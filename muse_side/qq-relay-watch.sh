#!/usr/bin/env bash
# Muse hook: pull new QQ bursts from the front server and wake the
# QQ worker when there is work. Register it as a Muse hook with a 5 s
# poll interval (see qq-relay-hook.json).
#
# Never talks to the QQ gateway itself — the front server's qq-front
# is the only gateway driver; this script only moves files over SSH.
#
# Latency design:
#  * fetch_inbox.py --wait 4: one SSH call long-polls the front server
#    up to 4 s, so a burst arriving mid-wait is picked up at once
#    instead of on the next tick; the ssh ControlMaster connection is
#    reused across polls. The hook itself stays a short poll that
#    returns — it must not become a resident loop.
#  * The wake payload carries the burst contents (texts, sender, media
#    paths, burst path — see qq-relay-burst-summary.py), so a cold
#    worker can reply in 1-2 tool rounds without reading files first.
#  * The SCRIPT claims bursts (mv inbox -> processing) before waking,
#    so a slow-starting worker is not re-woken on every poll while its
#    burst sits unclaimed. One wake = one batch in processing/.
#  * While a warm worker is waiting (marker touched by
#    qq-relay-warm-wait.sh), this script stays silent and does not
#    claim: the warm worker fetches and claims itself.
#  * Rescue wake (2027-01-02): a claimed batch whose oldest claim is
#    >=75 s old with no gen_start since the claim means the cold wake
#    never landed on a worker — that day the platform's event-hook
#    input safety review refused the wake twice (the payload carried
#    QQ message texts) and nobody was notified; the front's 60 s
#    fallback ack made it look handled. The script cannot see the
#    refusal, so it judges by symptom and re-wakes with a MINIMAL
#    payload (counts and dirs only, no texts/sender/scene) for the
#    worker to read the burst files itself. Rescue is judged BEFORE
#    stale-claim recycling, and a rescue-eligible batch is never
#    recycled into a fresh text-carrying wake (that is exactly what
#    got refused the second time); while rescue is rate-limited the
#    poll stays silent instead of recycling. Same batch rescues at
#    most once per 180 s; a changed batch (new burst claimed in) is
#    re-judged at once.
#  * Claims untouched in processing/ for >3 minutes are stale: they
#    are moved back to inbox/ to be claimed and woken again. (Was
#    10 minutes until 2026-12-17; lowered at the owner's request so a
#    worker that dies after claiming stalls a reply for ~3 minutes,
#    not ~10. Trade-off: a worker still cold-starting past 3 minutes
#    can race the re-woken one — the send side dedupes by
#    msg_id+msg_seq, so the worst case is a rare duplicate reply.)
#
# Requires the Muse hook runtime ($HATCH_HOOK_RUNTIME: silent/log/wake)
# and the RELAY_* environment of muse_client/relay.py.
set -euo pipefail
# Default the runtime path: under set -u an unset HATCH_HOOK_RUNTIME
# killed the whole hook (2026-12-17 23:25 front-death incident).
source "${HATCH_HOOK_RUNTIME:-$HOME/hooks/runtime/hatch_hook_runtime.sh}"

REPO="${QQ_MUSE_RELAY_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
STATE_DIR="$HOME/hooks/state"
LOCAL_DIR="${RELAY_INBOX_DIR:-$HOME/messaging-relay/inbox}"
PROC_DIR="${RELAY_PROC_DIR:-$HOME/messaging-relay/processing}"
WARM_MARKER="$STATE_DIR/qq-relay-warm"
TIMING_LOG="${RELAY_TIMING_LOG:-$HOME/messaging-relay/timing.log}"
SUMMARY_HELPER="$REPO/muse_side/qq-relay-burst-summary.py"
FETCH="$REPO/muse_client/fetch_inbox.py"
RESCUE_STATE="$STATE_DIR/qq-relay-rescue-state"
RESCUE_AFTER_SECS=75
RESCUE_MIN_INTERVAL_SECS=180

# Self-lock: overlapping scheduler invocations must not fetch/claim
# concurrently. A run that cannot take the lock is a no-op.
mkdir -p "$STATE_DIR"
exec 9>"$STATE_DIR/qq-relay-watch.lock"
if ! flock -n 9; then
  silent "another relay watch run in progress" '{}'
  exit 0
fi
mkdir -p "$LOCAL_DIR" "$PROC_DIR" "$(dirname "$TIMING_LOG")"

count_json() { find "$1" -maxdepth 1 -name '*.json' 2>/dev/null | wc -l | tr -d ' '; }

make_payload() {
  local pending="$1" inbox_n="$2"
  shift 2
  python3 "$SUMMARY_HELPER" --pending "$pending" --inbox "$inbox_n" \
    --dir "$PROC_DIR" --inbox-dir "$LOCAL_DIR" "$@" 2>/dev/null \
    || printf '{"pending":%s,"inbox":%s,"dir":"%s","inbox_dir":"%s","bursts":[]}' \
         "$pending" "$inbox_n" "$PROC_DIR" "$LOCAL_DIR"
}

# Warm worker active? (marker touched within the last 60 s; a worker
# mid-turn touches at gen_start and at send, and a slow turn can
# legitimately go 30 s+ between touches — 30 s caused spurious
# cold wakes and double-worker races, 2026-12-19)
if [ -f "$WARM_MARKER" ]; then
  age=$(( $(date +%s) - $(stat -c %Y "$WARM_MARKER") ))
  if [ "$age" -lt 60 ]; then
    silent "warm worker active" '{}'
    exit 0
  fi
fi

claimed=0
claimed_files=()
if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]; then
  if ! python3 "$FETCH" --wait 4 --local-dir "$LOCAL_DIR" >/dev/null 2>>"$STATE_DIR/qq-relay-fetch.err"; then
    log "fetch_failed" '{"detail":"fetch_inbox.py exited non-zero; see ~/hooks/state/qq-relay-fetch.err"}'
  fi

  # Rescue wake (see header): judged before stale-claim recycling so
  # a batch whose text-carrying wake was refused is never recycled
  # into another text-carrying wake. Warm-marker-fresh polls already
  # exited silent above, so a warm worker is never rescue-raced.
  # gen_start is the only true "worker started" signal here: the
  # front's 60 s fallback ack must NOT count (2027-01-02 it fired
  # while no worker existed), and a worker ack only happens after
  # its gen_start. Normal cold starts write gen_start in ~10-20 s,
  # so 75 s does not rescue slow-but-alive starts in practice; if
  # it ever races one, the existing defer/send dedupe covers it.
  proc_files=()
  for f in "$PROC_DIR"/*.json; do
    [ -e "$f" ] && proc_files+=("$f")
  done
  if [ "${#proc_files[@]}" -gt 0 ]; then
    now=$(date +%s)
    oldest_claim=$(stat -c %Y "${proc_files[@]}" | sort -n | head -1)
    last_gen_start=$(awk '$2=="gen_start"{g=$1} END{printf "%d", g}' \
      "$TIMING_LOG" 2>/dev/null || echo 0)
    if [ $((now - oldest_claim)) -ge "$RESCUE_AFTER_SECS" ] \
       && [ "$last_gen_start" -lt "$oldest_claim" ]; then
      # Claim any newly fetched bursts into the batch first: the
      # batch identity changes, so rescue is re-judged immediately
      # instead of waiting out the previous batch's rate limit, and
      # the new burst rides the minimal payload instead of getting
      # its own text-carrying wake.
      for f in "$LOCAL_DIR"/*.json; do
        [ -e "$f" ] || continue
        dest="$PROC_DIR/$(basename "$f")"
        if mv -- "$f" "$PROC_DIR"/ && touch "$dest"; then
          proc_files+=("$dest")
        fi
      done
      batch_id=$(printf '%s\n' "${proc_files[@]##*/}" | sort \
        | sha256sum | cut -c1-16)
      last_batch=""
      last_rescue=0
      if [ -f "$RESCUE_STATE" ]; then
        read -r last_batch last_rescue < "$RESCUE_STATE" || true
        case "$last_rescue" in ''|*[!0-9]*) last_rescue=0 ;; esac
      fi
      if [ "$batch_id" = "$last_batch" ] \
         && [ $((now - last_rescue)) -lt "$RESCUE_MIN_INTERVAL_SECS" ]; then
        # Already rescued this batch recently; stay silent (and do
        # NOT fall through to recycling) until the interval passes.
        silent "rescue rate limited, awaiting worker" '{}'
        exit 0
      fi
      printf '%s %s\n' "$batch_id" "$now" > "$RESCUE_STATE"
      # rescue_wake is a script marker, NOT worker activity: it must
      # stay out of every liveness list (this script's alive guard,
      # qq-relay-warm-wait.sh, front WORKER_ACTIVITY_EVENTS).
      printf '%s rescue_wake pending=%s\n' "$(date +'%s.%N')" \
        "${#proc_files[@]}" >> "$TIMING_LOG" || true
      wake "rescue_relay_messages" "$(printf \
        '{"pending":%s,"inbox":%s,"dir":"%s","inbox_dir":"%s","rescue":true,"bursts":[]}' \
        "${#proc_files[@]}" "$(count_json "$LOCAL_DIR")" \
        "$PROC_DIR" "$LOCAL_DIR")"
      exit 0
    fi
  fi

  # Stale-claim recovery. A claim untouched for a while normally
  # means its worker died or exited without replying, so recycle
  # it for a fresh wake. But a live warm worker doing long tool
  # work (image generation) also leaves claim files untouched,
  # and recycling then re-wakes duplicate workers that defer to
  # each other while the burst ages (2026-12-17: one @ waited
  # 10 min through three recycle/wake cycles). While the warm
  # marker is fresh the worker is alive, so only recycle at
  # >6 min as an escalation wake for a burst it is ignoring.
  # When the marker is stale no worker is alive, so recycle fast
  # (90 s): a dead cycle then costs ~90 s, not ~3.5 min
  # (2026-12-18: one @ waited 12 min through three dead cycles
  # at the old 3 min threshold).
  stale_secs=90
  if [ -f "$WARM_MARKER" ]; then
    warm_age=$(( $(date +%s) - $(stat -c %Y "$WARM_MARKER") ))
    [ "$warm_age" -lt 60 ] && stale_secs=360
  fi
  # Alive-signal guard (2026-12-19 09:12 cold-start drawing): a
  # worker that wrote gen_start and acked, then spent >90 s in
  # media generation, let the marker go stale and got recycled
  # twice mid-generation (254 s total, duplicate workers). A
  # gen_start/ack within 180 s means a worker is mid-generation:
  # use the 360 s escalation threshold, not the 90 s dead-cycle one.
  # gen_wait_video counts too (2026-12-20 03:50: a worker waiting on
  # the video builder wrote gen_wait_video but no gen_start/ack for
  # >180 s and got recycled mid-generation). relay_read counts too
  # (2026-12-20 04:20 audit: the handoff round's first activity
  # marker was missing here, so a handoff round doing >180 s of
  # QC/compression after relay_read could be recycled mid-work).
  # Any worker activity in the timing log is a liveness signal.
  read -r last_gen last_ack <<EOF3
$(awk '$2=="gen_start"||$2=="gen_wait_video"||$2=="relay_read"||$2=="frames_start"||$2=="frames_done"||$2=="media_wait"||$2=="media_wait_done"||$2=="send_call"||$2=="pushed"{g=$1} $2=="ack"{a=$1} END{printf "%d %d", g, a}' "$TIMING_LOG" 2>/dev/null)
EOF3
  alive_age=$(( $(date +%s) - (last_gen > last_ack ? last_gen : last_ack) ))
  [ "$alive_age" -lt 180 ] && stale_secs=360
  recycled=$(find "$PROC_DIR" -maxdepth 1 -name '*.json' \
    ! -newermt "-$stale_secs seconds" -print 2>/dev/null | wc -l)
  if [ "$recycled" -gt 0 ]; then
    find "$PROC_DIR" -maxdepth 1 -name '*.json' \
      ! -newermt "-$stale_secs seconds" -exec mv -t "$LOCAL_DIR" -- {} + 2>/dev/null || true
    printf '%s recycle n=%s stale_secs=%s\n' "$(date +'%s.%N')" \
      "$recycled" "$stale_secs" >> "$TIMING_LOG" 2>/dev/null || true
  fi

  # Claim everything waiting into processing/ for the worker.
  for f in "$LOCAL_DIR"/*.json; do
    [ -e "$f" ] || continue
    dest="$PROC_DIR/$(basename "$f")"
    if mv -- "$f" "$PROC_DIR"/ && touch "$dest"; then
      claimed=1
      claimed_files+=("$dest")
    fi
  done
fi

pending="$(count_json "$PROC_DIR")"
inbox_n="$(count_json "$LOCAL_DIR")"
# Wake only for work this run newly claimed: a batch already sitting in
# processing/ was woken when it was claimed, and waking again on every
# poll while its worker cold-starts causes duplicate racing workers.
# Dry runs never claim, so there judge by what is already waiting.
if [ "${HATCH_HOOK_DRY_RUN:-0}" = "1" ]; then
  if [ "$pending" -gt 0 ] || [ "$inbox_n" -gt 0 ]; then
    dry_files=()
    for f in "$PROC_DIR"/*.json "$LOCAL_DIR"/*.json; do
      [ -e "$f" ] && dry_files+=("$f")
    done
    wake "new_relay_messages" "$(make_payload "$pending" "$inbox_n" ${dry_files[@]+"${dry_files[@]}"})"
  else
    silent "no new relay messages" '{}'
  fi
elif [ "$claimed" -gt 0 ]; then
  date +'%s.%N wake' >> "$TIMING_LOG" || true
  wake "new_relay_messages" "$(make_payload "$pending" "$inbox_n" ${claimed_files[@]+"${claimed_files[@]}"})"
elif [ "$pending" -gt 0 ]; then
  silent "already claimed, worker handling" '{}'
else
  silent "no new relay messages" '{}'
fi
