#!/usr/bin/env python3
"""Worker-driven ack for the Muse QQ worker: send the instant
"收到啦 🐳" receipt for one burst right before starting slow work
(media generation, file reads, research, multi-step tool calls).

Usage:
  qq-relay-ack.py BURST.json

The front no longer guesses from keywords (QQ_ACK_MODE=worker):
the worker knows what it is about to do, so it acks exactly when
slow work begins. Dedupe: if an ack for this burst already sits in
the outbox (pending, sent, or failed), prints ACK_ALREADY and
exits 0 without sending again. A front-side 60 s fallback covers
a worker that forgets. Prints `ACK sent|failed|unverified|already`;
exit 0 unless the push itself failed.
"""
import glob
import json
import os
import sys
import time

HOME = os.path.expanduser("~")
REPO = os.environ.get(
    "QQ_MUSE_RELAY_DIR",
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO)
import relay_common as rc  # noqa: E402
from muse_client.relay import make_front  # noqa: E402
from muse_client.send_reply import build_bubbles  # noqa: E402

RELAY_DIR = os.environ.get("RELAY_DIR", os.path.join(HOME, "messaging-relay"))
TIMING_LOG = os.environ.get("RELAY_TIMING_LOG",
                            os.path.join(RELAY_DIR, "timing.log"))
OUTBOX_DIR = os.path.expanduser("~/.qq-relay-data/outbox")
ACK_TEXTS = ("收到啦 🐳", "收到收到 🐳", "听见啦 🐳")


def timing(label, detail=""):
    try:
        os.makedirs(os.path.dirname(TIMING_LOG), exist_ok=True)
        with open(TIMING_LOG, "a", encoding="utf-8") as f:
            f.write(f"{time.time():.9f} {label}"
                    + (f" {detail}" if detail else "") + "\n")
    except OSError:
        pass


def ack_filename(burst):
    return rc.burst_filename("qq", f"{burst.get('idempotency_key', '')}-ack")


def ack_already(burst, outbox_dir=OUTBOX_DIR):
    name = ack_filename(burst)
    for sub in ("", "sent", "failed"):
        if os.path.exists(os.path.join(outbox_dir, sub, name)):
            return True
    return False


def build_ack(burst):
    reply = burst.get("reply") or {}
    sender_id = (burst.get("sender") or {}).get("id")
    ats = [sender_id] if reply.get("target") == "group" and sender_id else []
    text = ACK_TEXTS[abs(hash(burst.get("idempotency_key", "")))
                     % len(ACK_TEXTS)]
    bubbles = build_bubbles(None, text, ats=ats)
    ack = {"version": rc.FORMAT_VERSION, "channel": "qq",
           "idempotency_key": f"{burst.get('idempotency_key', '')}-ack",
           "reply": reply, "bubbles": bubbles,
           "created_at": rc.now_iso()}
    raw = burst.get("enqueued_at")
    if raw:
        try:
            from datetime import datetime
            ack["in_reply_to_enqueued_ts"] = \
                datetime.fromisoformat(raw).timestamp()
        except ValueError:
            pass
    return rc.validate_outbox(ack)


def wait_settled(name, timeout_secs=12):
    deadline = time.time() + timeout_secs
    while time.time() < deadline:
        if os.path.exists(os.path.join(OUTBOX_DIR, "sent", name)):
            return "sent"
        if os.path.exists(os.path.join(OUTBOX_DIR, "failed", name)):
            return "failed"
        time.sleep(0.5)
    return "unverified"


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if len(argv) != 1:
        print("usage: qq-relay-ack.py BURST.json", file=sys.stderr)
        return 2
    with open(argv[0], encoding="utf-8") as f:
        burst = json.load(f)
    if ack_already(burst):
        print(f"ACK already key={burst.get('idempotency_key', '')}")
        return 0
    ack = build_ack(burst)
    name = ack_filename(burst)
    remote = make_front()
    data = (json.dumps(ack, ensure_ascii=False, indent=1) + "\n").encode()
    remote.push_outbox(name, data)
    timing("ack", f"key={burst.get('idempotency_key', '')}")
    # Refresh the warm marker: acking means this worker is about to
    # spend real time generating; without a fresh marker the watch
    # script recycles the claim mid-generation (2026-12-19 09:12).
    try:
        marker = os.path.join(HOME, "hooks", "state", "qq-relay-warm")
        os.makedirs(os.path.dirname(marker), exist_ok=True)
        with open(marker, "a"):
            os.utime(marker, None)
    except OSError:
        pass
    result = wait_settled(name)
    print(f"ACK {result} key={burst.get('idempotency_key', '')}")
    return 0 if result in ("sent", "unverified") else 4


if __name__ == "__main__":
    sys.exit(main())
