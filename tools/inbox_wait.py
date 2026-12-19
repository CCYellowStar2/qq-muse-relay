#!/usr/bin/env python3
"""Long-poll claim helper for the Muse fetch — runs ON the front server.

One SSH call replaces the old 1 + 2N calls (claim, then cat + rm per
file) and the fixed 5 s polling gap:

    ssh front python3 ~/qq-muse-relay/tools/inbox_wait.py --wait 25

  1. Claims every inbox/*.json by atomic rename into inbox-processing/
     (same claim semantics as relay.RemoteFront.claim_inbox).
  2. If nothing is claimed (and nothing is left over in
     inbox-processing/ from a crashed fetch), waits up to --wait
     seconds, re-checking every --interval seconds, and returns as
     soon as anything arrives — push-like latency without inotify.
  3. Prints ONE JSON object to stdout:
       {"version": 1, "claimed": [{"name": "...json", "data": "<file text>"}]}
     The caller writes each burst locally, then releases the claimed
     copies in a single follow-up call (rm -f). A crash before that
     leaves them in inbox-processing/, and the next call returns them
     again (at-least-once; the caller dedupes by file name).

Stdlib only. Never touches outbox/, never prints anything but the JSON.
"""
import argparse
import json
import os
import re
import sys
import time

SAFE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*\.json$")
MAX_WAIT = 50.0  # keep well under the caller's SSH timeout


def claim_all(inbox, processing):
    """Move every safe inbox/*.json into processing/; return the sorted
    names now sitting in processing/ (including earlier leftovers)."""
    os.makedirs(inbox, exist_ok=True)
    os.makedirs(processing, exist_ok=True)
    for name in sorted(os.listdir(inbox)):
        if not SAFE_NAME.match(name):
            continue
        try:
            os.rename(os.path.join(inbox, name),
                      os.path.join(processing, name))
        except FileNotFoundError:
            pass  # a concurrent claimer won it
    return sorted(n for n in os.listdir(processing) if SAFE_NAME.match(n))


def wait_and_claim(base, wait=0.0, interval=0.2, clock=time.monotonic,
                   sleep=time.sleep):
    inbox = os.path.join(base, "inbox")
    processing = os.path.join(base, "inbox-processing")
    deadline = clock() + max(0.0, min(float(wait), MAX_WAIT))
    while True:
        names = claim_all(inbox, processing)
        if names or clock() >= deadline:
            break
        sleep(interval)
    claimed = []
    for name in names:
        try:
            with open(os.path.join(processing, name), encoding="utf-8",
                      errors="replace") as f:
                claimed.append({"name": name, "data": f.read()})
        except FileNotFoundError:
            continue  # released by a concurrent fetch meanwhile
    return {"version": 1, "claimed": claimed}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=os.environ.get(
        "FRONT_HOME", os.path.expanduser("~/messaging-front")))
    ap.add_argument("--wait", type=float, default=0.0)
    ap.add_argument("--interval", type=float, default=0.2)
    a = ap.parse_args(argv)
    result = wait_and_claim(a.base, a.wait, max(0.05, a.interval))
    json.dump(result, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
