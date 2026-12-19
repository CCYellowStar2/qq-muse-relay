#!/usr/bin/env python3
"""Wait for one burst's async media downloads to land.

The front enqueues bursts immediately and downloads attachments
in background jobs, dropping <dest>.done / <dest>.error markers
next to each media file. The worker acks first (media work is
slow work), then runs this helper before reading the media:

  qq-relay-media-wait.py BURST.json [--timeout SECS]

Prints one JSON line: {"ready": [...], "errors": {path: msg},
"timed_out": [...], "waited_secs": n}. Exit 0 unless the burst
file cannot be read. While waiting it refreshes the warm marker
and leaves media_wait timing lines, so the watch script's
alive-signal recycle logic sees a live worker throughout.
"""
import argparse
import json
import os
import sys
import time

HOME = os.path.expanduser("~")
RELAY_DIR = os.environ.get("RELAY_DIR", os.path.join(HOME, "messaging-relay"))
TIMING_LOG = os.environ.get("RELAY_TIMING_LOG",
                            os.path.join(RELAY_DIR, "timing.log"))
WARM_MARKER = os.environ.get(
    "QQ_WARM_MARKER",
    os.path.join(HOME, "hooks", "state", "qq-relay-warm"))
DEFAULT_TIMEOUT = float(os.environ.get("QQ_MEDIA_WAIT_SECS", "150"))


def timing(label, detail=""):
    try:
        os.makedirs(os.path.dirname(TIMING_LOG), exist_ok=True)
        with open(TIMING_LOG, "a", encoding="utf-8") as f:
            f.write(f"{time.time():.9f} {label}"
                    + (f" {detail}" if detail else "") + "\n")
    except OSError:
        pass


def touch_warm():
    try:
        os.makedirs(os.path.dirname(WARM_MARKER), exist_ok=True)
        with open(WARM_MARKER, "a"):
            os.utime(WARM_MARKER, None)
    except OSError:
        pass


def _error_text(path):
    try:
        with open(path + ".error", encoding="utf-8") as f:
            return f.read().strip()[:200] or "download failed"
    except OSError:
        return "download failed"


def partition_media(burst):
    """Split burst media into (ready, errors, pending) by what is
    already on disk; pre-existing errors are reported, not
    silently dropped."""
    ready, errors, pending = [], {}, []
    for item in burst.get("media") or []:
        if not isinstance(item, dict):
            continue
        path = item.get("path")
        if not path:
            continue
        if item.get("error"):
            errors[path] = item["error"]
        elif os.path.exists(path):
            ready.append(path)
        elif os.path.exists(path + ".error"):
            errors[path] = _error_text(path)
        else:
            pending.append(path)
    return ready, errors, pending


def wait_for_media(burst, timeout=DEFAULT_TIMEOUT, poll=2.0,
                   clock=time.time, sleep=time.sleep):
    ready, errors, pending = partition_media(burst)
    if not pending:
        return ready, errors, [], 0.0
    key = burst.get("idempotency_key", "")
    timing("media_wait", f"key={key} n={len(pending)}")
    started = clock()
    deadline = started + timeout
    last_touch = 0.0
    remaining = list(pending)
    while remaining:
        still = []
        for path in remaining:
            if os.path.exists(path):
                ready.append(path)
            elif os.path.exists(path + ".error"):
                errors[path] = _error_text(path)
            else:
                still.append(path)
        remaining = still
        if not remaining:
            break
        now = clock()
        if now >= deadline:
            break
        if now - last_touch >= 20:
            touch_warm()
            last_touch = now
        sleep(min(poll, max(0.0, deadline - now)))
    waited = clock() - started
    timing("media_wait_done",
           f"key={key} ready={len(ready)} errors={len(errors)} "
           f"timeout={len(remaining)} secs={waited:.1f}")
    return ready, errors, remaining, waited


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("burst")
    ap.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT)
    args = ap.parse_args(argv)
    with open(args.burst, encoding="utf-8") as f:
        burst = json.load(f)
    ready, errors, timed_out, waited = wait_for_media(
        burst, timeout=args.timeout)
    json.dump({"ready": ready, "errors": errors,
               "timed_out": timed_out,
               "waited_secs": round(waited, 1)},
              sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
