#!/usr/bin/env python3
"""Fetch new inbox bursts from the front server to the Muse VM (Muse side).

Usage:
  python3 fetch_inbox.py [--wait SECONDS] [--local-dir ~/messaging-relay/inbox]
                         [--remote-dir /home/qqfront/messaging-front]
                         [--host ... --user ... --port ... --key ...]
                         [--no-ssh-reuse]

Two modes:

  --wait SECONDS (recommended): long-poll. ONE ssh call runs
     tools/inbox_wait.py on the front server, which claims everything queued and,
     if nothing is queued, waits on the front server up to SECONDS (max 50) and
     returns the moment a burst arrives. Every burst is written locally,
     then ONE more ssh call releases all claimed copies. Call it in a
     loop (`while true; do fetch_inbox.py --wait 25; ...; done`) instead
     of every 5 s: latency drops from "next 5 s tick + 1+2N handshakes"
     to "arrival + one round trip".

  (no --wait) legacy: ssh mv-claim, then ssh cat + ssh rm per burst.

Both modes: a crash before the release leaves the remote copies in
inbox-processing/; the next fetch returns them again and the local
existence check dedupes them. Unparseable/invalid files are moved to
the front server inbox-bad/ (printed as POISON) instead of blocking the queue.
Only one fetch runs at a time: a cross-process flock on
~/messaging-relay/.fetch.lock (waits up to 20 s, else LOCK_BUSY and a
no-op run). SSH connection reuse (ControlMaster) is on by default;
--no-ssh-reuse or RELAY_SSH_CONTROL=0 disables it.

Output: one FETCHED line per new burst, POISON per quarantined file
(POISON_FAILED if the quarantine itself failed), LOCK_BUSY when another
fetch holds the lock, and a final FETCH_OK count. Never touches the
fronts, never sends.
"""
import argparse
import fcntl
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import relay_common as rc  # noqa: E402
from muse_client.relay import make_front  # noqa: E402

FETCH_LOCK_PATH = os.path.expanduser("~/messaging-relay/.fetch.lock")


def acquire_fetch_lock(lock_path=FETCH_LOCK_PATH, timeout=20.0):
    """Take the cross-process fetch lock, waiting up to timeout secs.

    Returns the open lock file on success (the caller must keep and
    close it), or None when another fetch still holds the lock after
    the wait. flock is used so a crashed holder releases the lock
    automatically with its file descriptor.
    """
    os.makedirs(os.path.dirname(os.path.abspath(lock_path)), exist_ok=True)
    lock_file = open(lock_path, "a+")
    deadline = time.monotonic() + max(0.0, timeout)
    while True:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return lock_file
        except BlockingIOError:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                lock_file.close()
                return None
            time.sleep(min(0.1, remaining))


def _store(remote, local_dir, name, data):
    """Validate + durably write one burst. Returns (local_path|None,
    release: bool). Bad files are quarantined remotely right away."""
    try:
        burst = rc.validate_burst(json.loads(data.decode("utf-8")))
    except Exception as e:
        # Poison isolation: one corrupt burst must not block the rest
        # of the queue. It is moved to the front server inbox-bad/ for human
        # inspection (out of inbox-processing/, so later fetches never
        # see it again) and the fetch moves on.
        try:
            remote.quarantine_claimed(name)
        except Exception as poison_error:
            print(f"POISON_FAILED {name}: {poison_error}")
        print(f"POISON {name}: {type(e).__name__}: {str(e)[:120]} "
              "-> inbox-bad/")
        return None, False
    local_path = os.path.join(local_dir, name)
    if os.path.exists(local_path):
        return None, True  # duplicate of an earlier fetch
    rc.atomic_write_json(local_path, burst)
    print(f"FETCHED {burst['channel']} key="
          f"{burst['idempotency_key']} -> {local_path}")
    return local_path, True


def fetch(remote, local_dir, wait=None):
    os.makedirs(local_dir, exist_ok=True)
    fetched = []
    if wait is not None:
        to_release = []
        for name, data in remote.wait_and_claim(wait):
            path, release = _store(remote, local_dir, name, data)
            if path:
                fetched.append(path)
            if release:
                to_release.append(name)
        # Released only after EVERY local write succeeded.
        remote.release_many(to_release)
    else:
        for name in remote.claim_inbox():
            path, release = _store(remote, local_dir, name,
                                   remote.read_claimed(name))
            if path:
                fetched.append(path)
            if release:
                remote.release_claimed(name)
    print(f"FETCH_OK {len(fetched)}")
    return fetched


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--local-dir", default=os.path.expanduser(
        "~/messaging-relay/inbox"))
    ap.add_argument("--remote-dir")
    ap.add_argument("--wait", type=float, default=None,
                    help="long-poll: wait up to N s (max 50) on the front server")
    ap.add_argument("--no-ssh-reuse", action="store_true")
    ap.add_argument("--host")
    ap.add_argument("--user")
    ap.add_argument("--port", type=int)
    ap.add_argument("--key")
    a = ap.parse_args(argv)
    kw = {k: v for k, v in (("host", a.host), ("user", a.user),
                            ("port", a.port), ("key", a.key)) if v}
    if a.no_ssh_reuse:
        kw["control"] = False
    lock = acquire_fetch_lock()
    if lock is None:
        print("LOCK_BUSY: another fetch_inbox run holds "
              "~/messaging-relay/.fetch.lock; skipping this run")
        print("FETCH_OK 0")
        return 0
    try:
        remote = make_front(remote_dir=a.remote_dir, runner_kwargs=kw)
        fetch(remote, a.local_dir, wait=a.wait)
    finally:
        lock.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
