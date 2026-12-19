#!/usr/bin/env python3
"""Build a QQ relay status snapshot JSON for the QQ status space.

Reads only operational metadata under FRONT_HOME (health file, queue
directories, front.log tail, conversation scene files' mtimes). No
message contents, no credentials. Writes FRONT_HOME/status-snapshot.json
and prints it. Safe to run from hook scripts (zero model tokens).
"""
import json
import os
import subprocess
import time

FRONT_HOME = os.environ.get(
    "FRONT_HOME", os.path.expanduser("~/.qq-relay-data"))


def load_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def count_files(path, suffix=".json"):
    try:
        return sum(1 for n in os.listdir(path)
                   if n.endswith(suffix) and not n.endswith(".result.json"))
    except OSError:
        return 0


def front_pid():
    try:
        out = subprocess.run(["pgrep", "-f", "front/qq_front.py"],
                             capture_output=True, text=True, timeout=5)
        pids = [p for p in out.stdout.split() if p.isdigit()]
        return int(pids[0]) if pids else None
    except Exception:
        return None


def log_tail(path, lines=30):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return f.read().splitlines()[-lines:]
    except OSError:
        return []


def scenes(conv_dir):
    out = []
    try:
        names = os.listdir(conv_dir)
    except OSError:
        return out
    for n in sorted(names):
        if not n.endswith(".md"):
            continue
        p = os.path.join(conv_dir, n)
        try:
            st = os.stat(p)
        except OSError:
            continue
        key = n[:-3]
        kind = "group" if key.startswith("group_") else "user"
        short = key.split("_", 1)[-1]
        out.append({
            "kind": kind,
            "id_short": (short[:4] + "…" + short[-4:]) if len(short) > 8 else short,
            "last_activity_ts": int(st.st_mtime),
            "bytes": st.st_size,
        })
    out.sort(key=lambda s: -s["last_activity_ts"])
    return out


def main():
    now = time.time()
    health = load_json(os.path.join(FRONT_HOME, "state",
                                    "qq-front-health.json")) or {}
    session = load_json(os.path.join(FRONT_HOME, "state",
                                     "qq-gateway-session.json")) or {}
    health_path = os.path.join(FRONT_HOME, "state", "qq-front-health.json")
    try:
        health_age = round(now - os.path.getmtime(health_path), 1)
    except OSError:
        health_age = None
    snapshot = {
        "generated_at_ts": int(now),
        "front_pid": front_pid(),
        "healthy": bool(health.get("healthy")),
        "gateway_identified": bool(health.get("gateway_identified")),
        "health_age_secs": health_age,
        "started_at": health.get("started_at"),
        "session_saved_at_ts": int(session.get("saved_at") or 0) or None,
        "dedupe_ids": len(session.get("seen_msg_ids") or []),
        "queues": {
            "inbox": count_files(os.path.join(FRONT_HOME, "inbox")),
            "processing": count_files(
                os.path.join(FRONT_HOME, "inbox-processing")),
            "outbox": count_files(os.path.join(FRONT_HOME, "outbox")),
            "sent": count_files(os.path.join(FRONT_HOME, "outbox", "sent")),
            "failed": count_files(
                os.path.join(FRONT_HOME, "outbox", "failed")),
        },
        "scenes": scenes(os.path.join(FRONT_HOME, "conversations")),
        "log_tail": log_tail(os.path.join(FRONT_HOME, "front.log")),
    }
    out_path = os.path.join(FRONT_HOME, "status-snapshot.json")
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(snapshot, f, ensure_ascii=False)
    os.replace(tmp, out_path)
    print(json.dumps(snapshot, ensure_ascii=False))


if __name__ == "__main__":
    main()
