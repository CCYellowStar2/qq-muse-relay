#!/usr/bin/env python3
"""Build a compact wake payload from claimed QQ burst files (qq-muse-relay).

The payload carries enough for the worker to compose a reply without
first reading the burst JSON: sender id, texts (truncated to about
2000 chars per burst), media paths, and the burst file path (still
needed as the send_reply.py argument / idempotency anchor).
"""
import argparse
import json
import os
import sys
import time

TEXT_LIMIT = 2000


def truncate_texts(texts, limit=TEXT_LIMIT):
    out = []
    remaining = limit
    truncated = False
    for text in texts or []:
        text = "" if text is None else str(text)
        if remaining <= 0:
            truncated = True
            break
        if len(text) > remaining:
            out.append(text[:remaining])
            truncated = True
            remaining = 0
            break
        out.append(text)
        remaining -= len(text)
    return out, truncated


def summarize(path):
    with open(path, encoding="utf-8") as f:
        burst = json.load(f)
    texts, truncated = truncate_texts(burst.get("texts") or [])
    media = []
    for item in burst.get("media") or []:
        if not isinstance(item, dict):
            continue
        media.append({
            "kind": item.get("kind"),
            "path": item.get("path"),
            "file_name": item.get("file_name"),
            "error": item.get("error"),
        })
    sender = burst.get("sender") or {}
    reply = burst.get("reply") or {}
    # Scene identity for per-conversation context isolation: a group
    # chat and a DM (and different groups) are different scenes.
    if reply.get("target") == "group":
        scene_key = f"group:{reply.get('group_openid')}"
    elif reply.get("target") == "user":
        scene_key = f"user:{reply.get('user_openid')}"
    else:
        scene_key = None
    sender = sender if isinstance(sender, dict) else {}
    return {
        "path": os.path.abspath(path),
        "channel": burst.get("channel"),
        "scene_key": scene_key,
        "sender_id": sender.get("id"),
        "sender_name": (sender.get("display_name")
                        or sender.get("member_nickname")
                        or sender.get("username")),
        "sender_username": sender.get("username"),
        "sender_member_nickname": sender.get("member_nickname"),
        "mentions": burst.get("mentions") or [],
        "texts": texts,
        "texts_truncated": truncated,
        "media": media,
        "media_paths": [m["path"] for m in media if m.get("path")],
        "enqueued_at": burst.get("enqueued_at"),
        "idempotency_key": burst.get("idempotency_key"),
    }


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--pending", type=int, default=0)
    ap.add_argument("--inbox", type=int, default=0)
    ap.add_argument("--dir", default="")
    ap.add_argument("--inbox-dir", default="")
    ap.add_argument("bursts", nargs="*")
    args = ap.parse_args(argv)

    bursts = []
    errors = []
    for path in args.bursts:
        try:
            bursts.append(summarize(path))
        except Exception as e:  # keep wake usable; worker can read file
            errors.append({"path": os.path.abspath(path),
                           "error": f"{type(e).__name__}: {e}"[:200]})
    payload = {
        "pending": args.pending,
        "inbox": args.inbox,
        "dir": args.dir,
        "inbox_dir": args.inbox_dir,
        "wake_ts": time.time(),
        "bursts": bursts,
    }
    if errors:
        payload["summary_errors"] = errors
    json.dump(payload, sys.stdout, ensure_ascii=False, separators=(",", ":"))
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
