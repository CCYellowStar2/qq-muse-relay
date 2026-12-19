#!/usr/bin/env python3
"""Shared queue primitives for qq-muse-relay.

One inbox format and one outbox format are shared by the channel
fronts on the front server (QQ today; the format keeps a "wechat"
channel value for multi-channel setups) and by the Muse-side relay
scripts on the Muse VM. Everything here is stdlib-only and side-effect-light so it
can be unit-tested offline with temp dirs.

Durability rules:

  * A burst is enqueued by writing a temp file in the SAME directory,
    fsync-ing it, and os.replace()-ing it into place. A reader never
    sees a half-written JSON file.
  * Enqueue is idempotent on the burst's idempotency key: the file
    name is derived from (channel, key), so a redelivery of the same
    burst maps to the same path and never creates a second copy.
  * Outbox files are claimed by rename before sending, moved to sent/
    on success and to failed/ on failure. Nothing here ever retries a
    failed send — that decision belongs to a human / Muse, because
    the platform may have accepted a send whose receipt was lost.
  * No secret ever passes through this module: context tokens and
    openids are routing identifiers, and AppSecrets / access tokens /
    session data are never written into inbox or outbox files.
"""
import hashlib
import json
import os
import re
import time

FORMAT_VERSION = 1

CHANNELS = ("wechat", "qq")

_SAFE = re.compile(r"[^A-Za-z0-9._-]+")


def now_iso(ts=None):
    """Local-time ISO timestamp with offset, e.g. 2026-12-04T14:41:05+08:00."""
    if ts is None:
        ts = time.time()
    lt = time.localtime(ts)
    off = time.strftime("%z", lt)
    return time.strftime("%Y-%m-%dT%H:%M:%S", lt) + off[:3] + ":" + off[3:]


def sanitize_key(key):
    """Make an idempotency key safe to embed in a file name."""
    s = _SAFE.sub("_", str(key)).strip("._")
    return s[:80] or "nokey"


def burst_filename(channel, idempotency_key):
    """Deterministic inbox file name for a (channel, key) pair.

    Deterministic on purpose: a redelivered burst (at-least-once
    delivery upstream) resolves to the same file and is recognised as
    a duplicate instead of being queued twice.
    """
    digest = hashlib.sha1(
        f"{channel}:{idempotency_key}".encode("utf-8")).hexdigest()[:12]
    return f"{channel}-{sanitize_key(idempotency_key)}-{digest}.json"


def atomic_write_json(path, obj):
    """Write obj as JSON to path atomically (tmp + fsync + replace)."""
    d = os.path.dirname(os.path.abspath(path))
    os.makedirs(d, exist_ok=True)
    tmp = os.path.join(d, f".{os.path.basename(path)}.tmp-{os.getpid()}")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    return path


def load_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def enqueue_burst(inbox_dir, burst):
    """Durably enqueue one burst dict. Returns (path, created).

    created=False means a burst with the same (channel, key) was
    already enqueued; the existing file is left untouched.
    """
    validate_burst(burst)
    name = burst_filename(burst["channel"], burst["idempotency_key"])
    path = os.path.join(inbox_dir, name)
    if os.path.exists(path):
        return path, False
    burst = dict(burst)
    burst.setdefault("enqueued_at", now_iso())
    atomic_write_json(path, burst)
    return path, True


def make_burst(channel, idempotency_key, sender, reply, messages,
               first_ts=None, last_ts=None):
    """Build a normalized inbox burst from normalized message entries.

    Each message entry is a dict with at least: message_id, kind, and
    optionally text / media_path / file_name / media_error / quoted_*.
    `reply` is the channel-specific block the outbox sender needs to
    answer this burst (WeChat: to + context_token; QQ: target type +
    openid + msg_id). It is routing data, never a credential.
    """
    texts = []
    media = []
    for m in messages:
        if m.get("quoted_text"):
            # Quoted context first, so the worker reads what the
            # sender is replying to before the reply itself.
            texts.append(f"[引用：{m['quoted_text']}]")
        if m.get("text"):
            texts.append(m["text"])
        if m.get("media_path") or m.get("media_error") or m.get("media_url"):
            media.append({
                "kind": m.get("kind"),
                "path": m.get("media_path"),
                "file_name": m.get("file_name"),
                "error": m.get("media_error"),
                "url": m.get("media_url"),
                "quoted": bool(m.get("quoted")),
                # Async media: "pending" means path is the final
                # destination but the bytes may not have landed
                # yet (front writes <path>.done / <path>.error).
                "status": m.get("media_status") or (
                    "error" if m.get("media_error") else
                    "ready" if m.get("media_path") else None),
            })
    return {
        "version": FORMAT_VERSION,
        "channel": channel,
        "idempotency_key": str(idempotency_key),
        "sender": sender,
        "reply": reply,
        "texts": texts,
        "media": media,
        "messages": messages,
        "first_received_at": first_ts or now_iso(),
        "last_received_at": last_ts or now_iso(),
    }


_BURST_REQUIRED = ("version", "channel", "idempotency_key", "sender",
                   "reply", "texts", "messages")


def validate_burst(burst):
    if not isinstance(burst, dict):
        raise ValueError("burst must be a JSON object")
    for k in _BURST_REQUIRED:
        if k not in burst:
            raise ValueError(f"burst missing field: {k}")
    if burst["channel"] not in CHANNELS:
        raise ValueError(f"unknown channel: {burst['channel']!r}")
    if not burst["idempotency_key"]:
        raise ValueError("burst idempotency_key must be non-empty")
    return burst


# "markdown" (QQ only): sent as native markdown when the front has
# QQ_MARKDOWN=1, otherwise as plain text.
_BUBBLE_TYPES = ("text", "markdown", "image", "file", "video")
_TEXT_BUBBLES = ("text", "markdown")


def validate_outbox(reply):
    """Validate one outbox reply file's parsed JSON. Raises ValueError."""
    if not isinstance(reply, dict):
        raise ValueError("reply must be a JSON object")
    for k in ("version", "channel", "idempotency_key", "reply", "bubbles"):
        if k not in reply:
            raise ValueError(f"reply missing field: {k}")
    if reply["channel"] not in CHANNELS:
        raise ValueError(f"unknown channel: {reply['channel']!r}")
    if not reply["idempotency_key"]:
        raise ValueError("reply idempotency_key must be non-empty")
    bubbles = reply["bubbles"]
    if not isinstance(bubbles, list) or not bubbles:
        raise ValueError("reply bubbles must be a non-empty list")
    for b in bubbles:
        if not isinstance(b, dict) or b.get("type") not in _BUBBLE_TYPES:
            raise ValueError(f"bad bubble: {b!r}")
        if b["type"] in _TEXT_BUBBLES and not (b.get("text") or "").strip():
            raise ValueError(f"{b['type']} bubble must have non-empty text")
        if b["type"] not in _TEXT_BUBBLES and not b.get("path"):
            raise ValueError(f"{b['type']} bubble must have a path")
    return reply


def claim_file(path, claimed_suffix=".sending"):
    """Claim an outbox file by rename. Returns the claimed path or None.

    The rename is atomic on the same filesystem; a second watcher (or
    a restarted process racing itself) gets None and stays quiet.
    """
    claimed = path + claimed_suffix
    try:
        os.rename(path, claimed)
    except FileNotFoundError:
        return None
    except OSError:
        return None
    return claimed


def finish_claim(claimed_path, dest_dir, result):
    """Move a claimed file into dest_dir and drop a result sidecar."""
    os.makedirs(dest_dir, exist_ok=True)
    base = os.path.basename(claimed_path)
    if base.endswith(".sending"):
        base = base[: -len(".sending")]
    dest = os.path.join(dest_dir, base)
    os.replace(claimed_path, dest)
    atomic_write_json(dest + ".result.json", result)
    return dest


def recover_stranded_sending(outbox_dir, max_age_secs=300, now=None,
                             channel=None):
    """Settle stale claimed outbox files into failed/.

    A watcher claims a reply by renaming it to '<name>.json.sending'
    before sending. If the process dies after that rename, the file
    no longer matches the normal '*.json' scan and would otherwise be
    stranded forever. At watcher startup, claims older than
    max_age_secs are therefore moved to failed/ with an explanatory
    result sidecar. Younger claims are left untouched: another live
    watcher may legitimately be sending one. With `channel`, only that
    channel's claims ('<channel>-*' — see burst_filename) are touched:
    the outbox is shared, and one front's restart must not settle
    another front's in-flight send.
    Returns the destination paths settled by this call.
    """
    if now is None:
        now = time.time()
    try:
        names = os.listdir(outbox_dir)
    except OSError:
        return []
    failed_dir = os.path.join(outbox_dir, "failed")
    recovered = []
    for name in sorted(names):
        if not name.endswith(".json.sending"):
            continue
        if channel is not None and not name.startswith(f"{channel}-"):
            continue
        path = os.path.join(outbox_dir, name)
        try:
            age = now - os.path.getmtime(path)
        except OSError:
            continue
        if age < max_age_secs:
            continue
        result = {"ok": False, "failed_at": now_iso(now),
                  "error": "stranded claim recovered at watcher start"}
        try:
            recovered.append(finish_claim(path, failed_dir, result))
        except OSError:
            # Another watcher settled the same stranded claim
            # between the scan and this call; that is the desired
            # outcome, not a startup failure.
            continue
    return recovered


def scan_json_dir(d):
    """Sorted *.json file paths in a directory ([] when missing)."""
    try:
        names = os.listdir(d)
    except OSError:
        return []
    return [os.path.join(d, n) for n in sorted(names)
            if n.endswith(".json") and not n.startswith(".")]
