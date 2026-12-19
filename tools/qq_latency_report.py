#!/usr/bin/env python3
"""Latency report for QQ replies, from the front server outbox result sidecars.

    python3 tools/qq_latency_report.py [--base ~/messaging-front] [--last 20]

Segments (all clocks are the front server's except reply_created, which is the
Muse VM's clock — "muse" and "push" absorb any skew between the two):
  muse    enqueue on the front server -> reply built on the Muse VM
          (Muse wake-up + fetch + composing)
  push    reply built -> reply file landed in the front server outbox/ (SSH push)
  outbox  landed -> claimed by the front (poll interval)
  api     claimed -> last message accepted by the QQ API
  total   enqueue -> sent   (both the front server clock; the platform's own
          receive time is a few hundred ms earlier, + media download)
Replies sent before 2026-12-09 have no timing block; for those only
muse and push+outbox+api are derived from created_at / sent_at.
"""
import argparse
import glob
import json
import os
import statistics
from datetime import datetime


def ts(raw):
    try:
        return datetime.fromisoformat(raw).timestamp()
    except (TypeError, ValueError):
        return None


def rows(base):
    out = []
    for res_path in glob.glob(os.path.join(base, "outbox", "*", "qq-*.json.result.json")):
        reply_path = res_path[: -len(".result.json")]
        try:
            res = json.load(open(res_path))
            rep = json.load(open(reply_path))
        except (OSError, ValueError):
            continue
        t = res.get("timing") or {}
        enq = rep.get("in_reply_to_enqueued_ts")
        created = ts(rep.get("created_at"))
        done = t.get("done_at") or ts(res.get("sent_at") or res.get("failed_at"))

        def d(a, b):
            return b - a if a is not None and b is not None else None
        out.append({
            "when": rep.get("created_at", "")[:19],
            "ok": res.get("ok"),
            "muse": t.get("enqueue_to_reply_created_s", d(enq, created)),
            "push": t.get("reply_created_to_arrived_s"),
            "outbox": t.get("arrived_to_claimed_s"),
            "api": t.get("send_s"),
            "after_reply": d(created, done) if not t else None,
            "total": t.get("enqueue_to_sent_s", d(enq, done)),
        })
    return sorted(out, key=lambda r: r["when"])


def fmt(v):
    return "   -  " if v is None else f"{v:6.1f}"


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=os.environ.get(
        "FRONT_HOME", os.path.expanduser("~/messaging-front")))
    ap.add_argument("--last", type=int, default=20)
    a = ap.parse_args(argv)
    rs = rows(a.base)[-a.last:]
    print("created_at           ok    muse   push outbox    api "
          "(reply->sent)  total")
    for r in rs:
        print(f"{r['when']:<20} {str(r['ok'])[0]:<3} {fmt(r['muse'])} "
              f"{fmt(r['push'])} {fmt(r['outbox'])} {fmt(r['api'])} "
              f"{fmt(r['after_reply'])}        {fmt(r['total'])}")
    for key in ("muse", "total"):
        vals = [r[key] for r in rs if r[key] is not None]
        if vals:
            print(f"{key}: n={len(vals)} median={statistics.median(vals):.1f}s "
                  f"min={min(vals):.1f}s max={max(vals):.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
