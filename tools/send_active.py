#!/usr/bin/env python3
"""Queue one proactive (active) QQ message via the local front.

Usage:
  python3 tools/send_active.py --user <user_openid> "text" [--image P]
  python3 tools/send_active.py --group <group_openid> "text"

Writes an outbox file with "active": true; the front sends it
without msg_id under the platform's proactive quota (1000/day per
user or group). Group proactive speech must be enabled by the group
owner in the bot's group settings; C2C proactive fails if the user
disabled proactive messages in their client.
"""
import argparse
import json
import os
import sys
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import relay_common as rc  # noqa: E402
from muse_client.relay import make_front  # noqa: E402
from muse_client.send_reply import build_bubbles  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("text")
    ap.add_argument("--user", help="target user_openid (C2C)")
    ap.add_argument("--group", help="target group_openid")
    ap.add_argument("--image", action="append", default=[])
    ap.add_argument("--video", action="append", default=[])
    ap.add_argument("--markdown", action="store_true")
    ap.add_argument("--at", action="append", default=[],
                    help="group: @-mention this member_openid (repeatable)")
    a = ap.parse_args(argv)
    if bool(a.user) == bool(a.group):
        ap.error("exactly one of --user / --group is required")
    front = make_front()
    if a.user:
        rb = {"target": "user", "user_openid": a.user,
              "api_path": f"/v2/users/{a.user}/messages"}
    else:
        rb = {"target": "group", "group_openid": a.group,
              "api_path": f"/v2/groups/{a.group}/messages"}
    bubbles = build_bubbles(front, a.text, markdown=a.markdown,
                            images=a.image, videos=a.video,
                            ats=a.at if a.group else ())
    reply = {
        "version": rc.FORMAT_VERSION,
        "channel": "qq",
        "idempotency_key": f"active-{uuid.uuid4().hex[:16]}",
        "reply": rb,
        "bubbles": bubbles,
        "created_at": rc.now_iso(),
        "active": True,
    }
    rc.validate_outbox(reply)
    name = rc.burst_filename("qq", reply["idempotency_key"])
    data = (json.dumps(reply, ensure_ascii=False, indent=1) + "\n").encode()
    front.push_outbox(name, data)
    print(f"QUEUED active -> outbox/{name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
