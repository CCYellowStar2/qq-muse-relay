# Muse worker rules (CONTRACT)

[中文](CONTRACT.md) | **English**

The front only receives and sends; **only Muse writes replies**. This file sets the rules the Muse-side hook and worker must follow.

## Roles

- **Front server**:
  - Only receives and sends. It never writes a reply and never calls any LLM.
  - Holds only the QQ AppID/AppSecret (in a 0600 file) and no Muse credentials.
- **Muse**: the only author of replies, keeping its own memory, goals and tools.

## Message format (inbox burst)

`$FRONT_HOME/inbox/qq-<key>-<hash>.json`. The file name derives from (channel, message ID), so a platform redelivery lands on the same file.

```json
{
  "version": 1, "channel": "qq", "idempotency_key": "<QQ msg_id>",
  "sender": {"id": "<openid>", "scope": "user|group"},
  "reply": {"target": "user|group", "msg_id": "...", "api_path": "/v2/users/<openid>/messages"},
  "texts": ["message text", "[语音转写] ……"],
  "media": [{"kind": "image|voice|video|file", "path": "<path on the front server>", "url": "...", "error": null}],
  "messages": ["……raw per-message entries……"],
  "first_received_at": "...", "last_received_at": "...", "enqueued_at": "..."
}
```

For a failed attachment download, `path` is null and `error` says why. `[语音转写]` ("voice transcript") prefixes the platform's transcription of a voice message.

## Worker flow

1. **Fetch**: the hook loops `muse_client/fetch_inbox.py --wait N`.
   - It atomically claims messages on the front server, writes them locally, then releases the copies on the front.
   - Each `FETCHED` line in its output is one user turn.
2. **Owner only**: check `sender.id` before writing anything. Configuring `QQ_ALLOWED_OPENIDS` on the front as well is recommended.
3. **One reply per message**:
   - If the same sender sends more while you are writing, merge and rewrite, up to 3 rounds.
   - Before sending, check the local inbox for newer messages from the same sender.
4. **Send** with `send_reply.py --qq BURST.json "text"`, which builds the reply from the burst file.
   - Routing data and the idempotency key are copied from the burst file — never type them by hand.
   - Media: pass **Muse-local** paths with `--image` / `--video`; the script first pushes the file to the front's `outbox-media/`.
     - The front only uploads files from that directory.
     - Images must be png/jpg/gif (no webp).
     - The platform does not yet allow plain files (`--file`).
   - `--markdown`: sends a markdown bubble — as native markdown when the front has `QQ_MARKDOWN=1`, otherwise as plain text.
5. **Inbound media**: `media[].path` points to a file on the front server; pull it over SSH when you need it.
   - Answer from the file's contents, not its name.

## Hard rules

- **No resends**: a failed reply lands in the front's `outbox/failed/` with a `.result.json` explaining why. Whether to resend is a human decision; a resend must reuse the **same** idempotency key.
- **Reply limit**: at most 4 platform messages per user message. Every split text chunk (~1800 chars) and every media item counts as one. Over the limit, the whole reply is not sent.
- **Passive-reply window**: 60 min for direct messages, 5 min for groups. A reply after the window is a failure. Do not work around it with proactive messages — they have their own quota and permissions.
- **Secrets**: `qq-bot.env`, tokens and SSH private keys never go into messages, logs, memory or chat. Bursts carry routing IDs only.
- **Single instance**: run only one `qq-front` per QQ bot.
