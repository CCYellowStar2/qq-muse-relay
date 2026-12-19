# qq-muse-relay

[中文](README.md) | **English**

> QQ official bot ↔ Muse relay: an always-on front receives and sends, Muse itself writes every reply — 3–8 s measured.
> QQ 官方机器人 ↔ Muse 中继：前端常驻收发，回复由 Muse 本体生成，实测 3–8 秒。

Connect a **QQ official bot** to **Muse**. An always-on server only receives and sends messages (the *front*). Every reply is written by Muse itself (the *brain*), with its memory, goals and tools intact.

- The front uses the Python standard library only — no third-party dependencies.
- Built on the official QQ Open Platform API v2. No OneBot alt accounts, no reverse-engineered Muse protocol.
- Messages are never lost, never sent twice, and never delivered to the wrong chat.
- Measured **3–8 s** from enqueue to QQ delivery (see [docs/latency_EN.md](docs/latency_EN.md)).

```
        Front server (always on, fixed IP)                 Muse VM (brain)
 ┌──────────────────────────────────────────┐    ┌──────────────────────────────────┐
 │ front/qq_front.py  (systemd)              │    │ Muse                             │
 │   QQ gateway WebSocket:                   │    │  hook: long-poll for new         │
 │   heartbeat / resume / reconnect          │    │  messages → wake the worker      │
 │   message in → inbox/<key>.json           │◀ssh│  muse_client/fetch_inbox.py      │
 │   reply in outbox/ → passive reply to QQ  │◀ssh│  muse_client/send_reply.py       │
 │                                           │    │  (media is pushed to the front)  │
 │ tools/inbox_wait.py  long-poll claim tool │    └──────────────────────────────────┘
 └──────────────────────────────────────────┘
```

## Why split it this way

| Concern | Approach |
|---|---|
| QQ requires an egress-IP allowlist and a resident connection | The front runs under systemd on a server with a fixed IP |
| Reply quality depends on Muse's memory and tools | The front never calls an LLM; it only queues and sends |
| Muse cannot hold a connection open for long | Muse pulls messages and pushes replies over SSH. The front opens no inbound ports, and Muse needs no public address |

## Features

**Receiving**
- Handles direct messages (C2C) and group messages that @ the bot.
- QQ gateway client is a stdlib WebSocket implementation:
  - A heartbeat that is never acknowledged marks the connection dead and triggers an immediate reconnect.
  - After a drop it tries Resume first, then falls back to a fresh Identify.
  - Reconnects use exponential backoff.
- Attachments are downloaded to the front:
  - Only from QQ's official CDNs, only over https/443, and every redirect hop is re-checked.
  - File size is capped.
- Voice messages:
  - The platform's own transcription becomes a `[语音转写] …` text line.
  - The WAV rendition is preferred for download.
- Optional sender allowlist (`QQ_ALLOWED_OPENIDS`).

**Replying**
- Passive replies carrying the original `msg_id`.
  - `msg_seq` is persisted, so it is never reused, even across restarts.
- Passive-reply windows per scene: 60 min for direct messages, 5 min for groups.
  - An expired window is a failure — the reply is **never** silently turned into a proactive message.
- At most 4 replies per user message (configurable). The limit is checked before sending; if a reply would exceed it, nothing is sent at all.
- Long text is split automatically at paragraph and sentence boundaries.
- Images and videos: uploaded to `/files`, then sent as `msg_type 7`.
  - Sending starts only after every upload has succeeded.
  - Only files under `outbox-media/` and `media/qq/` are uploaded.
- Markdown support (`msg_type 2`; needs a platform permission, off by default).
  - If the platform rejects markdown, the reply is resent once as plain text.

**Reliability**
- Inbound file names derive from (channel, message ID), so platform redeliveries dedupe themselves. The gateway position only advances after the message is on disk.
- Outbound files are claimed by rename before sending.
  - Only a 401 (expired token) triggers one resend after a token refresh; nothing else is ever retried automatically.
  - If the process dies mid-send, the leftover claim is moved to `failed/` on restart, never resent.
- Process-level liveness:
  - Receiving and replying each run in their own thread and report progress.
  - If either thread dies or stalls, the process exits and systemd restarts it.
  - The systemd watchdog covers a hang of the main thread itself.
- Every reply's result file carries per-stage timings; `tools/qq_latency_report.py` turns them into a table.

## Layout

```
front/qq_front.py          QQ front (runs on the front server)
relay_common.py            queue format and atomic file I/O (shared by both sides)
tools/inbox_wait.py        long-poll claim helper (called by Muse over ssh, runs on the front server)
tools/qq_latency_report.py latency report
tools/setup-qq-env.sh      interactive writer for AppID/AppSecret (0600)
muse_client/               Muse-side scripts: fetch_inbox.py / send_reply.py / relay.py
muse_side/                 Muse hook and worker-prompt templates (see that directory's README)
systemd/                   qq-front.service and env example
tests/                     offline unit tests (117, no network needed)
CONTRACT.md                rules the Muse worker must follow (English: CONTRACT_EN.md)
docs/latency.md            latency measurements and method (English: latency_EN.md)
```

## Deployment

### 1. QQ Open Platform

1. Create a bot at [q.qq.com](https://q.qq.com) and note its AppID and AppSecret.
2. Development settings → IP allowlist: add the front server's **egress IP**.
3. Before the bot is published it only answers sandbox members. Add yourself to the sandbox and test in a direct message.

### 2. Front server (Linux, Python 3.9+)

```bash
sudo useradd -m qqfront && sudo -iu qqfront
git clone https://github.com/<you>/qq-muse-relay.git ~/qq-muse-relay
chmod +x ~/qq-muse-relay/tools/*.sh ~/qq-muse-relay/muse_side/*.sh   # files pushed via API carry no exec bit
FRONT_HOME=~/messaging-front ~/qq-muse-relay/tools/setup-qq-env.sh   # writes qq-bot.env (0600)
exit
sudo cp ~qqfront/qq-muse-relay/systemd/qq-front.service /etc/systemd/system/
# Adjust user/paths in the unit; strongly recommended: Environment=QQ_ALLOWED_OPENIDS=<your openid>
sudo systemctl daemon-reload && sudo systemctl enable --now qq-front
journalctl -u qq-front -f       # expect "gateway session ready"
```

To find your openid: leave the allowlist off, send the bot a message and let Muse reply once. The reply file in `~/messaging-front/outbox/sent/` has it in `reply.user_openid`; the burst Muse fetched has the same value in `sender.id`.

### 3. Muse side

1. On the Muse VM, create a **dedicated** SSH key and add its public key to the `qqfront` user's `authorized_keys` on the front server.
   - Adding restrictions such as `restrict` is recommended.
2. Put this repository on the Muse VM and set:
   ```bash
   export RELAY_HOST=<front server address>  RELAY_PORT=22  RELAY_USER=qqfront
   export RELAY_KEY=~/.ssh/id_ed25519_qqfront
   python3 muse_client/fetch_inbox.py --wait 25     # returns at once if there is a message, else waits up to 25 s
   ```
3. Reply:
   ```bash
   python3 muse_client/send_reply.py --qq BURST.json "reply text" [--image LOCAL_IMAGE] [--video LOCAL_VIDEO] [--markdown]
   ```
4. Set up a Muse hook that loops `fetch_inbox.py --wait` and wakes the worker when something arrives. Templates are in [`muse_side/`](muse_side/README_EN.md).
   - The rules the worker must follow are in [CONTRACT_EN.md](CONTRACT_EN.md).

## Configuration

**Front** (systemd `Environment=`)

| Variable | Default | Meaning |
|---|---|---|
| `FRONT_HOME` | `~/messaging-front` | runtime dir: inbox / outbox / media / state |
| `QQ_BOT_ENV_FILE` | `$FRONT_HOME/qq-bot.env` | AppID/AppSecret file, must be 0600 |
| `QQ_ALLOWED_OPENIDS` | empty (no filter) | sender allowlist, comma-separated |
| `QQ_REPLY_WINDOW_C2C_SECS` / `_GROUP_SECS` | 3600 / 300 | passive-reply windows |
| `QQ_MAX_REPLIES_PER_MSG` | 4 | max replies per user message |
| `QQ_TEXT_CHUNK_CHARS` | 1800 | long-text split length |
| `QQ_MARKDOWN` | 0 | 1 = send native markdown (needs platform permission) |
| `QQ_MEDIA_HOSTS` | `qq.com,qq.com.cn,qpic.cn,qlogo.cn,gtimg.cn` | allowed hosts for inbound attachments |
| `QQ_MEDIA_MAX_BYTES` / `QQ_UPLOAD_MAX_BYTES` | 20 MiB / 10 MiB | download / upload size caps |
| `QQ_OUTBOX_POLL_SECS` | 0.5 | outbox scan interval |
| `QQ_GATEWAY_STALL_SECS` / `QQ_OUTBOX_STALL_SECS` | 180 / 900 | how long without progress counts as a stalled thread |

**Muse side**: `RELAY_HOST` (required), `RELAY_USER`, `RELAY_PORT`, `RELAY_KEY`, `RELAY_REMOTE_DIR`, `RELAY_WAIT_HELPER`, `RELAY_SSH_KNOWN_HOSTS`, `RELAY_SSH_CONTROL`. See the header of `muse_client/relay.py`.

## Tests

```bash
python3 -m unittest discover -s tests -t .
```

Fully offline: the network layer is replaced by fakes, and SSH by an in-memory fake remote.

## Known limitations

- The platform does not yet allow sending plain files (`file_type 4`), so `--file` is rejected. Images must be png/jpg/gif.
- Native markdown has to be requested from the platform.
- Single front instance: run only one `qq-front` per QQ bot.
- Latency is dominated by the Muse side: whether the hook long-polls, whether the wake payload carries the message text, and whether the worker is kept warm.
- Muse kills the VM when idle, and the hook only runs while the VM is awake. The fix is a cron job in Muse that runs every 5 minutes, checks the QQ relay queue/hook, and stays silent when there is nothing: it wakes the VM every 5 minutes and the wake window is about 6 minutes, so they dovetail perfectly and the hook polls continuously.

## License

[MIT](LICENSE)
