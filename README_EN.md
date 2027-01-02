# qq-muse-relay

[中文](README.md) | **English**

> QQ official bot ↔ Muse relay: front and Muse on the same machine, Muse itself writes every reply — ~12 s warm, ~25 s cold, end to end (see [docs/latency_EN.md](docs/latency_EN.md)).
> QQ 官方机器人 ↔ Muse 中继：前端与 Muse 同机直连，回复由 Muse 本体生成。热状态闲聊约 12 秒、冷启动约 25 秒（端到端实测，见 [docs/latency.md](docs/latency.md)）。

Connect a **QQ official bot** to **Muse**. An always-on *front* only receives and sends messages; every reply is written by Muse itself (the *brain*), with its memory, goals and tools intact. The front can run directly on the Muse cloud computer (the deployment measured here), or on a separate server that Muse talks to over SSH.

- The front uses the Python standard library only — no third-party dependencies.
- Built on the official QQ Open Platform API v2. No OneBot alt accounts, no reverse-engineered Muse protocol.
- Messages are never lost, never sent twice, and never delivered to the wrong chat.
- Measured end to end on real traffic: **~12 s** warm chat, **~25 s** cold start, ~32 s for a quoted-GIF reply (see [docs/latency_EN.md](docs/latency_EN.md)).

```
Path A (recommended for personal use, measured): front and Muse co-located
 ┌──────────────────────────────────────────────────────────────┐
 │ Muse cloud computer                                          │
 │  front/qq_front.py (resident)                                 │
 │    QQ gateway WebSocket: heartbeat / resume / reconnect       │
 │    message in → inbox/<key>.json (attachments download async) │
 │  hook polls the queue → wakes a Muse worker (text included)  │
 │  worker replies via local send script → outbox/ → QQ          │
 └──────────────────────────────────────────────────────────────┘
   Personal/sandbox use needs no fixed IP or IP allowlist;
   brief VM freezes are covered by gateway Resume redelivery.

Path B: front on a separate server (fixed IP), Muse pulls/pushes over SSH
        Front server (always on, fixed IP)          Muse VM (brain)
 ┌──────────────────────────────────────────┐    ┌──────────────────────────────────┐
 │ front/qq_front.py  (systemd)              │    │  hook: long-poll → wake worker   │
 │   message in → inbox/<key>.json           │◀ssh│  muse_client/fetch_inbox.py      │
 │   reply in outbox/ → passive reply to QQ  │◀ssh│  muse_client/send_reply.py       │
 └──────────────────────────────────────────┘    └──────────────────────────────────┘
```

## Why split it this way

| Concern | Approach |
|---|---|
| The QQ gateway needs a resident connection | The front runs directly on the Muse cloud computer under systemd or a health-check patrol; personal/sandbox use needs no fixed IP or IP allowlist (add one when publishing). A fixed-IP server also works (Path B) |
| Reply quality depends on Muse's memory and tools | The front never calls an LLM; it only queues and sends |
| Muse cannot hold a connection open for long | Co-located: a hook polls the local queue and wakes the worker. Split: Muse pulls and pushes over SSH. The front opens no inbound ports, and Muse needs no public address |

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
- Media enqueues first, downloads in the background: a message wakes the worker without waiting for attachments, so acknowledgements are never blocked by downloads; downloads race a direct route against a fallback egress, first success wins.
- Animated images are auto-split into frames: change-aware frame selection composited into one time-labelled sheet the worker reads at a glance (`muse_side/qq-relay-frames.py`).
- Work acknowledgement: for tasks expected to take over ~20 s (image/video generation, research) the worker sends a short "got it" first; plain chat is not interrupted. The front backstops with a 60 s fallback.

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
- Send-layer retries: the worker-side send script retries every 5 s, up to 12 times (the platform dedupes on `msg_id`+`msg_seq`, so nothing is delivered twice); webp images are transcoded to PNG automatically.
- Generation handoff: image generation is a background async task, so the worker writes a relay-state file before starting; the follow-up round reads it and continues, resubmitting once if nothing comes back within 180 s. Video generation is platform-restricted on the QQ event-wake route, so the worker only prepares (anchor keyframe + plot + relay state) and generation runs in one of two switchable modes (a mode file): manual confirmation by default — the main chat asks, and after the owner confirms it generates on the main account, re-asking automatically after a few minutes on transient failures with definitely no finished clip, up to twice; or fully automatic — the main chat delegates generation to the owner's other connected Muse with no owner confirmation, retrying transient failures with definitely no finished clip (e.g. service overload) up to twice. Either way the finished clip is compressed and sent back to the original scene; other failures keep the relay state and the owner is told where it stuck.
- Warm standby: after replying, the worker stays warm for 20 minutes — another @ in that window takes the ~12 s warm path instead of a ~25 s cold start.

## Layout

```
front/qq_front.py          QQ front (co-located with Muse, or on the front server)
relay_common.py            queue format and atomic file I/O (shared by both sides)
tools/inbox_wait.py        long-poll claim helper (called by Muse over ssh, runs on the front server)
tools/qq_latency_report.py latency report
tools/setup-qq-env.sh      interactive writer for AppID/AppSecret (0600)
muse_client/               Muse-side scripts: fetch_inbox.py / send_reply.py / relay.py
muse_side/                 Muse hook and worker-prompt templates (see that directory's README)
systemd/                   qq-front.service and env example
tests/                     offline unit tests (225, no network needed)
CONTRACT.md                rules the Muse worker must follow (English: CONTRACT_EN.md)
docs/latency.md            latency measurements and method (English: latency_EN.md)
```

## Deployment

### 1. QQ Open Platform

1. Create a bot at [q.qq.com](https://q.qq.com) and note its AppID and AppSecret.
2. Development settings → IP allowlist: skippable for personal/sandbox use; add the front's **egress IP** when publishing.
3. Before the bot is published it only answers sandbox members. Add yourself to the sandbox and test in a direct message.

### 2A. Path A: front co-located with Muse (recommended, measured)

Put the repository on the Muse cloud computer. The front stays resident; messages land on disk and a hook wakes a Muse worker that replies directly — no extra server, no fixed IP:

```bash
git clone https://github.com/<you>/qq-muse-relay.git ~/workspace/qq-muse-relay
FRONT_HOME=~/.qq-relay-data ~/workspace/qq-muse-relay/tools/setup-qq-env.sh   # writes qq-bot.env (0600)
# Keep the front resident (or under a health patrol that restarts it
# when its health file goes stale for 90 s)
FRONT_HOME=~/.qq-relay-data python3 ~/workspace/qq-muse-relay/front/qq_front.py
```

Hook and worker-prompt templates are in [`muse_side/`](muse_side/README_EN.md): the patrol wakes a worker when a new burst lands, with the message text in the wake payload; the worker sends locally via `muse_side/qq-relay-send.py`. Each direct chat and each group keeps its own scene transcript; long-term memory is shared across scenes.

### 2B. Path B: front server (Linux, Python 3.9+)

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

### 3. Muse side (Path B; for Path A see the muse_side/ templates)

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
