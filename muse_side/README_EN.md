# muse_side: Muse hook and worker templates

[中文](README.md) | **English**

This part is what makes replies take seconds (see [../docs/latency_EN.md](../docs/latency_EN.md)). The files below are generalized templates of the versions running in production.

| File | Role |
|---|---|
| `qq-relay-watch.sh` | Muse hook script, run every 5 s. Long-polls with `fetch_inbox.py --wait 4`, claims new messages into `processing/`, then wakes the worker **with the message text included**. It stays silent while a warm worker is waiting; unhandled claims go back to the inbox to be woken again (90 s recycle when no worker is alive, 6 min escalation while the warm marker is fresh; the warm wait also rescues ownerless claims untouched for over 150 s) |
| `qq-relay-burst-summary.py` | Turns claimed bursts into the wake payload: `texts` (about 2000 chars max each), `sender_id`, `media_paths`, burst file path |
| `qq-relay-send.py` | The only send command the worker calls. Checks for newer messages from the same sender and prints `NEWER` so the worker can merge; otherwise runs `send_reply.py`, waits (one SSH call) for the front to report sent or failed, then deletes the burst, refreshes the warm marker and writes `timing.log` |
| `qq-relay-warm-wait.sh` | Warm wait: keeps long-polling for up to 600 s after a reply (extended from 180 s on 2026-12-19 at the user's request; total warm wait capped at about 60 minutes). When a new message arrives it prints `NEW_MESSAGES` with the text, so the next message skips the cold start |
| `qq-relay-prompt.txt` | The worker's hook prompt (in Chinese): ten rules plus the flow, aiming to send within 1–2 tool-call rounds on a cold start |
| `qq-relay-hook.json` | Example hook registration |

## Install

1. Put the repository at `~/qq-muse-relay` on the Muse VM. If you put it elsewhere, set `QQ_MUSE_RELAY_DIR` and change the paths in the prompt and JSON.
2. Set `RELAY_HOST`, `RELAY_USER`, `RELAY_PORT`, `RELAY_KEY` etc. in the hook environment (see `muse_client/relay.py`). Run it once by hand to confirm it reaches the front:
   ```bash
   python3 ~/qq-muse-relay/muse_client/fetch_inbox.py --wait 1
   ```
3. Edit `qq-relay-prompt.txt`:
   - Replace `<OWNER_OPENID>` with your openid.
   - Optionally fill in rule 10 (reply style) and the memory write-back step at the end.
4. Copy the contents of `qq-relay-prompt.txt` into the `prompt` field of `qq-relay-hook.json`, replace `delivery.to` with your side chat ID, then register the hook in Muse.
5. Send the bot a direct message, then check `~/messaging-relay/timing.log`. You should see `wake`, `gen_start`, `send_call`, `pushed` and `sent` lines in order.

`qq-relay-watch.sh` relies on the Muse hook runtime (the `silent`, `log` and `wake` functions provided by `$HATCH_HOOK_RUNTIME`).

## Never commit

Muse's memory, persona, main-chat content, SSH private keys, `known_hosts`, any token, and machine-specific accounts or absolute paths.
