# Latency measurements

[中文](latency.md) | **English**

## Where the time goes for one message

| Stage | Handled by | Measured |
|---|---|---|
| QQ → front enqueue | QQ gateway push | < 0.5 s |
| Enqueue → Muse wakes | the hook long-polls with `fetch_inbox.py --wait`, returning as soon as a message arrives | ≈ 0.7 s |
| Wake → send call | Muse writes the reply | 1.1–2.5 s (warm worker) |
| Reply pushed to the front | `send_reply.py` (SSH, reused connection) | ≈ 0.5 s |
| Front picks up the reply | outbox scanned every 0.5 s | 0.1–0.5 s |
| QQ API call | passive reply (one HTTPS round trip from an overseas server) | 0.9–1.6 s |
| **Total (enqueue → sent)** | | **3.3–7.8 s** |

## Run log (2026-12-09, six direct messages in a row)

Muse-side `timing.log`, written by the hook and send script inside commands they already run, so logging adds no tool-call rounds. Message IDs are redacted.

```text
1796809006.697 wake
1796809009.164 gen_start
1796809009.218 send_call key=<msg1>
1796809009.700 pushed    key=<msg1>
1796809011.799 sent      key=<msg1>
1796809016.476 wake warm
1796809017.623 gen_start
1796809017.671 send_call key=<msg2>
1796809018.158 pushed    key=<msg2>
1796809020.460 sent      key=<msg2>
1796809022.974 wake warm
1796809025.027 gen_start
1796809025.077 send_call key=<msg3>
1796809025.556 pushed    key=<msg3>
1796809027.074 sent      key=<msg3>
1796809031.705 wake warm
1796809033.005 gen_start
1796809033.055 send_call key=<msg4>
1796809033.535 pushed    key=<msg4>
1796809035.680 sent      key=<msg4>
1796809037.326 wake warm
1796809039.159 gen_start
1796809039.205 send_call key=<msg5>
1796809039.679 pushed    key=<msg5>
1796809041.390 sent      key=<msg5>
1796809048.879 wake warm
1796809050.204 gen_start
1796809050.253 send_call key=<msg6>
1796809050.733 pushed    key=<msg6>
1796809052.343 sent      key=<msg6>
```

`wake` → `sent`: 5.1 s for the first (cold) message, 3.5–4.1 s for the five handled by a warm worker. `sent` is when the send script's once-per-second poll saw the confirmation, so the real send can be up to 1 s earlier.

Front side, `python3 tools/qq_latency_report.py`:

```text
created_at           ok    muse   push outbox    api (reply->sent)  total
2026-12-09T09:36:49  T      3.0    1.7    0.5    1.2    -             6.3
2026-12-09T09:36:57  T      0.0    2.1    0.2    1.0    -             3.3
2026-12-09T09:37:05  T      2.0    1.5    0.3    1.0    -             4.8
2026-12-09T09:37:13  T      1.0    1.5    0.3    1.6    -             4.4
2026-12-09T09:37:19  T      5.0    1.7    0.2    0.9    -             7.8
2026-12-09T09:37:30  T      1.0    1.7    0.1    1.0    -             3.8
```

Reading the table:

- **Clock skew**: `muse` and `push` span two machines' clocks. In this run the Muse VM was about 0.97 s behind the front, so the real `push` is about 0.5 s and `muse` is under-counted by about 1 s. `total` uses only the front's clock and is unaffected.
- **Precision**: enqueue time has one-second resolution, so `total` may be over-counted by 0–1 s.
- **Queueing**: message 5 was enqueued while message 4 was still being sent and waited about 3 s.

## What drives the latency

The transport adds only about 2–3 s in total; everything else is on the Muse side. These are the things that decide it (similar projects commonly report 40–110 s, and this is mostly where the gap is):

1. **Long-poll in the hook instead of a periodic scan**: `fetch_inbox.py --wait N` blocks on the front and returns the moment a message arrives. Scanning every 5–15 s adds 2.5–7.5 s on average.
2. **Put the message text in the wake payload**: include `texts`, `sender.id`, `media[].path`, so the worker can write the reply in its first round without a tool call to read a file.
3. **No long documents on a cold start**: condense the reply rules to about ten lines in the hook prompt instead of reading CONTRACT.md on every cold start.
4. **Combine "check for newer messages" with sending**: one script checks the local inbox for newer messages from the same sender and prints `NEWER` if there are any, otherwise sends.
5. **Keep a warm worker**: after sending, the worker waits a while for the next message, so a conversation does not pay a cold start per message.

Before these changes, a cold start took 4–6 tool-call rounds and a reply took 38–132 s; after them, about 5 s cold and about 4 s warm.
