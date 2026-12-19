"""Offline tests for the 2026-12-04 QQ front fixes (no network)."""
import json
import os
import socket
import struct
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import relay_common as rc  # noqa: E402
from front import qq_front as qf  # noqa: E402
from muse_client import fetch_inbox  # noqa: E402


def server_frame(text, opcode=0x1, fin=True):
    payload = text.encode() if isinstance(text, str) else text
    n = len(payload)
    b0 = (0x80 if fin else 0) | opcode
    if n < 126:
        head = bytes([b0, n])
    elif n < 65536:
        head = bytes([b0, 126]) + struct.pack(">H", n)
    else:
        head = bytes([b0, 127]) + struct.pack(">Q", n)
    return head + payload


def ws_over(sock, timeout=5):
    ws = qf.StdlibWebSocket.__new__(qf.StdlibWebSocket)
    ws._sock, ws._buf, ws._frag, ws._timeout = sock, b"", [], timeout
    return ws


class WebSocketCodecTest(unittest.TestCase):
    def setUp(self):
        self.a, self.b = socket.socketpair()
        self.ws = ws_over(self.a)

    def tearDown(self):
        self.a.close()
        self.b.close()

    def test_timeout_returns_none_and_keeps_partial_frame(self):
        frame = server_frame(json.dumps({"op": 11}) * 20)  # >125 bytes
        self.b.sendall(frame[:3])  # header only, split mid-length
        self.assertIsNone(self.ws.recv_text(timeout=0.2))
        self.b.sendall(frame[3:])
        self.assertEqual(self.ws.recv_text(timeout=1),
                         json.dumps({"op": 11}) * 20)

    def test_fragments_and_ping(self):
        self.b.sendall(server_frame("hel", fin=False))
        self.b.sendall(server_frame(b"x", opcode=0x9))  # ping mid-message
        self.b.sendall(server_frame("lo", opcode=0x0))
        self.assertEqual(self.ws.recv_text(timeout=1), "hello")
        pong = self.b.recv(16)
        self.assertEqual(pong[0], 0x8A)  # FIN + pong

    def test_blocking_mode_still_raises_on_socket_timeout(self):
        self.ws._timeout = 0.2
        with self.assertRaises(TimeoutError):
            self.ws.recv_text()

    def test_close_frame(self):
        self.b.sendall(server_frame(b"", opcode=0x8))
        with self.assertRaises(ConnectionError):
            self.ws.recv_text(timeout=1)


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


class ScriptedWs:
    """Plays a script: str = frame text, None = idle until timeout,
    Exception = raise. Idle advances the fake clock by the timeout."""

    def __init__(self, clock, script):
        self.clock, self.script, self.sent = clock, list(script), []

    def recv_text(self, timeout=None):
        if not self.script:
            raise ConnectionError("script exhausted")
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        if item is None:
            self.clock.t += timeout or 0
            return None
        return item

    def send_text(self, text):
        self.sent.append(json.loads(text))

    def close(self):
        pass


class FakeHttp:
    def __init__(self):
        self.posts = []
        self.fail = []

    def get_json(self, url, token=None):
        return {"url": "wss://example/ws"}

    def post_json(self, url, body, token=None):
        self.posts.append((url, body, token))
        if self.fail:
            raise self.fail.pop(0)
        return {"access_token": "T", "expires_in": 7200, "id": "ok"}


def hello(interval_ms=41250):
    return json.dumps({"op": 10, "d": {"heartbeat_interval": interval_ms}})


def ready(seq=1):
    return json.dumps({"op": 0, "s": seq, "t": "READY",
                       "d": {"session_id": "S1"}})


def c2c(seq, msg_id="m1", content="hi", attachments=None):
    d = {"id": msg_id, "content": content,
         "author": {"user_openid": "U1"}, "timestamp": "2026-12-04T10:00:00+08:00"}
    if attachments is not None:
        d["attachments"] = attachments
    return json.dumps({"op": 0, "s": seq, "t": "C2C_MESSAGE_CREATE", "d": d})


def make_core(clock, script, enqueue=None, **kw):
    ws = ScriptedWs(clock, script)
    http = FakeHttp()
    tokens = qf.TokenManager(http, "app", "secret", clock=clock)
    logs = []
    core = qf.QQFrontCore(http, lambda url: ws, tokens,
                          enqueue or (lambda b: None), clock=clock,
                          sleep=lambda s: logs.append(("sleep", s)),
                          log=logs.append, **kw)
    return core, ws, logs


class HeartbeatTest(unittest.TestCase):
    def test_idle_connection_heartbeats_on_schedule(self):
        clock = Clock()
        ack = json.dumps({"op": 11})
        core, ws, _ = make_core(clock, [hello(), ready(), None, ack, None, ack,
                                        None, ConnectionError("end")])
        with self.assertRaises(ConnectionError):
            core.run_session()
        beats = [m for m in ws.sent if m["op"] == 1]
        self.assertEqual(len(beats), 3)
        self.assertTrue(all(b["d"] == 1 for b in beats))
        self.assertTrue(core.identified)

    def test_missing_ack_forces_reconnect(self):
        clock = Clock()
        core, ws, _ = make_core(clock, [hello(), ready(), None, None, None])
        with self.assertRaisesRegex(ConnectionError, "not acknowledged"):
            core.run_session()
        self.assertEqual(len([m for m in ws.sent if m["op"] == 1]), 1)


class SeqAndBackoffTest(unittest.TestCase):
    def test_seq_not_advanced_when_enqueue_fails(self):
        clock = Clock()

        def boom(burst):
            raise OSError("disk full")

        core, _, _ = make_core(clock, [hello(), ready(1), c2c(2)], enqueue=boom)
        with self.assertRaises(OSError):
            core.run_session()
        self.assertEqual(core.seq, 1)  # Resume will replay seq 2
        resume = core.identify_payload("T", resume=True)
        self.assertEqual(resume["d"]["seq"], 1)

    def test_seq_advances_after_successful_enqueue(self):
        clock = Clock()
        got = []
        core, _, _ = make_core(clock, [hello(), ready(1), c2c(2),
                                       ConnectionError("x")],
                               enqueue=got.append)
        with self.assertRaises(ConnectionError):
            core.run_session()
        self.assertEqual(core.seq, 2)
        self.assertEqual(got[0]["texts"], ["hi"])

    def test_backoff_resets_after_healthy_session(self):
        clock = Clock()
        core, ws, logs = make_core(clock, [])
        sessions = iter([[ConnectionError("a")], [ConnectionError("b")],
                         [hello(), ready(), ConnectionError("drop")],
                         [ConnectionError("c")]])
        core.ws_factory = lambda url: ScriptedWs(clock, next(sessions))
        core.run(max_sessions=4)
        sleeps = [s for kind, s in (x for x in logs if isinstance(x, tuple))]
        self.assertEqual(sleeps, [1, 2, 1, 2])


class SenderTest(unittest.TestCase):
    def _sender(self, http):
        clock = Clock()
        return qf.QQSender(http, qf.TokenManager(http, "a", "s", clock=clock),
                           clock=clock)

    def test_retries_once_on_401_only(self):
        http = FakeHttp()
        s = self._sender(http)
        s.tokens.get()
        http.fail = [qf.HttpError("HTTP 401", status=401)]
        s.send_bubble({"msg_id": "m", "api_path": "/v2/users/U/messages"},
                      {"type": "text", "text": "x"}, "k")
        sends = [p for p in http.posts if p[0].endswith("/messages")]
        self.assertEqual(len(sends), 2)
        self.assertEqual(sends[0][1], sends[1][1])  # same body, same msg_seq

    def test_no_retry_on_500_or_network(self):
        for err in (qf.HttpError("HTTP 500", status=500),
                    qf.HttpError("network error", status=None)):
            http = FakeHttp()
            s = self._sender(http)
            s.tokens.get()
            http.fail = [err]
            with self.assertRaises(qf.HttpError):
                s.send_bubble({"msg_id": "m",
                               "api_path": "/v2/users/U/messages"},
                              {"type": "text", "text": "x"}, "k")
            sends = [p for p in http.posts if p[0].endswith("/messages")]
            self.assertEqual(len(sends), 1)


class AttachmentAndAllowlistTest(unittest.TestCase):
    def test_attachments_downloaded_to_front_path(self):
        with tempfile.TemporaryDirectory() as d:
            calls = []

            def fetch(url, dest):
                calls.append(url)
                with open(dest, "wb") as f:
                    f.write(b"img")
                return dest

            ev = json.loads(c2c(1, content="", attachments=[
                {"content_type": "image/jpeg", "filename": "a.jpg",
                 "url": "multimedia.nt.qq.com.cn/x?y=1"},
                {"content_type": "file", "filename": "r.pdf", "url": ""}]))
            burst = qf.parse_message_event(ev["t"], ev["d"], fetch_media=fetch,
                                           media_dir=d)
            self.assertEqual(calls, ["https://multimedia.nt.qq.com.cn/x?y=1"])
            img, pdf = burst["media"]
            self.assertEqual(img["kind"], "image")
            self.assertTrue(os.path.exists(img["path"]))
            self.assertIsNone(img["error"])
            self.assertEqual(pdf["error"], "attachment has no url")
            # Redelivery maps to the same file name.
            burst2 = qf.parse_message_event(ev["t"], ev["d"],
                                            fetch_media=fetch, media_dir=d)
            self.assertEqual(burst2["media"][0]["path"], img["path"])

    def test_download_failure_keeps_entry(self):
        def fetch(url, dest):
            raise RuntimeError("403")
        ev = json.loads(c2c(1, attachments=[
            {"content_type": "image/png", "url": "https://h/x"}]))
        burst = qf.parse_message_event(ev["t"], ev["d"], fetch_media=fetch,
                                       media_dir="/nonexistent")
        self.assertEqual(burst["texts"], ["hi"])
        self.assertIn("download failed", burst["media"][0]["error"])
        self.assertEqual(burst["media"][0]["url"], "https://h/x")

    def test_allowlist_drops_strangers_but_advances_seq(self):
        clock = Clock()
        got = []
        core, _, logs = make_core(clock, [hello(), ready(1), c2c(2),
                                          ConnectionError("x")],
                                  enqueue=got.append,
                                  allowed_openids={"OWNER"})
        with self.assertRaises(ConnectionError):
            core.run_session()
        self.assertEqual(got, [])
        self.assertEqual(core.seq, 2)
        self.assertTrue(any("QQ_ALLOWED_OPENIDS" in str(m) for m in logs))


class RecoverAndFetchTest(unittest.TestCase):
    def test_recover_stranded_is_channel_scoped(self):
        with tempfile.TemporaryDirectory() as d:
            for n in ("qq-a-1.json.sending", "wechat-b-2.json.sending"):
                p = os.path.join(d, n)
                open(p, "w").close()
                os.utime(p, (0, 0))
            got = rc.recover_stranded_sending(d, channel="qq")
            self.assertEqual([os.path.basename(p) for p in got],
                             ["qq-a-1.json"])
            self.assertTrue(os.path.exists(
                os.path.join(d, "wechat-b-2.json.sending")))

    def test_fetch_quarantines_bad_file_and_continues(self):
        good = rc.make_burst("qq", "m1", {"id": "U"}, {"msg_id": "m1"},
                             [{"message_id": "m1", "text": "hi"}])

        class Remote:
            def __init__(self):
                self.files = {"a-bad.json": b"{not json",
                              "b-good.json": json.dumps(good).encode()}
                self.bad, self.released = [], []

            def claim_inbox(self):
                return sorted(self.files)

            def read_claimed(self, n):
                return self.files[n]

            def quarantine_claimed(self, n):
                self.bad.append(n)

            def release_claimed(self, n):
                self.released.append(n)

        r = Remote()
        with tempfile.TemporaryDirectory() as d:
            out = fetch_inbox.fetch(r, d)
            self.assertEqual(r.bad, ["a-bad.json"])
            self.assertEqual(r.released, ["b-good.json"])
            self.assertEqual(len(out), 1)


if __name__ == "__main__":
    unittest.main()


class InstanceLockTest(unittest.TestCase):
    def test_second_acquire_fails_while_held(self):
        with tempfile.TemporaryDirectory() as td:
            old = qf.STATE_DIR
            qf.STATE_DIR = td
            try:
                self.assertTrue(qf.acquire_instance_lock())
                # Same process re-flock on a new fd conflicts (flock is
                # per open-file-description), simulating a 2nd instance.
                self.assertFalse(qf.acquire_instance_lock())
            finally:
                if qf._instance_lock_fd is not None:
                    os.close(qf._instance_lock_fd)
                    qf._instance_lock_fd = None
                qf.STATE_DIR = old
