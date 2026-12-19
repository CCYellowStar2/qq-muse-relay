import json
import os
import re
import socket
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import relay_common as rc
from front import qq_front as qf


class FakeHttp:
    def __init__(self):
        self.posts = []
        self.token_calls = 0

    def post_json(self, url, body, token=None):
        self.posts.append((url, body, token))
        if url == qf.TOKEN_URL:
            self.token_calls += 1
            return {"access_token": f"tok{self.token_calls}",
                    "expires_in": 7200}
        return {"id": "sent1"}

    def get_json(self, url, token=None):
        assert url.endswith("/gateway")
        return {"url": "wss://gateway.example/ws"}


class FlakyHttp(FakeHttp):
    """Raises the queued errors on message posts, then behaves."""

    def __init__(self, failures):
        super().__init__()
        self.failures = list(failures)

    def post_json(self, url, body, token=None):
        if url != qf.TOKEN_URL and self.failures:
            self.posts.append((url, body, token))
            raise self.failures.pop(0)
        return super().post_json(url, body, token)


class FlakyTokenHttp(FakeHttp):
    """First token fetch drops the connection; the retry succeeds."""

    def __init__(self):
        super().__init__()
        self.token_attempts = 0

    def post_json(self, url, body, token=None):
        if url == qf.TOKEN_URL:
            self.token_attempts += 1
            if self.token_attempts == 1:
                raise qf.HttpError("Remote end closed", conn_error=True)
        return super().post_json(url, body, token)


class FakeWs:
    def __init__(self, frames):
        self.frames = list(frames)
        self.sent = []
        self.closed = False

    def send_text(self, text):
        self.sent.append(json.loads(text))

    def recv_text(self, timeout=None):
        # timeout: the session loop passes the time left until the next
        # heartbeat (2026-12-04 heartbeat fix); a scripted fake never
        # idles, so it is accepted and ignored.
        if not self.frames:
            raise ConnectionError("script exhausted")
        return json.dumps(self.frames.pop(0))

    def close(self):
        self.closed = True


def make_core(http=None, frames=None, enqueued=None):
    http = http or FakeHttp()
    tokens = qf.TokenManager(http, "appid", "secret-value")
    enqueued = enqueued if enqueued is not None else []
    core = qf.QQFrontCore(http, lambda url: FakeWs(frames or []),
                          tokens, enqueued.append,
                          clock=lambda: 1000.0, sleep=lambda s: None,
                          log=lambda *a: None)
    return core, http, enqueued


GROUP_EVENT = {"op": 0, "s": 7, "t": "GROUP_AT_MESSAGE_CREATE",
               "d": {"id": "gmsg1", "group_openid": "G1",
                     "author": {"member_openid": "M1"},
                     "content": "@bot hello", "timestamp": "2026-12-04T14:00:00+08:00"}}
C2C_EVENT = {"op": 0, "s": 8, "t": "C2C_MESSAGE_CREATE",
             "d": {"id": "cmsg1", "author": {"user_openid": "U1"},
                   "content": "hi there", "timestamp": "2026-12-04T14:01:00+08:00"}}


class CredentialTests(unittest.TestCase):
    def write_env(self, d, body, mode=0o600):
        p = os.path.join(d, "qq-bot.env")
        with open(p, "w") as f:
            f.write(body)
        os.chmod(p, mode)
        return p

    def test_loads_0600(self):
        with tempfile.TemporaryDirectory() as d:
            p = self.write_env(d, "QQ_APP_ID=123\nQQ_APP_SECRET=s3cr3t\n")
            self.assertEqual(qf.load_credentials(p), ("123", "s3cr3t"))

    def test_refuses_world_readable(self):
        with tempfile.TemporaryDirectory() as d:
            p = self.write_env(d, "QQ_APP_ID=1\nQQ_APP_SECRET=x\n",
                               mode=0o644)
            with self.assertRaises(qf.CredentialError):
                qf.load_credentials(p)

    def test_missing_key_error_names_key_not_value(self):
        with tempfile.TemporaryDirectory() as d:
            p = self.write_env(d, "QQ_APP_ID=onlyid\n")
            with self.assertRaises(qf.CredentialError) as cm:
                qf.load_credentials(p)
            self.assertIn("QQ_APP_SECRET", str(cm.exception))
            self.assertNotIn("onlyid", str(cm.exception))


class TokenTests(unittest.TestCase):
    def test_token_cached_until_near_expiry(self):
        http = FakeHttp()
        tm = qf.TokenManager(http, "appid", "secret", clock=lambda: 0.0)
        self.assertEqual(tm.get(), "tok1")
        self.assertEqual(tm.get(), "tok1")
        self.assertEqual(http.token_calls, 1)
        tm.invalidate()
        self.assertEqual(tm.get(), "tok2")


class EventParseTests(unittest.TestCase):
    def test_group_event(self):
        b = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        self.assertEqual(b["channel"], "qq")
        self.assertEqual(b["idempotency_key"], "gmsg1")
        self.assertEqual(b["reply"]["target"], "group")
        self.assertEqual(b["reply"]["api_path"],
                         "/v2/groups/G1/messages")
        self.assertEqual(b["sender"]["id"], "M1")
        self.assertEqual(b["texts"], ["@bot hello"])
        # No credential-shaped material in the burst.
        self.assertNotIn("secret", json.dumps(b).lower())

    def test_c2c_event(self):
        b = qf.parse_message_event(C2C_EVENT["t"], C2C_EVENT["d"])
        self.assertEqual(b["reply"]["api_path"], "/v2/users/U1/messages")
        self.assertEqual(b["reply"]["msg_id"], "cmsg1")

    def test_other_events_ignored(self):
        self.assertIsNone(qf.parse_message_event("GROUP_MEMBER_ADD",
                                                 {"id": "x"}))
        self.assertIsNone(qf.parse_message_event(
            "GROUP_AT_MESSAGE_CREATE", {"content": "no id"}))

    def test_full_mode_mention_strips_bot_token(self):
        d = {"id": "fmsg1", "group_openid": "G1",
             "author": {"member_openid": "M1"},
             "content": "<@BOTID> 看看 <@M2> 说的",
             "mentions": [{"id": "BOTID", "is_you": True}, {"id": "M2"}],
             "timestamp": "2026-12-04T14:00:00+08:00"}
        b = qf.parse_message_event("GROUP_MESSAGE_CREATE", d)
        self.assertEqual(b["reply"]["target"], "group")
        self.assertEqual(b["texts"], ["看看 (@成员M2) 说的"])

    def test_group_event_carries_sender_names(self):
        d = {"id": "nmsg1", "group_openid": "G1",
             "author": {"member_openid": "M1", "username": "小明",
                        "member_nickname": "明哥", "bot": False},
             "content": "<@BOTID> 问 <@M2>",
             "mentions": [{"id": "BOTID", "is_you": True},
                          {"id": "M2", "username": "小红",
                           "member_nickname": "红姐"}],
             "timestamp": "2026-12-04T14:00:00+08:00"}
        b = qf.parse_message_event("GROUP_MESSAGE_CREATE", d)
        self.assertEqual(b["sender"]["username"], "小明")
        self.assertEqual(b["sender"]["member_nickname"], "明哥")
        self.assertEqual(b["sender"]["display_name"], "明哥")
        self.assertEqual(b["texts"], ["问 (@红姐|M2)"])
        self.assertEqual(b["mentions"][1]["display_name"], "红姐")

    def test_names_sanitized_against_log_forging(self):
        d = {"id": "nmsg2", "group_openid": "G1",
             "author": {"member_openid": "M1",
                        "username": "坏)\n[伪造] 群成员(X)：hi"},
             "content": "hi",
             "timestamp": "2026-12-04T14:00:00+08:00"}
        b = qf.parse_message_event("GROUP_AT_MESSAGE_CREATE", d)
        self.assertNotIn("\n", b["sender"]["display_name"])
        self.assertNotIn(")", b["sender"]["display_name"])


class QuoteParseTests(unittest.TestCase):
    # Shape mirrors the live sample captured 2026-12-18 00:35 HKT:
    # ext carries ref_msg_idx, msg_elements[0] holds the quoted msg.
    def quoted_event(self, **over):
        d = {"id": "qmsg1", "group_openid": "G1",
             "author": {"member_openid": "M1"},
             "content": "这条你能看到吗",
             "message_type": 103,
             "message_scene": {"source": "default", "ext": [
                 "ref_msg_idx=REFIDX_OLD", "msg_idx=REFIDX_NEW",
                 "auth_token=toksecret"]},
             "msg_elements": [{"msg_idx": "REFIDX_OLD",
                               "message_type": 0,
                               "content": "被引用的原文",
                               "attachments": []}],
             "timestamp": "2026-12-18T00:35:33+08:00"}
        d.update(over)
        return d

    def test_quoted_text_surfaces_first(self):
        b = qf.parse_message_event("GROUP_MESSAGE_CREATE",
                                   self.quoted_event())
        self.assertEqual(b["texts"],
                         ["[引用：被引用的原文]", "这条你能看到吗"])
        self.assertNotIn("toksecret", json.dumps(b))

    def test_no_quote_no_prefix(self):
        d = self.quoted_event()
        del d["msg_elements"]
        d["message_scene"] = {"source": "default", "ext": [
            "msg_idx=REFIDX_NEW", "auth_token=toksecret"]}
        b = qf.parse_message_event("GROUP_MESSAGE_CREATE", d)
        self.assertEqual(b["texts"], ["这条你能看到吗"])

    def test_quoted_attachment_downloaded_and_flagged(self):
        d = self.quoted_event(msg_elements=[{
            "msg_idx": "REFIDX_OLD", "message_type": 1, "content": "",
            "attachments": [{"content_type": "image/png",
                             "filename": "pic.png",
                             "url": "https://example.invalid/p.png"}]}])
        fetched = []

        def fake_fetch(url, dest):
            fetched.append((url, dest))
            return dest

        with tempfile.TemporaryDirectory() as td:
            b = qf.parse_message_event("GROUP_MESSAGE_CREATE", d,
                                       fetch_media=fake_fetch,
                                       media_dir=td)
        self.assertEqual(len(fetched), 1)
        self.assertIn("-q0.png", fetched[0][1])
        self.assertEqual(len(b["media"]), 1)
        self.assertTrue(b["media"][0]["quoted"])
        self.assertEqual(b["media"][0]["kind"], "image")

    def test_ambient_line_carries_quote(self):
        core = qf.QQFrontCore.__new__(qf.QQFrontCore)
        with tempfile.TemporaryDirectory() as td:
            core.ambient_dir = td
            self.assertTrue(core._record_ambient(self.quoted_event()))
            with open(os.path.join(td, "group_G1.md"),
                      encoding="utf-8") as f:
                line = f.read()
        self.assertIn("[引用：被引用的原文]", line)
        self.assertIn("这条你能看到吗", line)


class BreakerIsolatedTests(unittest.TestCase):
    """Isolate the media direct-egress breaker in a temp file so
    tests never read or write the live front's breaker state."""

    def setUp(self):
        self._breaker_td = tempfile.TemporaryDirectory()
        self._breaker_env = unittest.mock.patch.dict(
            os.environ,
            {"QQ_MEDIA_BREAKER_PATH": os.path.join(
                self._breaker_td.name, "breaker.json")})
        self._breaker_env.start()
        qf._reset_direct_breaker()

    def tearDown(self):
        qf._reset_direct_breaker()
        self._breaker_env.stop()
        self._breaker_td.cleanup()


class DownloadRetryTests(BreakerIsolatedTests):
    def flaky_opener(self, calls):
        class FlakyOpener:
            def open(self, req, timeout=None):
                calls.append(1)
                if len(calls) == 1:
                    raise TimeoutError("The read operation timed out")

                class Resp:
                    headers = {}
                    def __enter__(self):
                        return self
                    def __exit__(self, *a):
                        return False
                    def read(self, n=-1):
                        return b""
                return Resp()
        return FlakyOpener()

    def test_pc_disabled_retries_once_with_fresh_opener(self):
        # With the PC fallback off, direct keeps its two attempts.
        calls = []
        env = unittest.mock.patch.dict(
            os.environ, {"QQ_MEDIA_PC_FALLBACK": "0"})
        with tempfile.TemporaryDirectory() as td:
            dest = os.path.join(td, "x.jpg")
            with env:
                out = qf.download_attachment(
                    "https://multimedia.nt.qq.com.cn/download?x=1",
                    dest, opener=self.flaky_opener(calls))
            self.assertEqual(out, dest)
            self.assertTrue(os.path.exists(dest))
        self.assertEqual(len(calls), 2)

    def test_direct_timeout_in_race_falls_back_to_pc(self):
        # Race-first routing: one direct attempt; its timeout
        # hands the win to the PC racer and marks the host dead.
        calls, pc_calls = [], []

        class R:
            def __init__(self, rc, out=""):
                self.returncode, self.stdout, self.stderr = rc, out, ""

        def fake_runner(cmd, inp=None, timeout=90):
            pc_calls.append(cmd[0])
            if cmd[0] == "ssh" and inp:
                if "sys.stdout.buffer.write" in inp:
                    m = re.search(r"seek\((\d+)\)", inp)
                    n = re.search(r"read\((\d+)\)", inp)
                    start = int(m.group(1)); length = int(n.group(1))
                    return R(0, b"abc"[start:start + length])
                return R(0, "OK C:\\Temp\\qqmedia-x.bin 3")
            return R(0)

        env = unittest.mock.patch.dict(
            os.environ, {"HTTPS_PROXY": "http://u:p@proxy:3128",
                         "QQ_MEDIA_PC_HOST": "user@test-pc",
                         "QQ_MEDIA_PC_STAGGER_SECS": "0"})
        with tempfile.TemporaryDirectory() as td:
            dest = os.path.join(td, "x.jpg")
            with env:
                out = qf.download_attachment(
                    "https://multimedia.nt.qq.com.cn/download?x=1",
                    dest, opener=self.flaky_opener(calls),
                    pc_runner=fake_runner)
            self.assertEqual(out, dest)
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), b"abc")
        self.assertEqual(len(calls), 1)
        self.assertEqual(
            qf._direct_breaker_state("multimedia.nt.qq.com.cn"),
            "open")


class PcFallbackTests(BreakerIsolatedTests):
    def test_falls_back_to_pc_after_direct_timeouts(self):
        class DeadOpener:
            def open(self, req, timeout=None):
                raise TimeoutError("The read operation timed out")

        class R:
            def __init__(self, rc, out=""):
                self.returncode, self.stdout, self.stderr = rc, out, ""

        with tempfile.TemporaryDirectory() as td:
            dest = os.path.join(td, "x.jpg")
            calls = []

            def fake_runner(cmd, inp=None, timeout=90):
                calls.append(cmd[0])
                if cmd[0] == "ssh" and inp:
                    if "sys.stdout.buffer.write" in inp:
                        m = re.search(r"seek\((\d+)\)", inp)
                        n = re.search(r"read\((\d+)\)", inp)
                        start = int(m.group(1))
                        length = int(n.group(1))
                        return R(0, b"abc"[start:start + length])
                    self.assertIn("multimedia.nt.qq.com.cn", inp)
                    return R(0, "OK C:\\Temp\\qqmedia-x.bin 3")
                return R(0)

            with unittest.mock.patch.dict(
                    os.environ,
                    {"HTTPS_PROXY": "http://u:p@proxy:3128",
                     "QQ_MEDIA_PC_HOST": "user@test-pc",
                     "QQ_MEDIA_PC_STAGGER_SECS": "0"}):
                out = qf.download_attachment(
                    "https://multimedia.nt.qq.com.cn/download?x=1",
                    dest, opener=DeadOpener(), pc_runner=fake_runner)
            self.assertEqual(out, dest)
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), b"abc")
            self.assertGreaterEqual(calls.count("ssh"), 2)


class DirectBreakerTests(BreakerIsolatedTests):
    """A host whose direct path failed while the PC fallback worked
    is fetched PC-first (no 30s of direct timeouts per image);
    after the dead window direct is probed once, short."""

    HOST = "multimedia.nt.qq.com.cn"
    URL = "https://multimedia.nt.qq.com.cn/download?x=1"

    class R:
        def __init__(self, rc, out=""):
            self.returncode, self.stdout, self.stderr = rc, out, ""

    def pc_runner_for(self, dest, calls):
        def fake_runner(cmd, inp=None, timeout=90):
            calls.append(cmd[0])
            if cmd[0] == "ssh" and inp:
                if "sys.stdout.buffer.write" in inp:
                    m = re.search(r"seek\((\d+)\)", inp)
                    n = re.search(r"read\((\d+)\)", inp)
                    start = int(m.group(1)); length = int(n.group(1))
                    return self.R(0, b"abc"[start:start + length])
                return self.R(0, "OK C:\\Temp\\qqmedia-x.bin 3")
            return self.R(0)
        return fake_runner

    def dead_opener(self, calls):
        class DeadOpener:
            def open(self, req, timeout=None):
                calls.append(timeout)
                raise TimeoutError("The read operation timed out")
        return DeadOpener()

    def ok_opener(self, calls):
        class OkOpener:
            def open(self, req, timeout=None):
                calls.append(timeout)

                class Resp:
                    headers = {}
                    def __enter__(self):
                        return self
                    def __exit__(self, *a):
                        return False
                    def read(self, n=-1):
                        return b""
                return Resp()
        return OkOpener()

    def env(self):
        return unittest.mock.patch.dict(
            os.environ, {"HTTPS_PROXY": "http://u:p@proxy:3128",
                         "QQ_MEDIA_PC_HOST": "user@test-pc",
                         "QQ_MEDIA_PC_STAGGER_SECS": "0"})

    def test_pc_success_marks_host_dead_then_pc_first(self):
        with tempfile.TemporaryDirectory() as td:
            dest = os.path.join(td, "x.jpg")
            direct_calls, pc_calls = [], []
            with self.env():
                # First download: direct races PC and fails, PC
                # saves it (one direct attempt inside the race).
                qf.download_attachment(
                    self.URL, dest,
                    opener=self.dead_opener(direct_calls),
                    pc_runner=self.pc_runner_for(dest, pc_calls))
                self.assertEqual(len(direct_calls), 1)
                self.assertEqual(
                    qf._direct_breaker_state(self.HOST), "open")
                # Second download: PC-first, direct never touched.
                direct_calls.clear()
                qf.download_attachment(
                    self.URL, dest,
                    opener=self.dead_opener(direct_calls),
                    pc_runner=self.pc_runner_for(dest, pc_calls))
                self.assertEqual(direct_calls, [])

    def test_pc_failure_does_not_mark_host_dead(self):
        with tempfile.TemporaryDirectory() as td:
            dest = os.path.join(td, "x.jpg")

            def failing_runner(cmd, inp=None, timeout=90):
                return self.R(1, "ERR")

            with self.env():
                with self.assertRaises(TimeoutError):
                    qf.download_attachment(
                        self.URL, dest,
                        opener=self.dead_opener([]),
                        pc_runner=failing_runner)
            self.assertEqual(
                qf._direct_breaker_state(self.HOST), "closed")

    def test_open_breaker_falls_back_to_direct_when_pc_down(self):
        qf._mark_direct_dead(self.HOST)
        with tempfile.TemporaryDirectory() as td:
            dest = os.path.join(td, "x.jpg")
            direct_calls = []

            def failing_runner(cmd, inp=None, timeout=90):
                return self.R(1, "ERR")

            with self.env():
                out = qf.download_attachment(
                    self.URL, dest,
                    opener=self.ok_opener(direct_calls),
                    pc_runner=failing_runner)
            self.assertEqual(out, dest)
            self.assertTrue(direct_calls)
            # Direct recovered: breaker cleared.
            self.assertEqual(
                qf._direct_breaker_state(self.HOST), "closed")

    def test_probe_uses_one_short_attempt(self):
        with qf._direct_breaker_lock:
            qf._direct_dead_until[self.HOST] = time.time() - 1
            qf._breaker_save_locked()
        self.assertEqual(qf._direct_breaker_state(self.HOST), "probe")
        with tempfile.TemporaryDirectory() as td:
            dest = os.path.join(td, "x.jpg")
            direct_calls, pc_calls = [], []
            with self.env():
                qf.download_attachment(
                    self.URL, dest,
                    opener=self.dead_opener(direct_calls),
                    pc_runner=self.pc_runner_for(dest, pc_calls))
            # One probe attempt at the short probe timeout, then PC.
            self.assertEqual(
                direct_calls, [qf.MEDIA_DIRECT_PROBE_TIMEOUT])
            self.assertEqual(
                qf._direct_breaker_state(self.HOST), "open")

    def test_breaker_state_survives_restart(self):
        qf._mark_direct_dead(self.HOST)
        # Simulate a front restart: memory cleared, file reloaded.
        with qf._direct_breaker_lock:
            qf._direct_dead_until.clear()
            qf._direct_breaker_loaded = False
        self.assertEqual(qf._direct_breaker_state(self.HOST), "open")


class AckTests(unittest.TestCase):
    def setUp(self):
        # Pin mode=all so the real ~/.qq-relay-data/state/qq-ack-mode
        # (smart in production) cannot leak into these tests.
        patcher = unittest.mock.patch.dict(os.environ,
                                           {"QQ_ACK_MODE": "all"})
        patcher.start()
        self.addCleanup(patcher.stop)

    def make_core(self, ack_dir, clock=None):
        core = qf.QQFrontCore.__new__(qf.QQFrontCore)
        core.ack_outbox_dir = ack_dir
        core._last_ack_at = {}
        core._ack_count = 0
        core.clock = clock or (lambda: 1000.0)
        core.log = lambda *a: None
        return core

    def group_burst(self):
        return {"channel": "qq", "idempotency_key": "m1",
                "sender": {"id": "M1"},
                "reply": {"target": "group", "group_openid": "G1",
                          "msg_id": "m1",
                          "api_path": "/v2/groups/G1/messages"},
                "enqueued_at": "2026-12-18T14:05:00+08:00"}

    def test_ack_written_with_mention(self):
        with tempfile.TemporaryDirectory() as td:
            core = self.make_core(td)
            core._maybe_send_ack(self.group_burst())
            files = os.listdir(td)
            self.assertEqual(len(files), 1)
            with open(os.path.join(td, files[0]), encoding="utf-8") as f:
                ack = json.load(f)
            qf.rc.validate_outbox(ack)
            self.assertEqual(ack["bubbles"][0]["type"], "markdown")
            self.assertIn('<qqbot-at-user id="M1" />',
                          ack["bubbles"][0]["text"])
            self.assertIn("收到啦", ack["bubbles"][0]["text"])

    def test_ack_coalesced_within_cooldown(self):
        with tempfile.TemporaryDirectory() as td:
            core = self.make_core(td)
            core._maybe_send_ack(self.group_burst())
            b2 = self.group_burst()
            b2["idempotency_key"] = "m2"
            core._maybe_send_ack(b2)
            self.assertEqual(len(os.listdir(td)), 1)

    def test_smart_mode_acks_tasks_only(self):
        with tempfile.TemporaryDirectory() as td:
            now = [2000.0]
            core = self.make_core(td, clock=lambda: now[0])
            env = {"QQ_ACK_MODE": "smart"}
            with unittest.mock.patch.dict(os.environ, env):
                plain = self.group_burst()
                plain["texts"] = ["在吗"]
                core._maybe_send_ack(plain)
                self.assertEqual(os.listdir(td), [])
                task = self.group_burst()
                task["idempotency_key"] = "m9"
                task["texts"] = ["帮我画个鹈鹕"]
                core._maybe_send_ack(task)
                self.assertEqual(len(os.listdir(td)), 1)
                # Plain chat stays un-acked even long after (cold).
                now[0] = 3000.0
                cold = self.group_burst()
                cold["idempotency_key"] = "m10"
                cold["texts"] = ["在吗"]
                core._maybe_send_ack(cold)
                self.assertEqual(len(os.listdir(td)), 1)
                # Media bursts ack regardless of text.
                media = self.group_burst()
                media["idempotency_key"] = "m11"
                media["texts"] = ["这个呢"]
                media["media"] = [{"kind": "image", "path": "/tmp/x.jpg"}]
                core._maybe_send_ack(media)
                self.assertEqual(len(os.listdir(td)), 2)

    def test_worker_mode_no_immediate_ack_but_fallback(self):
        with tempfile.TemporaryDirectory() as td:
            os.makedirs(os.path.join(td, "sent"))
            now = [2000.0]
            core = self.make_core(td, clock=lambda: now[0])
            scheduled = []
            core._schedule_fallback_ack = scheduled.append
            with unittest.mock.patch.dict(os.environ,
                                          {"QQ_ACK_MODE": "worker"}):
                core._maybe_send_ack(self.group_burst())
                self.assertEqual(len(scheduled), 1)
                self.assertEqual(
                    [f for f in os.listdir(td) if f.endswith(".json")], [])
                # Fallback fires: no reply sent yet -> ack written.
                core._fallback_ack(self.group_burst())
                acks = [f for f in os.listdir(td) if f.endswith(".json")]
                self.assertEqual(len(acks), 1)
                # Fallback again: ack exists -> no second ack.
                now[0] = 2100.0
                core._fallback_ack(self.group_burst())
                self.assertEqual(
                    len([f for f in os.listdir(td)
                         if f.endswith(".json")]), 1)
                # Reply already sent -> fallback skips.
                b2 = self.group_burst()
                b2["idempotency_key"] = "m2"
                reply_name = qf.rc.burst_filename("qq", "m2")
                with open(os.path.join(td, "sent", reply_name), "w") as f:
                    f.write("{}")
                core._fallback_ack(b2)
                self.assertEqual(
                    len([f for f in os.listdir(td)
                         if f.endswith(".json")]), 1)

    def test_ack_disabled_by_env(self):
        with tempfile.TemporaryDirectory() as td:
            core = self.make_core(td)
            with unittest.mock.patch.dict(os.environ, {"QQ_ACK": "0"}):
                core._maybe_send_ack(self.group_burst())
            self.assertEqual(os.listdir(td), [])


class FullModeDispatchTests(unittest.TestCase):
    def make_core(self, ambient_dir):
        enqueued = []
        core = qf.QQFrontCore(FakeHttp(), lambda: FakeWS(), object(),
                              enqueued.append, clock=lambda: 1000.0,
                              sleep=lambda s: None, log=lambda *a: None,
                              allowed_openids={"M1"},
                              ambient_dir=ambient_dir)
        return core, enqueued

    def full_event(self, mid, member, content, mentions=None):
        return {"id": mid, "group_openid": "G1",
                "author": {"member_openid": member},
                "content": content, "mentions": mentions or [],
                "timestamp": "2026-12-04T14:00:00+08:00"}

    def test_unmentioned_records_ambient_without_wake(self):
        with tempfile.TemporaryDirectory() as td:
            core, enqueued = self.make_core(td)
            r = core._dispatch_message(
                "GROUP_MESSAGE_CREATE",
                self.full_event("a1", "M9", "今天天气不错"))
            self.assertEqual(r, "ambient")
            self.assertEqual(enqueued, [])
            with open(os.path.join(td, "group_G1.md")) as f:
                body = f.read()
            self.assertIn("群成员(M9)：今天天气不错", body)

    def test_ambient_line_shows_display_name(self):
        with tempfile.TemporaryDirectory() as td:
            core, enqueued = self.make_core(td)
            d = self.full_event("a9", "M9", "路过 <@M8>",
                                [{"id": "M8", "username": "阿八"}])
            d["author"]["username"] = "路人甲"
            d["author"]["member_nickname"] = "甲哥"
            r = core._dispatch_message("GROUP_MESSAGE_CREATE", d)
            self.assertEqual(r, "ambient")
            with open(os.path.join(td, "group_G1.md")) as f:
                body = f.read()
            self.assertIn("群成员(甲哥|M9)：路过 (@阿八|M8)", body)

    def test_name_cache_fills_later_id_only_events(self):
        with tempfile.TemporaryDirectory() as td:
            names_path = os.path.join(td, "names.json")
            enqueued = []
            core = qf.QQFrontCore(FakeHttp(), lambda: FakeWS(), object(),
                                  enqueued.append, clock=lambda: 1000.0,
                                  sleep=lambda s: None, log=lambda *a: None,
                                  ambient_dir=td,
                                  member_names_path=names_path)
            d1 = self.full_event("c1", "M9", "第一句")
            d1["author"]["member_nickname"] = "甲哥"
            core._dispatch_message("GROUP_MESSAGE_CREATE", d1)
            d2 = self.full_event("c2", "M9", "第二句")
            core._dispatch_message("GROUP_MESSAGE_CREATE", d2)
            with open(os.path.join(td, "group_G1.md")) as f:
                body = f.read()
            self.assertIn("群成员(甲哥|M9)：第二句", body)
            with open(names_path) as f:
                saved = json.load(f)
            self.assertEqual(saved["G1"]["M9"]["display_name"], "甲哥")

    def test_mentioned_owner_dispatches_and_dedupes(self):
        with tempfile.TemporaryDirectory() as td:
            core, enqueued = self.make_core(td)
            d = self.full_event("a2", "M1", "<@BOTID> 在吗",
                                [{"id": "BOTID", "is_you": True}])
            self.assertEqual(core._dispatch_message(
                "GROUP_MESSAGE_CREATE", d), "dispatch")
            self.assertEqual(core._dispatch_message(
                "GROUP_MESSAGE_CREATE", d), "ignored")
            self.assertEqual(len(enqueued), 1)

    def test_mentioned_stranger_dropped(self):
        with tempfile.TemporaryDirectory() as td:
            core, enqueued = self.make_core(td)
            d = self.full_event("a3", "M9", "<@BOTID> hi",
                                [{"id": "BOTID", "is_you": True}])
            self.assertEqual(core._dispatch_message(
                "GROUP_MESSAGE_CREATE", d), "ignored")
            self.assertEqual(enqueued, [])
            self.assertEqual(core.dropped_senders, 1)


class CoreFrameTests(unittest.TestCase):
    def test_hello_sets_heartbeat_interval(self):
        core, _h, _e = make_core()
        action = core.handle_frame({"op": 10,
                                    "d": {"heartbeat_interval": 30000}})
        self.assertEqual(action, "hello")
        self.assertEqual(core.heartbeat_interval, 30.0)

    def test_ready_stores_session(self):
        core, _h, _e = make_core()
        core.handle_frame({"op": 0, "t": "READY", "s": 1,
                           "d": {"session_id": "sess1"}})
        self.assertEqual(core.session_id, "sess1")
        self.assertEqual(core.seq, 1)

    def test_dispatch_enqueues_and_tracks_seq(self):
        core, _h, enq = make_core()
        action = core.handle_frame(GROUP_EVENT)
        self.assertEqual(action, "dispatch")
        self.assertEqual(len(enq), 1)
        self.assertEqual(core.seq, 7)

    def test_identify_payload_intents(self):
        core, _h, _e = make_core()
        p = core.identify_payload("tok")
        self.assertEqual(p["op"], 2)
        self.assertEqual(p["d"]["intents"], 1 << 25)
        self.assertEqual(p["d"]["token"], "QQBot tok")

    def test_resume_payload_after_ready(self):
        core, _h, _e = make_core()
        core.handle_frame({"op": 0, "t": "READY", "s": 3,
                           "d": {"session_id": "sess9"}})
        p = core.identify_payload("tok", resume=True)
        self.assertEqual(p["op"], 6)
        self.assertEqual(p["d"]["session_id"], "sess9")
        self.assertEqual(p["d"]["seq"], 3)

    def test_heartbeat_due(self):
        core, _h, _e = make_core()
        core.heartbeat_interval = 10
        ws = FakeWs([])
        self.assertTrue(core.maybe_heartbeat(ws, now=100.0))
        self.assertEqual(ws.sent[0]["op"], 1)
        self.assertFalse(core.maybe_heartbeat(ws, now=101.0))

    def test_full_session_flow(self):
        frames = [{"op": 10, "d": {"heartbeat_interval": 45000}},
                  {"op": 0, "t": "READY", "s": 1,
                   "d": {"session_id": "s1"}},
                  GROUP_EVENT]
        core, http, enq = make_core(frames=frames)
        held = {}

        orig_factory = core.ws_factory
        def factory(url):
            ws = orig_factory(url)
            held["ws"] = ws
            return ws
        core.ws_factory = factory
        with self.assertRaises(ConnectionError):
            core.run_session()  # script exhausts after the dispatch
        ws = held["ws"]
        self.assertEqual(ws.sent[0]["op"], 2)  # Identify was sent
        self.assertEqual(len(enq), 1)
        self.assertTrue(ws.closed)


class SenderTests(unittest.TestCase):
    def make_sender(self, now=1000.0):
        http = FakeHttp()
        tm = qf.TokenManager(http, "appid", "secret", clock=lambda: now)
        return qf.QQSender(http, tm, clock=lambda: now), http

    def test_passive_reply_body(self):
        sender, http = self.make_sender()
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        sender.send_bubble(burst["reply"],
                           {"type": "text", "text": "answer"}, "gmsg1")
        url, body, token = http.posts[-1]
        self.assertTrue(url.endswith("/v2/groups/G1/messages"))
        self.assertEqual(body["msg_id"], "gmsg1")
        self.assertEqual(body["msg_type"], 0)
        self.assertEqual(body["content"], "answer")
        self.assertEqual(token, "tok1")

    def test_msg_seq_increments_per_message(self):
        sender, http = self.make_sender()
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        for _ in range(2):
            sender.send_bubble(burst["reply"],
                               {"type": "text", "text": "x"}, "gmsg1")
        seqs = [b["msg_seq"] for _u, b, _t in http.posts
                if b.get("msg_id")]
        self.assertEqual(seqs, [1, 2])

    def test_expired_window_falls_back_to_active(self):
        # Owner policy: expired passive window -> proactive send.
        sender, h = self.make_sender(now=10000.0)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        result = sender.send_bubble(burst["reply"],
                                    {"type": "text", "text": "late"},
                                    "gmsg1", enqueued_at_ts=1000.0)
        self.assertTrue(result["active"])
        self.assertNotIn("msg_id", h.posts[-1][1])

    def test_expired_window_refused_when_fallback_off(self):
        import unittest.mock as mock
        sender, _h = self.make_sender(now=10000.0)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        with mock.patch.dict("os.environ", {"QQ_ACTIVE_FALLBACK": "0"}):
            with self.assertRaises(RuntimeError):
                sender.send_bubble(burst["reply"],
                                   {"type": "text", "text": "late"},
                                   "gmsg1", enqueued_at_ts=1000.0)

    def test_media_bubble_outside_upload_dirs_rejected(self):
        # Since 2026-12-09 media IS sent, but only from outbox-media/ or
        # media/qq/ on the front server — an arbitrary path is refused.
        sender, _h = self.make_sender()
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        with self.assertRaises(ValueError):
            sender.send_bubble(burst["reply"],
                               {"type": "image", "path": "/x.png"}, "gmsg1")


class ConnRetryTests(unittest.TestCase):
    """Fresh-connection retries after a connection-level drop (owner
    decision 2026-12-17: fixed 5s interval, up to 12 retries), only
    where reposting the same body cannot double-deliver."""

    def make_sender(self, http, now=1000.0, **kw):
        tm = qf.TokenManager(http, "appid", "secret", clock=lambda: now)
        self.sleeps = []
        kw.setdefault("sleep", self.sleeps.append)
        return qf.QQSender(http, tm, clock=lambda: now, **kw)

    def message_posts(self, http):
        return [b for _u, b, _t in http.posts if b.get("msg_id")]

    def test_passive_reply_retries_on_conn_drop(self):
        http = FlakyHttp([qf.HttpError(
            "Remote end closed connection without response",
            conn_error=True)])
        sender = self.make_sender(http)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        result = sender.send_bubble(burst["reply"],
                                    {"type": "text", "text": "answer"},
                                    "gmsg1")
        self.assertEqual(result["messages_sent"], 1)
        posts = self.message_posts(http)
        self.assertEqual(len(posts), 2)
        # Same (msg_id, msg_seq) on the retry: platform dedupe key.
        self.assertEqual(posts[0]["msg_seq"], posts[1]["msg_seq"])
        # One retry, after the fixed 5s interval.
        self.assertEqual(self.sleeps, [5.0])

    def test_multiple_conn_drops_then_success(self):
        http = FlakyHttp([qf.HttpError("drop", conn_error=True),
                          qf.HttpError("drop", conn_error=True),
                          qf.HttpError("drop", conn_error=True)])
        sender = self.make_sender(http)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        result = sender.send_bubble(burst["reply"],
                                    {"type": "text", "text": "answer"},
                                    "gmsg1")
        self.assertEqual(result["messages_sent"], 1)
        posts = self.message_posts(http)
        self.assertEqual(len(posts), 4)
        self.assertTrue(all(p["msg_seq"] == posts[0]["msg_seq"]
                            for p in posts))
        self.assertEqual(self.sleeps, [5.0, 5.0, 5.0])

    def test_conn_drops_terminal_after_max_retries(self):
        http = FlakyHttp([qf.HttpError("drop", conn_error=True)] * 10)
        sender = self.make_sender(http, conn_retry_max=3,
                                  conn_retry_interval=5.0)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        with self.assertRaises(qf.HttpError):
            sender.send_bubble(burst["reply"],
                               {"type": "text", "text": "answer"}, "gmsg1")
        # Initial attempt + 3 retries, then terminal.
        self.assertEqual(len(self.message_posts(http)), 4)
        self.assertEqual(self.sleeps, [5.0, 5.0, 5.0])

    def test_non_conn_network_error_not_retried(self):
        http = FlakyHttp([qf.HttpError("network error: timed out",
                                       conn_error=False)])
        sender = self.make_sender(http)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        with self.assertRaises(qf.HttpError):
            sender.send_bubble(burst["reply"],
                               {"type": "text", "text": "answer"}, "gmsg1")
        self.assertEqual(len(self.message_posts(http)), 1)

    def test_active_send_never_conn_retries(self):
        http = FlakyHttp([qf.HttpError("drop", conn_error=True)])
        sender = self.make_sender(http)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        with self.assertRaises(qf.HttpError):
            sender.send_active({"reply": burst["reply"],
                                "bubbles": [{"type": "text",
                                             "text": "proactive"}]})
        self.assertEqual(len(http.posts), 2)  # token + one attempt

    def test_conn_retry_dedupe_means_first_attempt_landed(self):
        http = FlakyHttp([
            qf.HttpError("Remote end closed", conn_error=True),
            qf.HttpError('HTTP 400 from x: {"code":40054005}',
                         status=400)])
        sender = self.make_sender(http)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        result = sender.send_bubble(burst["reply"],
                                    {"type": "text", "text": "answer"},
                                    "gmsg1")
        self.assertEqual(result["messages_sent"], 1)
        # Exactly two attempts, same seq: no third (duplicate) post.
        posts = self.message_posts(http)
        self.assertEqual(len(posts), 2)
        self.assertEqual(posts[0]["msg_seq"], posts[1]["msg_seq"])

    def test_dedupe_after_multiple_retries_means_landed(self):
        http = FlakyHttp([
            qf.HttpError("Remote end closed", conn_error=True),
            qf.HttpError("Remote end closed", conn_error=True),
            qf.HttpError('HTTP 400 from x: {"code":40054005}',
                         status=400)])
        sender = self.make_sender(http)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        result = sender.send_bubble(burst["reply"],
                                    {"type": "text", "text": "answer"},
                                    "gmsg1")
        self.assertEqual(result["messages_sent"], 1)
        posts = self.message_posts(http)
        self.assertEqual(len(posts), 3)
        self.assertTrue(all(p["msg_seq"] == posts[0]["msg_seq"]
                            for p in posts))
        self.assertEqual(self.sleeps, [5.0, 5.0])

    def test_conn_retry_markdown_dedupe_no_plain_resend(self):
        http = FlakyHttp([
            qf.HttpError("Remote end closed", conn_error=True),
            qf.HttpError('HTTP 400 from x: {"code":40054005}',
                         status=400)])
        tm = qf.TokenManager(http, "appid", "secret", clock=lambda: 1000.0)
        sender = qf.QQSender(http, tm, clock=lambda: 1000.0,
                             markdown=True, sleep=lambda s: None)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        result = sender.send_bubble(burst["reply"],
                                    {"type": "markdown", "text": "**hi**"},
                                    "gmsg1")
        self.assertEqual(result["messages_sent"], 1)
        posts = self.message_posts(http)
        self.assertEqual(len(posts), 2)
        self.assertTrue(all(b["msg_type"] == 2 for b in posts))

    def test_first_attempt_dedupe_reposts_with_fresh_seq(self):
        http = FlakyHttp([
            qf.HttpError('HTTP 400 from x: {"code":40054005}',
                         status=400)])
        sender = self.make_sender(http)
        burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
        result = sender.send_bubble(burst["reply"],
                                    {"type": "text", "text": "answer"},
                                    "gmsg1")
        self.assertEqual(result["messages_sent"], 1)
        posts = self.message_posts(http)
        self.assertEqual(len(posts), 2)
        self.assertNotEqual(posts[0]["msg_seq"], posts[1]["msg_seq"])

    def test_token_fetch_retries_once_on_conn_drop(self):
        http = FlakyTokenHttp()
        tm = qf.TokenManager(http, "appid", "secret", clock=lambda: 0.0)
        self.assertEqual(tm.get(), "tok1")
        self.assertEqual(http.token_attempts, 2)

    def test_transport_normalizes_remote_disconnected(self):
        import http.client as http_client

        class DropOpener:
            def open(self, req, timeout=None):
                raise http_client.RemoteDisconnected(
                    "Remote end closed connection without response")

        transport = qf.HttpTransport(opener=DropOpener())
        with self.assertRaises(qf.HttpError) as ctx:
            transport.post_json("https://example.invalid/x", {})
        self.assertTrue(ctx.exception.conn_error)
        self.assertIsNone(ctx.exception.status)

    def test_transport_timeout_is_not_conn_error(self):
        import urllib.error

        class TimeoutOpener:
            def open(self, req, timeout=None):
                raise urllib.error.URLError(TimeoutError("timed out"))

        transport = qf.HttpTransport(opener=TimeoutOpener())
        with self.assertRaises(qf.HttpError) as ctx:
            transport.post_json("https://example.invalid/x", {})
        self.assertFalse(ctx.exception.conn_error)


class OutboxTests(unittest.TestCase):
    def test_outbox_round_trip_and_failure(self):
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            burst = qf.parse_message_event(GROUP_EVENT["t"],
                                           GROUP_EVENT["d"])
            reply = {"version": 1, "channel": "qq",
                     "idempotency_key": "gmsg1", "reply": burst["reply"],
                     "bubbles": [{"type": "text", "text": "ok"}]}
            with open(os.path.join(outbox, "r.json"), "w") as f:
                json.dump(reply, f)
            sender, _h = self.make_sender_ok()
            outcomes = qf.process_outbox_once(outbox, sender)
            self.assertEqual(outcomes, [("r.json", True)])
            self.assertTrue(rc.scan_json_dir(
                os.path.join(outbox, "sent")))

    def make_sender_ok(self):
        http = FakeHttp()
        tm = qf.TokenManager(http, "appid", "secret", clock=lambda: 0.0)
        return qf.QQSender(http, tm, clock=lambda: 0.0), http

    def test_wrong_channel_is_skipped_untouched(self):
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            reply = {"version": 1, "channel": "wechat",
                     "idempotency_key": "m1",
                     "reply": {"to": "u1", "context_token": "ctx"},
                     "bubbles": [{"type": "text", "text": "ok"}]}
            path = os.path.join(outbox, "r.json")
            with open(path, "w") as f:
                json.dump(reply, f)
            sender, http = self.make_sender_ok()
            outcomes = qf.process_outbox_once(outbox, sender)
            self.assertEqual(outcomes, [])
            self.assertTrue(os.path.exists(path))
            self.assertEqual(rc.scan_json_dir(
                os.path.join(outbox, "failed")), [])
            self.assertEqual(
                [p for p in http.posts if p[1].get("msg_id")], [])

    def test_watcher_start_recovers_stranded_claim(self):
        # Recovery is channel-scoped since 2026-12-04: the outbox is
        # shared, so the QQ watcher touches only 'qq-*' claims and must
        # leave another channel's in-flight claim alone. Since
        # 2026-12-16 a stranded QQ claim is REQUEUED for resume (its
        # SendProgress pins msg_seqs, so resuming cannot double-send)
        # instead of being settled into failed/.
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            stranded = os.path.join(outbox, "qq-stuck-1.json.sending")
            other = os.path.join(outbox, "wechat-stuck-2.json.sending")
            old = time.time() - 301
            for p in (stranded, other):
                with open(p, "w") as f:
                    json.dump({"x": 1}, f)
                os.utime(p, (old, old))
            sender, _h = self.make_sender_ok()
            stop = threading.Event()
            stop.set()
            qf.outbox_watcher(outbox, sender, stop)
            self.assertFalse(os.path.exists(stranded))
            self.assertTrue(os.path.exists(
                os.path.join(outbox, "qq-stuck-1.json")))
            failed = rc.scan_json_dir(os.path.join(outbox, "failed"))
            self.assertFalse(any("qq-stuck-1" in p for p in failed))
            self.assertTrue(os.path.exists(other))  # not this front's claim
            self.assertFalse(any("wechat-stuck-2" in p for p in failed))


class StdlibWsFrameTests(unittest.TestCase):
    """Frame codec exercised over a local socketpair (no network)."""

    def test_recv_unmasked_text_frame_and_send_masked(self):
        a, b = socket.socketpair()
        try:
            ws = qf.StdlibWebSocket.__new__(qf.StdlibWebSocket)
            ws._sock = a
            ws._buf = b""
            # Fields __init__ sets since the 2026-12-04 fix: the full
            # socket timeout, and the fragment buffer of a message
            # still being received.
            ws._timeout = 5
            ws._frag = []
            payload = b"hello qq"
            b.sendall(bytes([0x81, len(payload)]) + payload)
            self.assertEqual(ws.recv_text(), "hello qq")
            ws.send_text("pong-text")
            head = b.recv(2)
            self.assertEqual(head[0], 0x81)
            self.assertTrue(head[1] & 0x80)  # client frames are masked
            ln = head[1] & 0x7F
            mask = b.recv(4)
            raw = b.recv(ln)
            plain = bytes(x ^ mask[i % 4] for i, x in enumerate(raw))
            self.assertEqual(plain, b"pong-text")
        finally:
            a.close()
            b.close()


class SessionPersistenceTests(unittest.TestCase):
    def make_persistent_core(self, path, now=1000.0):
        http = FakeHttp()
        tokens = qf.TokenManager(http, "appid", "secret-value")
        return qf.QQFrontCore(http, lambda url: FakeWs([]), tokens,
                              lambda b: None, clock=lambda: now,
                              sleep=lambda s: None, log=lambda *a: None,
                              session_state_path=path)

    def test_session_survives_restart_for_resume(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "session.json")
            core = self.make_persistent_core(path)
            core.handle_frame({"op": 0, "s": 3, "t": "READY",
                               "d": {"session_id": "sess-1"}})
            core.handle_frame(GROUP_EVENT)  # s=7
            self.assertTrue(os.path.exists(path))
            # Simulated process restart: a fresh core loads the
            # persisted session and can Resume instead of Identify.
            core2 = self.make_persistent_core(path)
            self.assertEqual(core2.session_id, "sess-1")
            self.assertEqual(core2.seq, 7)
            payload = core2.identify_payload("tok", resume=True)
            self.assertEqual(payload["op"], 6)
            self.assertEqual(payload["d"]["session_id"], "sess-1")
            self.assertEqual(payload["d"]["seq"], 7)

    def test_stale_session_discarded(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "session.json")
            core = self.make_persistent_core(path, now=1000.0)
            core.handle_frame({"op": 0, "s": 3, "t": "READY",
                               "d": {"session_id": "sess-old"}})
            core2 = self.make_persistent_core(path, now=1000.0 + 90000)
            self.assertIsNone(core2.session_id)

    def test_dedupe_survives_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "session.json")
            enqueued = []
            http = FakeHttp()
            tokens = qf.TokenManager(http, "appid", "secret-value")
            core = qf.QQFrontCore(http, lambda url: FakeWs([]), tokens,
                                  enqueued.append, clock=lambda: 1000.0,
                                  sleep=lambda s: None,
                                  log=lambda *a: None,
                                  session_state_path=path)
            core.handle_frame({"op": 0, "s": 3, "t": "READY",
                               "d": {"session_id": "sess-1"}})
            core.handle_frame(GROUP_EVENT)
            self.assertEqual(len(enqueued), 1)
            # Restart + Resume replay of the same event: no re-enqueue.
            core2 = qf.QQFrontCore(http, lambda url: FakeWs([]), tokens,
                                   enqueued.append, clock=lambda: 1000.0,
                                   sleep=lambda s: None,
                                   log=lambda *a: None,
                                   session_state_path=path)
            core2.handle_frame(GROUP_EVENT)
            self.assertEqual(len(enqueued), 1)

    def test_clear_session_removes_file(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "session.json")
            core = self.make_persistent_core(path)
            core.handle_frame({"op": 0, "s": 3, "t": "READY",
                               "d": {"session_id": "sess-1"}})
            core._clear_session()
            self.assertIsNone(core.session_id)
            self.assertFalse(os.path.exists(path))


class SendRecoveryTests(unittest.TestCase):
    class Death(BaseException):
        pass

    def make_sender(self, http, ledger=None):
        tm = qf.TokenManager(http, "appid", "secret", clock=lambda: 1000.0)
        return qf.QQSender(http, tm, clock=lambda: 1000.0,
                           ledger=ledger or qf.SeqLedger(clock=lambda: 1000.0))

    def test_death_mid_send_resumes_without_duplicates(self):
        with tempfile.TemporaryDirectory() as d:
            ppath = os.path.join(d, "claim.progress.json")
            burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
            reply = {"reply": burst["reply"],
                     "bubbles": [{"type": "text", "text": "one"},
                                 {"type": "text", "text": "two"}],
                     "idempotency_key": "gmsg1",
                     "in_reply_to_enqueued_ts": 1000.0}
            http = FakeHttp()
            ledger = qf.SeqLedger(clock=lambda: 1000.0)
            sender = self.make_sender(http, ledger)
            orig_post = http.post_json
            calls = {"n": 0}

            def dying_post(url, body, token=None):
                if url != qf.TOKEN_URL:
                    calls["n"] += 1
                    if calls["n"] == 2:
                        raise SendRecoveryTests.Death()
                return orig_post(url, body, token=None)

            http.post_json = dying_post
            with self.assertRaises(SendRecoveryTests.Death):
                sender.send_reply(reply, progress=qf.SendProgress(ppath))
            http.post_json = orig_post
            # New process: same ledger + progress file.
            sender2 = self.make_sender(http, ledger)
            result = sender2.send_reply(reply,
                                        progress=qf.SendProgress(ppath))
            self.assertEqual(result["messages_sent"], 2)
            posts = [b for _u, b, _t in http.posts if b.get("msg_id")]
            # Bubble 1 sent once (seq 1); bubble 2 reposted with its
            # pinned seq 2, never a fresh seq 3.
            self.assertEqual([(b["content"], b["msg_seq"]) for b in posts],
                             [("one", 1), ("two", 2)])

    def test_recovery_repost_rejection_treated_as_delivered(self):
        with tempfile.TemporaryDirectory() as d:
            ppath = os.path.join(d, "claim.progress.json")
            prog = qf.SendProgress(ppath)
            prog.pin(0, 1)  # previous process attempted seq 1, then died
            burst = qf.parse_message_event(GROUP_EVENT["t"], GROUP_EVENT["d"])
            reply = {"reply": burst["reply"],
                     "bubbles": [{"type": "text", "text": "one"}],
                     "idempotency_key": "gmsg1",
                     "in_reply_to_enqueued_ts": 1000.0}
            http = FakeHttp()
            ledger = qf.SeqLedger(clock=lambda: 1000.0)
            ledger.reserve("gmsg1")  # the dead process's reservation
            sender = self.make_sender(http, ledger)
            orig_post = http.post_json

            def rejecting_post(url, body, token=None):
                if url != qf.TOKEN_URL:
                    raise qf.HttpError(400, "duplicate msg_seq")
                return orig_post(url, body, token=None)

            http.post_json = rejecting_post
            result = sender.send_reply(reply, progress=qf.SendProgress(ppath))
            self.assertEqual(result["messages_sent"], 1)

    def test_requeue_stranded_sending(self):
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            claimed = os.path.join(outbox, "qq-abc.json.sending")
            with open(claimed, "w") as f:
                f.write("{}")
            old = time.time() - 600
            os.utime(claimed, (old, old))
            out = qf.requeue_stranded_sending(outbox)
            self.assertEqual(out, [os.path.join(outbox, "qq-abc.json")])
            self.assertTrue(os.path.exists(os.path.join(outbox, "qq-abc.json")))


class EventShapeTests(unittest.TestCase):
    def test_shape_logs_keys_not_values(self):
        d = {"id": "ROBOT1.0_secretmsgid", "content": "hello world",
             "author": {"member_openid": "ABC123", "username": "someone"},
             "attachments": [{"url": "https://example.invalid/x.png",
                              "content_type": "image/png"}],
             "msg_ref": {"msg_id": "ROBOT1.0_quoted"}}
        shape = qf._event_shape(d)
        for leaked in ("secretmsgid", "hello world", "ABC123",
                       "someone", "example.invalid", "image/png",
                       "quoted"):
            self.assertNotIn(leaked, shape)
        for key in ("id", "content", "author", "member_openid",
                    "attachments", "msg_ref", "msg_id"):
            self.assertIn(key, shape)
        self.assertIn("str(11)", shape)  # content length only
        self.assertIn("[1 x", shape)

    def test_shape_depth_cap(self):
        d = {"a": {"b": {"c": {"d": {"e": 1}}}}}
        self.assertIn("{...}", qf._event_shape(d))

    def test_ext_entries_show_all_keys_not_values(self):
        # message_scene.ext packs "key=value" metadata; discovery
        # needs every entry's key (a quote may add one past the
        # first), never the values.
        d = {"message_scene": {
            "ext": ["msg_idx=REFIDX_secretvalue",
                    "ref_msg_id=ROBOT1.0_hidden",
                    "plainblobwithoutkey",
                    "weird key=alsohidden"],
            "source": "default"}}
        shape = qf._event_shape(d)
        self.assertIn("msg_idx=str(", shape)
        self.assertIn("ref_msg_id=str(", shape)
        for leaked in ("REFIDX", "secretvalue", "ROBOT1.0_hidden",
                       "plainblobwithoutkey", "alsohidden"):
            self.assertNotIn(leaked, shape)

    def test_shape_logged_for_ambient_and_dispatch_once(self):
        # A quoted message that does not @ the bot takes the
        # ambient branch; it must still leave a shape sample,
        # and a dispatched message must log exactly once.
        import unittest.mock as mock
        with tempfile.TemporaryDirectory() as td:
            logs = []
            enqueued = []
            core = qf.QQFrontCore(
                FakeHttp(), lambda: FakeWS(), object(),
                enqueued.append, clock=lambda: 1000.0,
                sleep=lambda s: None, log=logs.append,
                allowed_openids={"M1"}, ambient_dir=td)
            base = {"group_openid": "G1",
                    "author": {"member_openid": "M9"},
                    "timestamp": "2026-12-04T14:00:00+08:00"}
            with mock.patch.dict("os.environ",
                                 {"QQ_LOG_EVENT_SHAPE": "1"}):
                r = core._dispatch_message(
                    "GROUP_MESSAGE_CREATE",
                    dict(base, id="s1", content="路过说一句",
                         mentions=[]))
                self.assertEqual(r, "ambient")
                shapes = [ln for ln in logs if "event shape" in ln]
                self.assertEqual(len(shapes), 1)
                self.assertIn("GROUP_MESSAGE_CREATE", shapes[0])
                self.assertNotIn("路过说一句", shapes[0])
                r = core._dispatch_message(
                    "GROUP_MESSAGE_CREATE",
                    dict(base, id="s2", content="<@BOTID> 在吗",
                         mentions=[{"id": "BOTID", "is_you": True}],
                         author={"member_openid": "M1"}))
                self.assertEqual(r, "dispatch")
                shapes = [ln for ln in logs if "event shape" in ln]
                self.assertEqual(len(shapes), 2)


if __name__ == "__main__":
    unittest.main()


class RaceDownloadTests(BreakerIsolatedTests):
    """Direct and PC routes race: the first success wins, so a
    stalled direct path stops taxing the reply (2026-12-20)."""

    HOST = "multimedia.nt.qq.com.cn"
    URL = "https://multimedia.nt.qq.com.cn/download?x=1"

    class R:
        def __init__(self, rc, out=""):
            self.returncode, self.stdout, self.stderr = rc, out, ""

    def env(self):
        return unittest.mock.patch.dict(
            os.environ, {"HTTPS_PROXY": "http://u:p@proxy:3128",
                         "QQ_MEDIA_PC_HOST": "user@test-pc",
                         "QQ_MEDIA_PC_STAGGER_SECS": "0"})

    def pc_runner_for(self, calls, delay=0.0):
        def fake_runner(cmd, inp=None, timeout=90):
            calls.append(cmd[0])
            if cmd[0] == "ssh" and inp:
                if "sys.stdout.buffer.write" in inp:
                    m = re.search(r"seek\((\d+)\)", inp)
                    n = re.search(r"read\((\d+)\)", inp)
                    start = int(m.group(1)); length = int(n.group(1))
                    return self.R(0, b"abc"[start:start + length])
                if delay:
                    time.sleep(delay)
                return self.R(0, "OK C:\\Temp\\qqmedia-x.bin 3")
            return self.R(0)
        return fake_runner

    def ok_opener(self, delay=0.0):
        class OkOpener:
            def open(self, req, timeout=None):
                if delay:
                    time.sleep(delay)

                class Resp:
                    headers = {}
                    def __enter__(self):
                        return self
                    def __exit__(self, *a):
                        return False
                    def read(self, n=-1):
                        return b""
                return Resp()
        return OkOpener()

    def test_pc_wins_over_slow_direct(self):
        class SlowDeadOpener:
            def __init__(self):
                self.calls = 0

            def open(self, req, timeout=None):
                self.calls += 1
                if self.calls > 1:
                    time.sleep(3)  # the retry stalls; PC must win
                raise TimeoutError("The read operation timed out")

        with tempfile.TemporaryDirectory() as td:
            dest = os.path.join(td, "x.jpg")
            with self.env():
                started = time.time()
                out = qf.download_attachment(
                    self.URL, dest, opener=SlowDeadOpener(),
                    pc_runner=self.pc_runner_for([]))
                elapsed = time.time() - started
            self.assertEqual(out, dest)
            self.assertLess(elapsed, 2.5)
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), b"abc")
            # Bookkeeping marks the host dead once direct ends.
            deadline = time.time() + 5
            while time.time() < deadline and \
                    qf._direct_breaker_state(self.HOST) != "open":
                time.sleep(0.1)
            self.assertEqual(qf._direct_breaker_state(self.HOST), "open")

    def test_direct_wins_probe_and_clears_breaker(self):
        with qf._direct_breaker_lock:
            qf._direct_dead_until[self.HOST] = time.time() - 1
            qf._breaker_save_locked()
        self.assertEqual(qf._direct_breaker_state(self.HOST), "probe")
        with tempfile.TemporaryDirectory() as td:
            dest = os.path.join(td, "x.jpg")
            with self.env():
                started = time.time()
                out = qf.download_attachment(
                    self.URL, dest, opener=self.ok_opener(),
                    pc_runner=self.pc_runner_for([], delay=2))
                elapsed = time.time() - started
            self.assertEqual(out, dest)
            self.assertLess(elapsed, 1.5)
            self.assertEqual(
                qf._direct_breaker_state(self.HOST), "closed")

    def test_healthy_direct_never_touches_pc(self):
        # Race-first routing: the PC racer waits out the stagger
        # and stands down when direct has already won.
        with tempfile.TemporaryDirectory() as td:
            dest = os.path.join(td, "x.jpg")
            pc_calls = []
            env = unittest.mock.patch.dict(
                os.environ, {"HTTPS_PROXY": "http://u:p@proxy:3128",
                             "QQ_MEDIA_PC_HOST": "user@test-pc",
                             "QQ_MEDIA_PC_STAGGER_SECS": "60"})
            with env:
                out = qf.download_attachment(
                    self.URL, dest, opener=self.ok_opener(),
                    pc_runner=self.pc_runner_for(pc_calls))
            self.assertEqual(out, dest)
            self.assertEqual(pc_calls, [])


class AsyncMediaTests(BreakerIsolatedTests):
    """Bursts enqueue before media bytes land; background jobs
    drop .done/.error markers (2026-12-20)."""

    def make_core(self, media_dir):
        core = qf.QQFrontCore.__new__(qf.QQFrontCore)
        core.log = lambda *a: None
        core.media_dir = media_dir
        core.fetch_media = None
        core._media_async = True
        core._media_jobs = {}
        core._media_jobs_lock = threading.Lock()
        core._media_sem = threading.Semaphore(4)
        core._pending_media_jobs = []
        core.media_resume_dirs = ()
        core._recent_msg_ids = []
        core.allowed_openids = frozenset()
        core._learn_and_enrich_names = lambda d: None
        core._maybe_send_ack = lambda burst: None
        return core

    def group_event(self):
        return {
            "id": "m-async-1",
            "group_openid": "G1",
            "content": "看这个",
            "author": {"member_openid": "U1", "username": "小明"},
            "mentions": [{"id": "BOT", "is_you": True}],
            "attachments": [{
                "content_type": "image/jpeg",
                "filename": "x.jpg",
                "url": "https://multimedia.nt.qq.com.cn/download?x=1",
            }],
            "timestamp": "2026-12-20T00:32:25+08:00",
        }

    def test_parse_defer_marks_pending_without_downloading(self):
        jobs = []

        def defer(url, dest):
            jobs.append((url, dest))
            return "pending"

        with tempfile.TemporaryDirectory() as td:
            burst = qf.parse_message_event(
                "GROUP_MESSAGE_CREATE", self.group_event(),
                media_dir=td, defer_media=defer)
            self.assertEqual(len(jobs), 1)
            self.assertEqual(burst["media"][0]["status"], "pending")
            self.assertTrue(burst["media"][0]["path"].endswith(".jpg"))
            self.assertFalse(os.path.exists(burst["media"][0]["path"]))

    def test_dispatch_enqueues_before_download_completes(self):
        release = threading.Event()

        def slow_download(url, dest, **kw):
            release.wait(5)
            with open(dest, "wb") as f:
                f.write(b"img")
            return dest

        with tempfile.TemporaryDirectory() as td:
            core = self.make_core(td)
            enqueued = []
            core.enqueue = enqueued.append
            with unittest.mock.patch.object(
                    qf, "download_attachment", slow_download):
                result = core._dispatch_message("GROUP_MESSAGE_CREATE",
                                        self.group_event())
                self.assertEqual(result, "dispatch")
                # Enqueued already, download still blocked.
                self.assertEqual(len(enqueued), 1)
                dest = enqueued[0]["media"][0]["path"]
                self.assertEqual(enqueued[0]["media"][0]["status"],
                                 "pending")
                self.assertFalse(os.path.exists(dest + ".done"))
                release.set()
                deadline = time.time() + 5
                while time.time() < deadline and \
                        not os.path.exists(dest + ".done"):
                    time.sleep(0.05)
                self.assertTrue(os.path.exists(dest + ".done"))
                with open(dest, "rb") as f:
                    self.assertEqual(f.read(), b"img")

    def test_media_job_failure_writes_error_marker(self):
        def failing_download(url, dest, **kw):
            raise TimeoutError("cdn stalled")

        with tempfile.TemporaryDirectory() as td:
            core = self.make_core(td)
            dest = os.path.join(td, "y.jpg")
            with unittest.mock.patch.object(
                    qf, "download_attachment", failing_download):
                core._start_media_jobs(
                    [("https://multimedia.nt.qq.com.cn/d?x=1", dest)],
                    "k1")
                deadline = time.time() + 5
                while time.time() < deadline and \
                        not os.path.exists(dest + ".error"):
                    time.sleep(0.05)
            self.assertTrue(os.path.exists(dest + ".error"))
            with open(dest + ".error", encoding="utf-8") as f:
                self.assertIn("cdn stalled", f.read())

    def test_resume_pending_media_after_restart(self):
        def ok_download(url, dest, **kw):
            with open(dest, "wb") as f:
                f.write(b"img")
            return dest

        with tempfile.TemporaryDirectory() as td:
            media_dir = os.path.join(td, "media")
            inbox = os.path.join(td, "inbox")
            os.makedirs(media_dir)
            os.makedirs(inbox)
            dest = os.path.join(media_dir, "z.jpg")
            burst = rc.make_burst(
                channel="qq", idempotency_key="m9",
                sender={"id": "U1", "scope": "group"},
                reply={"target": "group", "group_openid": "G1",
                       "msg_id": "m9",
                       "api_path": "/v2/groups/G1/messages"},
                messages=[{"message_id": "m9", "kind": "image",
                           "media_path": dest,
                           "media_status": "pending",
                           "media_url":
                               "https://multimedia.nt.qq.com.cn/d?x=1",
                           "file_name": "z.jpg"}])
            rc.atomic_write_json(
                os.path.join(inbox, rc.burst_filename("qq", "m9")), burst)
            core = self.make_core(media_dir)
            core.media_resume_dirs = (inbox,)
            with unittest.mock.patch.object(
                    qf, "download_attachment", ok_download):
                self.assertEqual(core.resume_pending_media(), 1)
                deadline = time.time() + 5
                while time.time() < deadline and \
                        not os.path.exists(dest + ".done"):
                    time.sleep(0.05)
            self.assertTrue(os.path.exists(dest + ".done"))


class PcCopyBackTests(unittest.TestCase):
    """PC copy-back streams the temp file in parallel chunks
    (single-stream throughput through the proxy+Tailscale path
    caps ~110KB/s; measured 2026-12-20) and deletes the remote
    temp file off the critical path."""

    PATTERN = bytes(range(256)) * 20000  # 5,120,000 bytes

    class R:
        def __init__(self, rc, out=b""):
            self.returncode, self.stdout, self.stderr = rc, out, ""

    def env(self):
        return unittest.mock.patch.dict(
            os.environ, {"HTTPS_PROXY": "http://u:p@proxy:3128",
                         "QQ_MEDIA_PC_HOST": "user@test-pc"})

    def make_runner(self, size, stream_calls, fail_once_chunk=None,
                    fail_chunk=None, del_calls=None):
        state = {"failed": set()}

        def fake_runner(cmd, inp=None, timeout=90):
            if cmd[0] == "ssh" and inp:
                if "sys.stdout.buffer.write" in inp:
                    m = re.search(r"seek\((\d+)\)", inp)
                    n = re.search(r"read\((\d+)\)", inp)
                    start = int(m.group(1))
                    length = int(n.group(1))
                    stream_calls.append((start, length))
                    idx = start  # identify chunk by its start offset
                    if fail_chunk is not None and start == fail_chunk:
                        return self.R(1, b"")
                    if (fail_once_chunk is not None
                            and start == fail_once_chunk
                            and idx not in state["failed"]):
                        state["failed"].add(idx)
                        return self.R(1, b"")
                    return self.R(
                        0, self.PATTERN[start:start + length])
                return self.R(
                    0, f"OK C:\\\\Temp\\\\qqmedia-x.bin {size}")
            if del_calls is not None and cmd[0] == "ssh":
                del_calls.append(cmd[-1])
            return self.R(0)

        return fake_runner

    def fetch(self, td, size, **kw):
        stream_calls = []
        dest = os.path.join(td, "x.bin")
        runner = self.make_runner(size, stream_calls, **kw)
        with self.env():
            out = qf._pc_fetch(
                "https://multimedia.nt.qq.com.cn/download?x=1",
                dest, 20 * 1024 * 1024, runner=runner)
        return out, dest, stream_calls

    def test_parallel_chunks_assemble_in_order(self):
        with tempfile.TemporaryDirectory() as td:
            out, dest, calls = self.fetch(td, 3_000_000)
            self.assertEqual(out, dest)
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), self.PATTERN[:3_000_000])
            # 3MB -> min(8, ceil(3e6/512K)) = 6 chunks, contiguous
            self.assertEqual(len(calls), 6)
            bounds = sorted(calls)
            pos = 0
            for start, length in bounds:
                self.assertEqual(start, pos)
                pos += length
            self.assertEqual(pos, 3_000_000)

    def test_small_file_single_stream(self):
        with tempfile.TemporaryDirectory() as td:
            _, dest, calls = self.fetch(td, 3)
            self.assertEqual(calls, [(0, 3)])
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), self.PATTERN[:3])

    def test_chunk_retry_once(self):
        # 3MB in 6 chunks: chunk starts are size*i//6
        fail_start = 3_000_000 * 2 // 6
        with tempfile.TemporaryDirectory() as td:
            _, dest, calls = self.fetch(
                td, 3_000_000, fail_once_chunk=fail_start)
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), self.PATTERN[:3_000_000])
            starts = [c[0] for c in calls]
            self.assertEqual(starts.count(fail_start), 2)

    def test_chunk_persistent_failure_raises_and_cleans(self):
        fail_start = 3_000_000 * 1 // 6
        with tempfile.TemporaryDirectory() as td:
            stream_calls = []
            dest = os.path.join(td, "x.bin")
            runner = self.make_runner(
                3_000_000, stream_calls, fail_chunk=fail_start)
            with self.env():
                with self.assertRaises(RuntimeError):
                    qf._pc_fetch(
                        "https://multimedia.nt.qq.com.cn/download?x=1",
                        dest, 20 * 1024 * 1024, runner=runner)
            self.assertFalse(os.path.exists(dest))
            self.assertFalse(os.path.exists(dest + ".part"))

    def test_delete_runs_after_landing(self):
        del_calls = []
        with tempfile.TemporaryDirectory() as td:
            _, dest, _ = self.fetch(td, 3, del_calls=del_calls)
            self.assertTrue(os.path.exists(dest))
            deadline = time.time() + 3
            while time.time() < deadline and not del_calls:
                time.sleep(0.05)
            self.assertTrue(del_calls)
            self.assertIn("del ", del_calls[0])

    def test_timings_recorded(self):
        with tempfile.TemporaryDirectory() as td:
            stream_calls = []
            dest = os.path.join(td, "x.bin")
            runner = self.make_runner(3_000_000, stream_calls)
            timings = {}
            with self.env():
                qf._pc_fetch(
                    "https://multimedia.nt.qq.com.cn/download?x=1",
                    dest, 20 * 1024 * 1024, runner=runner,
                    timings=timings)
            self.assertEqual(timings["pc_chunks"], 6)
            self.assertEqual(timings["pc_size"], 3_000_000)
            self.assertIn("pc_download_secs", timings)
            self.assertIn("pc_copyback_secs", timings)


class FakeSock:
    """Minimal socket stand-in for http.client.HTTPResponse."""

    def __init__(self, responder):
        self._responder = responder
        self.request = b""
        self.closed = False

    def sendall(self, data):
        self.request += data

    def makefile(self, mode, buffering=None):
        import io
        return io.BytesIO(self._responder(self.request))

    def settimeout(self, _t):
        pass

    def close(self):
        self.closed = True


class IpDirectTests(unittest.TestCase):
    """IP-based direct fetch: DoH resolve + CONNECT-by-IP race.
    Hostname CONNECT stalls for multimedia.nt.qq.com.cn through
    the egress proxy; real edge IPs answer (2026-12-20)."""

    HOSTS = ("qq.com", "qq.com.cn", "qpic.cn")
    URL = "https://multimedia.nt.qq.com.cn/download?x=1"

    def ok200(self, body=b"hello"):
        return lambda req: (
            b"HTTP/1.1 200 OK\r\nContent-Length: "
            + str(len(body)).encode() + b"\r\n\r\n" + body)

    def fetch(self, td, connector, resolver=None, cap=1000):
        dest = os.path.join(td, "x.bin")
        tmp = dest + ".part"
        out = qf._direct_attempt_ip(
            self.URL, dest, tmp, cap, self.HOSTS, 5,
            resolver=resolver or (lambda h: ["1.1.1.1", "2.2.2.2"]),
            connector=connector)
        return out, dest

    def test_fetch_ok_sni_and_host_header(self):
        seen = {}

        def connector(ip, host, timeout):
            seen["ip"] = ip
            seen["sni"] = host
            return FakeSock(self.ok200())

        with tempfile.TemporaryDirectory() as td:
            out, dest = self.fetch(td, connector)
            self.assertEqual(out, dest)
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), b"hello")
        self.assertEqual(seen["sni"], "multimedia.nt.qq.com.cn")

    def test_falls_to_second_ip(self):
        def connector(ip, host, timeout):
            if ip == "1.1.1.1":
                raise TimeoutError("connect stalled")
            return FakeSock(self.ok200(b"second"))

        with tempfile.TemporaryDirectory() as td:
            _, dest = self.fetch(td, connector)
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), b"second")

    def test_all_ips_fail_raises_timeout(self):
        def connector(ip, host, timeout):
            raise TimeoutError("connect stalled")

        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(TimeoutError):
                self.fetch(td, connector)

    def test_redirect_same_host_followed(self):
        def responder(req):
            if b"/download?x=1" in req:
                return (b"HTTP/1.1 302 Found\r\n"
                        b"Location: /dl2\r\nContent-Length: 0\r\n\r\n")
            return self.ok200(b"landed")(req)

        def connector(ip, host, timeout):
            return FakeSock(responder)

        with tempfile.TemporaryDirectory() as td:
            _, dest = self.fetch(td, connector)
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), b"landed")

    def test_redirect_to_disallowed_host_rejected(self):
        def responder(req):
            return (b"HTTP/1.1 302 Found\r\n"
                    b"Location: https://evil.example.com/x\r\n"
                    b"Content-Length: 0\r\n\r\n")

        def connector(ip, host, timeout):
            return FakeSock(responder)

        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(RuntimeError):
                self.fetch(td, connector)

    def test_size_cap_declared_and_streamed(self):
        def connector(ip, host, timeout):
            return FakeSock(self.ok200(b"x" * 100))

        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(RuntimeError):
                self.fetch(td, connector, cap=10)

        def chunked(req):
            return (b"HTTP/1.1 200 OK\r\n"
                    b"Transfer-Encoding: chunked\r\n\r\n"
                    b"64\r\n" + b"x" * 100 + b"\r\n0\r\n\r\n")

        def connector2(ip, host, timeout):
            return FakeSock(chunked)

        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(RuntimeError):
                self.fetch(td, connector2, cap=10)

    def test_http_error_status_raises(self):
        def connector(ip, host, timeout):
            return FakeSock(lambda req: (
                b"HTTP/1.1 403 Forbidden\r\n"
                b"Content-Length: 0\r\n\r\n"))

        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ConnectionError):
                self.fetch(td, connector)

    def test_doh_resolve_parses_and_filters_fake_ips(self):
        import io as _io
        payload = json.dumps({"Answer": [
            {"type": 1, "data": "198.18.15.120"},
            {"type": 1, "data": "43.163.179.27"},
            {"type": 5, "data": "alias.example."},
            {"type": 1, "data": "36.155.186.210"},
        ]}).encode()

        class FakeResp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return payload

        with unittest.mock.patch.object(
                qf.urllib.request, "urlopen",
                lambda req, timeout=None: FakeResp()):
            ips = qf._doh_resolve("multimedia.nt.qq.com.cn")
        self.assertEqual(ips, ["43.163.179.27", "36.155.186.210"])

    def test_second_wave_ip_wins(self):
        ips = [f"10.0.0.{i}" for i in range(1, 7)]

        def connector(ip, host, timeout):
            if ip != "10.0.0.6":
                raise TimeoutError("edge stalled")
            return FakeSock(self.ok200(b"wave2"))

        with tempfile.TemporaryDirectory() as td:
            _, dest = self.fetch(td, connector,
                                 resolver=lambda h: ips)
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), b"wave2")

    def test_wave_timeout_capped_and_next_wave_runs(self):
        seen_timeouts = []

        def connector(ip, host, timeout):
            seen_timeouts.append(timeout)
            if ip != "10.0.0.6":
                raise TimeoutError("edge stalled")
            return FakeSock(self.ok200(b"wave2"))

        ips = [f"10.0.0.{i}" for i in range(1, 7)]
        with tempfile.TemporaryDirectory() as td:
            _, dest = self.fetch(td, connector,
                                 resolver=lambda h: ips)
            with open(dest, "rb") as f:
                self.assertEqual(f.read(), b"wave2")
        # Every per-IP socket timeout respects the wave cap, and
        # the second wave still ran after the first stalled out.
        self.assertTrue(seen_timeouts)
        self.assertTrue(all(t <= qf._IP_WAVE_CAP
                            for t in seen_timeouts))
        self.assertGreater(len(seen_timeouts), qf._IP_RACE_MAX)

    def test_ip_failure_logs_per_ip_detail(self):
        def connector(ip, host, timeout):
            raise TimeoutError("edge stalled")

        logs = []
        orig_log = qf.log
        qf.log = logs.append
        try:
            with tempfile.TemporaryDirectory() as td:
                with self.assertRaises(TimeoutError):
                    self.fetch(td, connector)
        finally:
            qf.log = orig_log
        joined = "\n".join(logs)
        self.assertIn("media ip direct failed", joined)
        self.assertIn("1.1.1.1:TimeoutError", joined)
