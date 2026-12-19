"""2026-12-09 fixes: persistent msg_seq, per-scene windows + reply budget,
media/markdown/long-text sending, inbound download hardening + voice
transcript, process liveness. Offline only."""
import base64
import json
import os
import socket
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import relay_common as rc  # noqa: E402
from front import qq_front as qf  # noqa: E402
from muse_client import send_reply  # noqa: E402
from muse_client.relay import media_remote_name  # noqa: E402
from tests.test_muse_client import make_remote  # noqa: E402

PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 32
WEBP = b"RIFF\x00\x00\x00\x00WEBPVP8 " + b"\x00" * 16

C2C = {"target": "user", "user_openid": "U1", "msg_id": "cmsg1",
       "api_path": "/v2/users/U1/messages"}
GROUP = {"target": "group", "group_openid": "G1", "msg_id": "gmsg1",
         "api_path": "/v2/groups/G1/messages"}


class RecHttp:
    """Records posts; `fail` maps a predicate(url, body) -> exception."""

    def __init__(self, fail=None):
        self.posts = []
        self.fail = fail or []

    def post_json(self, url, body, token=None):
        self.posts.append((url, body))
        if url == qf.TOKEN_URL:
            return {"access_token": "tok", "expires_in": 7200}
        for pred, exc in list(self.fail):
            if pred(url, body):
                self.fail.remove((pred, exc))
                raise exc
        if url.endswith("/files"):
            return {"file_uuid": "u", "file_info": "FINFO", "ttl": 3600}
        return {"id": "m"}

    def sends(self):
        return [(u, b) for u, b in self.posts if u != qf.TOKEN_URL]


def make_sender(http, now=1000.0, ledger=None, **kw):
    clock = lambda: now  # noqa: E731
    tm = qf.TokenManager(http, "a", "s", clock=clock)
    return qf.QQSender(http, tm, clock=clock,
                       ledger=ledger or qf.SeqLedger(clock=clock),
                       log=lambda *a: None, **kw)


def reply(rb, bubbles, enq=None):
    r = {"version": 1, "channel": "qq", "idempotency_key": rb["msg_id"],
         "reply": rb, "bubbles": bubbles}
    if enq is not None:
        r["in_reply_to_enqueued_ts"] = enq
    return r


class SeqLedgerTests(unittest.TestCase):
    def test_seq_survives_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "state", "seq.json")
            l1 = qf.SeqLedger(path, clock=lambda: 100.0)
            self.assertEqual([l1.reserve("m"), l1.reserve("m")], [1, 2])
            l2 = qf.SeqLedger(path, clock=lambda: 101.0)  # "restart"
            self.assertEqual(l2.reserve("m"), 3)
            self.assertEqual(l2.used("m"), 3)
            self.assertEqual(l2.reserve("other"), 1)

    def test_old_entries_pruned(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "seq.json")
            now = [0.0]
            led = qf.SeqLedger(path, clock=lambda: now[0], keep_secs=100)
            led.reserve("old")
            now[0] = 500.0
            led.reserve("new")
            self.assertNotIn("old", rc.load_json(path)["msgs"])

    def test_corrupt_ledger_starts_empty(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "seq.json")
            with open(path, "w") as f:
                f.write("{not json")
            self.assertEqual(qf.SeqLedger(path).reserve("m"), 1)

    def test_sender_uses_persistent_seq_and_failed_send_consumes_it(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "seq.json")
            http = RecHttp(fail=[(lambda u, b: u.endswith("/messages"),
                                  qf.HttpError("HTTP 500", status=500))])
            s = make_sender(http, ledger=qf.SeqLedger(path))
            with self.assertRaises(qf.HttpError):
                s.send_reply(reply(C2C, [{"type": "text", "text": "a"}]))
            s2 = make_sender(http, ledger=qf.SeqLedger(path))  # restart
            s2.send_reply(reply(C2C, [{"type": "text", "text": "b"}]))
            seqs = [b["msg_seq"] for _u, b in http.sends()]
            self.assertEqual(seqs, [1, 2])  # never 1 twice


class WindowAndBudgetTests(unittest.TestCase):
    def test_c2c_window_is_60_minutes(self):
        http = RecHttp()
        s = make_sender(http, now=10000.0)
        s.send_reply(reply(C2C, [{"type": "text", "text": "ok"}],
                           enq=10000.0 - 1800))
        late = s.send_reply(reply(C2C, [{"type": "text", "text": "late"}],
                                  enq=10000.0 - 3595))
        self.assertTrue(late["active"])  # expired -> proactive fallback

    def test_group_window_is_60_minutes(self):
        # Official docs (verified 2026-12-16): group passive window
        # is 60 min, same as C2C (older docs said 5 min).
        s = make_sender(RecHttp(), now=10000.0)
        s.send_reply(reply(GROUP, [{"type": "text", "text": "ok"}],
                           enq=10000.0 - 1800))
        late = s.send_reply(reply(GROUP, [{"type": "text", "text": "x"}],
                                  enq=10000.0 - 3595))
        self.assertTrue(late["active"])

    def test_explicit_window_overrides_both(self):
        s = make_sender(RecHttp(), now=10000.0, reply_window_secs=100)
        late = s.send_reply(reply(C2C, [{"type": "text", "text": "x"}],
                                  enq=10000.0 - 200))
        self.assertTrue(late["active"])

    def test_budget_checked_before_anything_is_sent(self):
        http = RecHttp()
        s = make_sender(http, max_replies=4, chunk_chars=10)
        long = "\n\n".join(["abcdefghi"] * 5)  # 5 chunks, cannot merge
        with self.assertRaises(RuntimeError) as cm:
            s.send_reply(reply(C2C, [{"type": "text", "text": long}]))
        self.assertIn("nothing sent", str(cm.exception))
        self.assertEqual(http.sends(), [])

    def test_short_bubbles_merged_to_fit_budget(self):
        http = RecHttp()
        s = make_sender(http, max_replies=2)
        s.send_reply(reply(C2C, [{"type": "text", "text": t}
                                 for t in ("a", "b", "c")]))
        sends = http.sends()
        self.assertEqual(len(sends), 1)
        self.assertEqual(sends[0][1]["content"], "a\n\nb\n\nc")

    def test_budget_counts_earlier_replies(self):
        http = RecHttp()
        s = make_sender(http, max_replies=2)
        s.send_reply(reply(C2C, [{"type": "text", "text": "1"}]))
        s.send_reply(reply(C2C, [{"type": "text", "text": "2"}]))
        with self.assertRaises(RuntimeError):
            s.send_reply(reply(C2C, [{"type": "text", "text": "3"}]))
        self.assertEqual(len(http.sends()), 2)


class SplitTextTests(unittest.TestCase):
    def test_prefers_paragraph_boundaries(self):
        text = "a" * 60 + "\n\n" + "b" * 60
        self.assertEqual(qf.split_text(text, 100), ["a" * 60, "b" * 60])

    def test_hard_cut_when_no_boundary(self):
        parts = qf.split_text("x" * 250, 100)
        self.assertEqual([len(p) for p in parts], [100, 100, 50])

    def test_sentence_boundary(self):
        text = "一二三四五六七八九十。" * 3
        parts = qf.split_text(text, 15)
        self.assertTrue(all(p.endswith("。") for p in parts))
        self.assertEqual("".join(parts), text)


class MediaSendTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = os.path.join(self.tmp.name, "outbox-media")
        os.makedirs(self.root)

    def tearDown(self):
        self.tmp.cleanup()

    def put(self, name, data):
        p = os.path.join(self.root, name)
        with open(p, "wb") as f:
            f.write(data)
        return p

    def test_image_uploaded_then_sent_as_msg_type_7(self):
        http = RecHttp()
        s = make_sender(http, upload_roots=(self.root,))
        img = self.put("a.png", PNG)
        out = s.send_reply(reply(C2C, [{"type": "text", "text": "看图"},
                                       {"type": "image", "path": img}]))
        self.assertEqual(out, {"messages_sent": 2, "uploads": 1})
        urls = [u for u, _b in http.sends()]
        self.assertTrue(urls[0].endswith("/v2/users/U1/files"))  # upload 1st
        up = http.sends()[0][1]
        self.assertEqual(up["file_type"], 1)
        self.assertFalse(up["srv_send_msg"])
        self.assertEqual(base64.b64decode(up["file_data"]), PNG)
        media = http.sends()[2][1]
        self.assertEqual(media["msg_type"], 7)
        self.assertEqual(media["media"], {"file_info": "FINFO"})
        self.assertEqual(media["content"], " ")
        self.assertEqual([b["msg_seq"] for u, b in http.sends()
                          if u.endswith("/messages")], [1, 2])

    def test_group_upload_uses_group_files_endpoint(self):
        http = RecHttp()
        s = make_sender(http, upload_roots=(self.root,))
        s.send_reply(reply(GROUP, [{"type": "video",
                                    "path": self.put("v.mp4", b"mp4data")}]))
        up_url, up = http.sends()[0]
        self.assertTrue(up_url.endswith("/v2/groups/G1/files"))
        self.assertEqual(up["file_type"], 2)

    def test_path_outside_upload_roots_refused_nothing_sent(self):
        http = RecHttp()
        s = make_sender(http, upload_roots=(self.root,))
        outside = os.path.join(self.tmp.name, "secret.png")
        with open(outside, "wb") as f:
            f.write(PNG)
        link = os.path.join(self.root, "link.png")
        os.symlink(outside, link)  # symlink escape is resolved first
        for p in (outside, link, "/etc/passwd"):
            with self.assertRaises(ValueError):
                s.send_reply(reply(C2C, [{"type": "text", "text": "t"},
                                         {"type": "image", "path": p}]))
        self.assertEqual(http.sends(), [])

    def test_non_image_refused_and_bad_webp_refused(self):
        s = make_sender(RecHttp(), upload_roots=(self.root,))
        for name, data in (("w.png", WEBP), ("t.png", b"plain text")):
            with self.assertRaises(ValueError):
                s.send_reply(reply(C2C, [{"type": "image",
                                          "path": self.put(name, data)}]))

    def test_real_webp_transcoded_to_png_and_sent(self):
        import io as _io
        from PIL import Image
        buf = _io.BytesIO()
        Image.new("RGB", (8, 8), (10, 20, 30)).save(buf, format="WEBP")
        http = RecHttp()
        s = make_sender(http, upload_roots=(self.root,))
        s.send_reply(reply(C2C, [{"type": "image",
                                  "path": self.put("w.webp",
                                                   buf.getvalue())}]))
        uploads = [b for u, b in http.sends() if u.endswith("/files")]
        self.assertEqual(len(uploads), 1)
        import base64 as _b64
        sent = _b64.b64decode(uploads[0]["file_data"])
        self.assertEqual(sent[:8], b"\x89PNG\r\n\x1a\n")

    def test_upload_failure_sends_no_message(self):
        http = RecHttp(fail=[(lambda u, b: u.endswith("/files"),
                              qf.HttpError("HTTP 400", status=400))])
        s = make_sender(http, upload_roots=(self.root,))
        with self.assertRaises(qf.HttpError):
            s.send_reply(reply(C2C, [{"type": "text", "text": "t"},
                                     {"type": "image",
                                      "path": self.put("a.png", PNG)}]))
        self.assertFalse([u for u, _b in http.sends()
                          if u.endswith("/messages")])

    def test_partial_failure_reports_sent_count(self):
        calls = {"n": 0}

        def second_message(url, body):
            if url.endswith("/messages"):
                calls["n"] += 1
                return calls["n"] == 2
            return False
        http = RecHttp(fail=[(second_message,
                              qf.HttpError("HTTP 500", status=500))])
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            r = reply(C2C, [{"type": "text", "text": "one"},
                            {"type": "text", "text": "two"}])
            with open(os.path.join(outbox, "qq-r.json"), "w") as f:
                json.dump(r, f)
            s = make_sender(http, max_replies=4, chunk_chars=3)
            out = qf.process_outbox_once(outbox, s, log=lambda *a: None)
            self.assertEqual(out, [("qq-r.json", False)])
            res = rc.load_json(os.path.join(outbox, "failed",
                                            "qq-r.json.result.json"))
            self.assertEqual(res["messages_sent_before_failure"], 1)
            self.assertEqual(res["messages_total"], 2)


class MarkdownTests(unittest.TestCase):
    def test_markdown_off_sends_plain_text(self):
        http = RecHttp()
        make_sender(http, markdown=False).send_reply(
            reply(C2C, [{"type": "markdown", "text": "**hi**"}]))
        self.assertEqual(http.sends()[0][1]["msg_type"], 0)

    def test_markdown_on(self):
        http = RecHttp()
        make_sender(http, markdown=True).send_reply(
            reply(C2C, [{"type": "markdown", "text": "**hi**"}]))
        body = http.sends()[0][1]
        self.assertEqual(body["msg_type"], 2)
        self.assertEqual(body["markdown"], {"content": "**hi**"})

    def test_markdown_rejected_falls_back_to_text_with_new_seq(self):
        http = RecHttp(fail=[(lambda u, b: b.get("msg_type") == 2,
                              qf.HttpError("HTTP 403", status=403))])
        make_sender(http, markdown=True).send_reply(
            reply(C2C, [{"type": "markdown", "text": "**hi**"}]))
        bodies = [b for _u, b in http.sends()]
        self.assertEqual([b["msg_type"] for b in bodies], [2, 0])
        self.assertEqual([b["msg_seq"] for b in bodies], [1, 2])

    def test_markdown_5xx_not_resent(self):
        http = RecHttp(fail=[(lambda u, b: b.get("msg_type") == 2,
                              qf.HttpError("HTTP 502", status=502))])
        with self.assertRaises(qf.HttpError):
            make_sender(http, markdown=True).send_reply(
                reply(C2C, [{"type": "markdown", "text": "x"}]))
        self.assertEqual(len(http.sends()), 1)

    def test_outbox_accepts_markdown_bubble(self):
        rc.validate_outbox(reply(C2C, [{"type": "markdown", "text": "x"}]))
        with self.assertRaises(ValueError):
            rc.validate_outbox(reply(C2C, [{"type": "markdown",
                                            "text": " "}]))


class DownloadHardeningTests(unittest.TestCase):
    def test_url_allowlist(self):
        ok = ["https://multimedia.nt.qq.com.cn/download?x=1",
              "https://gchat.qpic.cn/a/b", "https://x.qq.com:443/p"]
        bad = ["https://evil.example/a", "http://multimedia.nt.qq.com.cn/a",
               "https://qq.com.evil.example/a",
               "https://multimedia.nt.qq.com.cn@127.0.0.1/a",
               "https://multimedia.nt.qq.com.cn:8080/a",
               "https://127.0.0.1/a", "file:///etc/passwd", "", "https://"]
        for u in ok:
            self.assertTrue(qf.media_url_allowed(u), u)
        for u in bad:
            self.assertFalse(qf.media_url_allowed(u), u)

    def test_scheme_normalized_to_https(self):
        self.assertEqual(qf._attachment_url("gchat.qpic.cn/x"),
                         "https://gchat.qpic.cn/x")
        self.assertEqual(qf._attachment_url("http://gchat.qpic.cn/x"),
                         "https://gchat.qpic.cn/x")

    def test_disallowed_host_never_fetched(self):
        class Boom:
            def open(self, *a, **k):
                raise AssertionError("network must not be touched")
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(ValueError):
                qf.download_attachment("https://169.254.169.254/latest",
                                       os.path.join(d, "x"), opener=Boom())

    def test_redirect_to_disallowed_host_rejected(self):
        h = qf._CheckedRedirect(qf.MEDIA_HOSTS)
        with self.assertRaises(ValueError):
            h.redirect_request(None, None, 302, "Found", {},
                               "https://10.0.0.1/internal")

    def test_declared_size_over_limit_rejected(self):
        class Resp:
            headers = {"Content-Length": "999999"}

            def read(self, n):
                raise AssertionError("must not read the body")

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        class Opener:
            def open(self, req, timeout=None):
                return Resp()
        with tempfile.TemporaryDirectory() as d:
            dest = os.path.join(d, "x.jpg")
            with self.assertRaises(RuntimeError):
                qf.download_attachment("https://gchat.qpic.cn/x", dest,
                                       max_bytes=10, opener=Opener())
            self.assertEqual(os.listdir(d), [])

    def test_voice_transcript_and_wav_preferred(self):
        d = {"id": "v1", "author": {"user_openid": "U1"}, "content": "",
             "attachments": [{"content_type": "voice",
                              "url": "https://gchat.qpic.cn/v.silk",
                              "voice_wav_url": "https://gchat.qpic.cn/v.wav",
                              "asr_refer_text": "明天几点开会"}]}
        fetched = []
        with tempfile.TemporaryDirectory() as tmp:
            def fetch(url, dest):
                fetched.append((url, dest))
                return dest
            burst = qf.parse_message_event("C2C_MESSAGE_CREATE", d,
                                           fetch_media=fetch, media_dir=tmp)
        self.assertEqual(burst["texts"], ["[语音转写] 明天几点开会"])
        self.assertEqual(fetched[0][0], "https://gchat.qpic.cn/v.wav")
        self.assertTrue(fetched[0][1].endswith(".wav"))
        self.assertEqual(burst["media"][0]["kind"], "voice")


class LivenessTests(unittest.TestCase):
    def test_health_problems(self):
        alive = threading.Thread(target=lambda: time.sleep(0.5))
        alive.start()
        dead = threading.Thread(target=lambda: None)
        dead.start()
        dead.join()
        limits = {"gateway": 100, "outbox": 100}
        self.assertEqual(qf.health_problems(
            {"gateway": alive}, {"gateway": 5, "outbox": 5}, limits), [])
        probs = qf.health_problems({"gateway": alive, "outbox": dead},
                                   {"gateway": 500, "outbox": 5}, limits)
        self.assertEqual(len(probs), 2)
        self.assertTrue(any("outbox thread died" in p for p in probs))
        self.assertTrue(any("gateway stalled" in p for p in probs))
        self.assertTrue(qf.health_problems({}, {}, {"outbox": 1}))
        alive.join()

    def test_sd_notify(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "notify")
            srv = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            srv.bind(path)
            try:
                self.assertTrue(qf.sd_notify("WATCHDOG=1",
                                             env={"NOTIFY_SOCKET": path}))
                self.assertEqual(srv.recv(100), b"WATCHDOG=1")
            finally:
                srv.close()
        self.assertFalse(qf.sd_notify("WATCHDOG=1", env={}))

    def test_workers_report_progress(self):
        live = qf.Liveness()
        with tempfile.TemporaryDirectory() as d:
            stop = threading.Event()
            stop.set()
            qf.outbox_watcher(d, make_sender(RecHttp()), stop, liveness=live)
        self.assertIn("outbox", live.ages())
        from tests.test_qq_front import make_core
        core, _h, _e = make_core(frames=[{"op": 10, "d": {
            "heartbeat_interval": 41250}}])
        core.liveness = live
        core.run(max_sessions=1)
        self.assertIn("gateway", live.ages())

    def test_prune_old_files(self):
        with tempfile.TemporaryDirectory() as d:
            old = os.path.join(d, "old")
            new = os.path.join(d, "new")
            for p in (old, new):
                open(p, "w").close()
            os.utime(old, (time.time() - 1000,) * 2)
            self.assertEqual(qf.prune_old_files(d, 500), 1)
            self.assertEqual(os.listdir(d), ["new"])


class TimingTests(unittest.TestCase):
    def test_result_sidecar_has_timing(self):
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            r = reply(C2C, [{"type": "text", "text": "x"}], enq=990.0)
            r["created_at"] = rc.now_iso(995.0)
            with open(os.path.join(outbox, "qq-t.json"), "w") as f:
                json.dump(r, f)
            s = make_sender(RecHttp(), now=1000.0)
            qf.process_outbox_once(outbox, s, clock=lambda: 1000.0,
                                   log=lambda *a: None)
            res = rc.load_json(os.path.join(outbox, "sent",
                                            "qq-t.json.result.json"))
            t = res["timing"]
            self.assertEqual(t["enqueue_to_sent_s"], 10.0)
            self.assertEqual(t["enqueue_to_reply_created_s"], 5.0)
            self.assertEqual(res["messages_sent"], 1)


class ClaudeSideMediaTests(unittest.TestCase):
    def test_media_remote_name_is_safe_and_deterministic(self):
        n1 = media_remote_name("/tmp/我的 图;rm -rf.png", b"abc")
        self.assertRegex(n1, r"^[0-9a-f]{16}-[A-Za-z0-9._-]+$")
        self.assertEqual(n1, media_remote_name("/x/我的 图;rm -rf.png", b"abc"))
        self.assertNotEqual(n1, media_remote_name("/x/a.png", b"abd"))
        self.assertTrue(media_remote_name("/x/....", b"z").endswith("-media"))

    def test_build_bubbles_pushes_media_to_front(self):
        with tempfile.TemporaryDirectory() as d:
            remote = make_remote(d)
            local = os.path.join(d, "pic.png")
            with open(local, "wb") as f:
                f.write(PNG)
            bubbles = send_reply.build_bubbles(remote, "看这张",
                                               images=[local])
            self.assertEqual(bubbles[0], {"type": "text", "text": "看这张"})
            path = bubbles[1]["path"]
            self.assertTrue(path.startswith(
                "/home/qqfront/messaging-front/outbox-media/"))
            with open(os.path.join(d, path.lstrip("/")), "rb") as f:
                self.assertEqual(f.read(), PNG)

    def test_markdown_flag(self):
        b = send_reply.build_bubbles(None, "**x**", markdown=True)
        self.assertEqual(b, [{"type": "markdown", "text": "**x**"}])

    def test_mention_prefix(self):
        b = send_reply.build_bubbles(
            None, "看这里", ats=["A1B2C3D4E5F6A1B2C3D4E5F6A1B2C3D4"])
        # Mentions only render inside markdown messages on QQ, so a
        # mention forces the markdown bubble type.
        self.assertEqual(
            b, [{"type": "markdown",
                 "text": '<qqbot-at-user id="A1B2C3D4E5F6A1B2C3D4E5F6A1B2C3D4" /> 看这里'}])
        # Invalid ids are dropped, never interpolated raw.
        self.assertEqual(send_reply.mention_prefix(["a b", "<x>", ""]), "")
        self.assertEqual(send_reply.mention_prefix([]), "")


if __name__ == "__main__":
    unittest.main()
