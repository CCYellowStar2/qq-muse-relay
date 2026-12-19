import json
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import relay_common as rc


def sample_burst(key="m1"):
    return rc.make_burst(
        channel="wechat", idempotency_key=key,
        sender={"id": "u1"},
        reply={"to": "u1", "context_token": "ctx"},
        messages=[{"message_id": key, "kind": "text", "text": "hi"}])


class EnqueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.inbox = os.path.join(self.tmp.name, "inbox")

    def tearDown(self):
        self.tmp.cleanup()

    def test_enqueue_creates_parseable_file(self):
        path, created = rc.enqueue_burst(self.inbox, sample_burst())
        self.assertTrue(created)
        data = rc.load_json(path)
        self.assertEqual(data["channel"], "wechat")
        self.assertEqual(data["texts"], ["hi"])
        self.assertIn("enqueued_at", data)

    def test_enqueue_is_idempotent_on_key(self):
        p1, c1 = rc.enqueue_burst(self.inbox, sample_burst())
        p2, c2 = rc.enqueue_burst(self.inbox, sample_burst())
        self.assertEqual(p1, p2)
        self.assertTrue(c1)
        self.assertFalse(c2)
        self.assertEqual(len(rc.scan_json_dir(self.inbox)), 1)

    def test_different_keys_different_files(self):
        rc.enqueue_burst(self.inbox, sample_burst("a"))
        rc.enqueue_burst(self.inbox, sample_burst("b"))
        self.assertEqual(len(rc.scan_json_dir(self.inbox)), 2)

    def test_media_entries_collected(self):
        b = rc.make_burst(
            channel="qq", idempotency_key="q1", sender={"id": "x"},
            reply={"target": "user"},
            messages=[{"message_id": "q1", "kind": "image",
                       "media_path": "/tmp/a.png", "file_name": "a.png"}])
        self.assertEqual(b["media"][0]["path"], "/tmp/a.png")
        self.assertEqual(b["texts"], [])

    def test_validate_burst_rejects_bad_channel(self):
        b = sample_burst()
        b["channel"] = "sms"
        with self.assertRaises(ValueError):
            rc.validate_burst(b)

    def test_validate_burst_rejects_missing_field(self):
        b = sample_burst()
        del b["reply"]
        with self.assertRaises(ValueError):
            rc.validate_burst(b)


class OutboxValidationTests(unittest.TestCase):
    def good(self):
        return {"version": 1, "channel": "wechat", "idempotency_key": "k",
                "reply": {"to": "u", "context_token": "c"},
                "bubbles": [{"type": "text", "text": "hello"}]}

    def test_good_reply_passes(self):
        rc.validate_outbox(self.good())

    def test_empty_text_bubble_rejected(self):
        r = self.good()
        r["bubbles"] = [{"type": "text", "text": "  "}]
        with self.assertRaises(ValueError):
            rc.validate_outbox(r)

    def test_media_bubble_needs_path(self):
        r = self.good()
        r["bubbles"] = [{"type": "image"}]
        with self.assertRaises(ValueError):
            rc.validate_outbox(r)

    def test_no_bubbles_rejected(self):
        r = self.good()
        r["bubbles"] = []
        with self.assertRaises(ValueError):
            rc.validate_outbox(r)


class ClaimTests(unittest.TestCase):
    def test_claim_and_finish(self):
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            p = os.path.join(outbox, "r.json")
            with open(p, "w") as f:
                json.dump({"x": 1}, f)
            claimed = rc.claim_file(p)
            self.assertIsNotNone(claimed)
            self.assertFalse(os.path.exists(p))
            # Second claim of the same name finds nothing.
            self.assertIsNone(rc.claim_file(p))
            dest = rc.finish_claim(claimed, os.path.join(outbox, "sent"),
                                   {"ok": True})
            self.assertTrue(os.path.exists(dest))
            self.assertTrue(os.path.exists(dest + ".result.json"))

    def test_sanitize_key(self):
        self.assertEqual(rc.sanitize_key("a/b c:d"), "a_b_c_d")
        self.assertEqual(rc.sanitize_key(""), "nokey")

    def test_recover_stranded_sending_only_settles_old_claims(self):
        with tempfile.TemporaryDirectory() as d:
            outbox = os.path.join(d, "outbox")
            os.makedirs(outbox)
            now = time.time()
            old = os.path.join(outbox, "old.json.sending")
            young = os.path.join(outbox, "young.json.sending")
            for path, age in ((old, 301), (young, 10)):
                with open(path, "w") as f:
                    json.dump({"x": 1}, f)
                os.utime(path, (now - age, now - age))
            recovered = rc.recover_stranded_sending(
                outbox, max_age_secs=300, now=now)
            self.assertEqual(len(recovered), 1)
            self.assertEqual(os.path.basename(recovered[0]), "old.json")
            self.assertFalse(os.path.exists(old))
            self.assertTrue(os.path.exists(young))
            result = rc.load_json(recovered[0] + ".result.json")
            self.assertFalse(result["ok"])
            self.assertEqual(
                result["error"],
                "stranded claim recovered at watcher start")


if __name__ == "__main__":
    unittest.main()


class MediaStatusTests(unittest.TestCase):
    def burst(self, entry):
        return rc.make_burst(
            channel="qq", idempotency_key="ms1",
            sender={"id": "U1", "scope": "group"},
            reply={"target": "group", "group_openid": "G1",
                   "msg_id": "ms1",
                   "api_path": "/v2/groups/G1/messages"},
            messages=[entry])

    def test_pending_status_preserved(self):
        b = self.burst({"message_id": "ms1", "kind": "image",
                        "media_path": "/m/x.jpg",
                        "media_status": "pending",
                        "media_url": "https://multimedia.nt.qq.com.cn/d"})
        self.assertEqual(b["media"][0]["status"], "pending")

    def test_ready_and_error_defaults(self):
        b = self.burst({"message_id": "ms1", "kind": "image",
                        "media_path": "/m/x.jpg"})
        self.assertEqual(b["media"][0]["status"], "ready")
        b = self.burst({"message_id": "ms1", "kind": "image",
                        "media_error": "download failed: x",
                        "media_url": "https://multimedia.nt.qq.com.cn/d"})
        self.assertEqual(b["media"][0]["status"], "error")
