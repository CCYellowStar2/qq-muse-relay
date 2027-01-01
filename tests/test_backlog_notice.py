import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tools"))
from front import qq_front as qf  # noqa: E402
import qq_latency_report as lr  # noqa: E402


class BacklogNoticeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = self.tmp.name
        self.queue = os.path.join(d, "inbox")
        self.outbox = os.path.join(d, "outbox")
        self.state = os.path.join(d, "state.json")
        self.timing = os.path.join(d, "timing.log")
        os.makedirs(self.queue)
        os.makedirs(self.outbox)

    def tearDown(self):
        self.tmp.cleanup()

    def add_burst(self, name="qq-a.json", age=600, now=10000.0):
        p = os.path.join(self.queue, name)
        with open(p, "w") as f:
            json.dump({"enqueued_at": "1970-01-01T00:00:00+00:00"}, f)
        os.utime(p, (now - age, now - age))
        # enqueued_at epoch 0 would dominate; rewrite without it
        with open(p, "w") as f:
            json.dump({}, f)
        os.utime(p, (now - age, now - age))
        return p

    def check(self, now=10000.0, **kw):
        return qf.backlog_notice_check(
            now=now, queue_dirs=[self.queue], state_path=self.state,
            timing_log=self.timing, owner="OWNER1",
            outbox_dir=self.outbox, **kw)

    def outbox_files(self):
        return [n for n in os.listdir(self.outbox) if n.endswith(".json")]

    def test_notifies_once_per_episode_owner_only(self):
        self.add_burst()
        self.assertEqual(self.check(), "notified")
        self.assertIsNone(self.check(now=10100.0))
        files = self.outbox_files()
        self.assertEqual(len(files), 1)
        reply = json.load(open(os.path.join(self.outbox, files[0])))
        self.assertTrue(reply["active"])
        self.assertEqual(reply["reply"]["target"], "user")
        self.assertEqual(reply["reply"]["user_openid"], "OWNER1")
        self.assertIn("积压 1 条", reply["bubbles"][0]["text"])

    def test_young_queue_and_recent_worker_stay_silent(self):
        self.add_burst(age=60)
        self.assertIsNone(self.check())
        self.add_burst("qq-b.json", age=600)
        with open(self.timing, "w") as f:
            f.write("9990.0 gen_start\n")
        self.assertIsNone(self.check())
        self.assertEqual(self.outbox_files(), [])

    def test_reset_after_drain_and_cooldown(self):
        p = self.add_burst()
        self.assertEqual(self.check(), "notified")
        os.remove(p)
        self.assertEqual(self.check(now=10200.0), "reset")
        self.add_burst("qq-c.json", age=600, now=10300.0)
        # cooldown (default 1800s) blocks a fresh episode notice
        self.assertIsNone(self.check(now=10300.0))
        self.assertEqual(self.check(now=12000.0), "notified")
        self.assertEqual(len(self.outbox_files()), 2)

    def test_no_owner_no_notice(self):
        self.add_burst()
        self.assertIsNone(qf.backlog_notice_check(
            now=10000.0, queue_dirs=[self.queue], state_path=self.state,
            timing_log=self.timing, owner="", outbox_dir=self.outbox))


class TimingReportTest(unittest.TestCase):
    def test_cycles_and_hot_chat_median(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "timing.log")
            with open(p, "w") as f:
                f.write("100 wake\n102 gen_start\n110 send_call\n113 sent\n")
                f.write("200 wake\n201 gen_start\n202 ack\n"
                        "300 send_call\n305 sent\n")
            cycles = lr.timing_cycles(p)
            self.assertEqual(len(cycles), 2)
            self.assertEqual(cycles[0]["startup"], 2)
            self.assertEqual(cycles[0]["gen"], 8)
            self.assertEqual(cycles[0]["total"], 13)
            self.assertFalse(cycles[0]["work"])
            self.assertTrue(cycles[1]["work"])
            summary = "\n".join(lr.timing_summary(p, 20))
            self.assertIn("hot-chat total: n=1 median=13.0s", summary)


if __name__ == "__main__":
    unittest.main()
