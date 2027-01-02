"""Offline tests for the muse_side templates (no Muse runtime, no ssh)."""
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stdout

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import relay_common as rc  # noqa: E402


def load(name):
    path = os.path.join(ROOT, "muse_side", name)
    spec = importlib.util.spec_from_file_location(
        name.replace("-", "_").replace(".py", ""), path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


summary = load("qq-relay-burst-summary.py")
media_wait = load("qq-relay-media-wait.py")
frames_mod = load("qq-relay-frames.py")
send = load("qq-relay-send.py")


def write_burst(d, key, sender="U1", texts=("hi",)):
    burst = rc.make_burst(
        channel="qq", idempotency_key=key, sender={"id": sender,
                                                   "scope": "user"},
        reply={"target": "user", "user_openid": sender, "msg_id": key,
               "api_path": f"/v2/users/{sender}/messages"},
        messages=[{"message_id": key, "kind": "text", "text": t}
                  for t in texts])
    path = os.path.join(d, rc.burst_filename("qq", key))
    rc.atomic_write_json(path, burst)
    return path


class SummaryTests(unittest.TestCase):
    def test_payload_carries_texts_sender_and_path(self):
        with tempfile.TemporaryDirectory() as d:
            p = write_burst(d, "m1", texts=("你好", "在吗"))
            out = io.StringIO()
            with redirect_stdout(out):
                summary.main(["--pending", "1", p])
            doc = json.loads(out.getvalue())
            b = doc["bursts"][0]
            self.assertEqual(b["texts"], ["你好", "在吗"])
            self.assertEqual(b["sender_id"], "U1")
            self.assertEqual(b["path"], os.path.abspath(p))
            self.assertFalse(b["texts_truncated"])
            self.assertNotIn("image_test_pending", doc)

    def test_payload_carries_sender_name_and_mentions(self):
        with tempfile.TemporaryDirectory() as d:
            burst = rc.make_burst(
                channel="qq", idempotency_key="n1",
                sender={"id": "M1", "scope": "group",
                        "username": "小明", "member_nickname": "明哥",
                        "display_name": "明哥"},
                reply={"target": "group", "group_openid": "G1",
                       "msg_id": "n1",
                       "api_path": "/v2/groups/G1/messages"},
                messages=[{"message_id": "n1", "kind": "text",
                           "text": "hi"}])
            burst["mentions"] = [{"id": "M2", "display_name": "红姐"}]
            p = os.path.join(d, rc.burst_filename("qq", "n1"))
            rc.atomic_write_json(p, burst)
            b = summary.summarize(p)
            self.assertEqual(b["sender_name"], "明哥")
            self.assertEqual(b["sender_username"], "小明")
            self.assertEqual(b["mentions"][0]["display_name"], "红姐")

    def test_truncation_and_bad_file(self):
        texts, cut = summary.truncate_texts(["a" * 1500, "b" * 1500], 2000)
        self.assertTrue(cut)
        self.assertEqual(sum(len(t) for t in texts), 2000)
        with tempfile.TemporaryDirectory() as d:
            bad = os.path.join(d, "bad.json")
            with open(bad, "w") as f:
                f.write("{")
            out = io.StringIO()
            with redirect_stdout(out):
                summary.main([bad])
            self.assertIn("summary_errors", json.loads(out.getvalue()))


class ConversationLogTests(unittest.TestCase):
    def burst(self, target, openid, texts):
        reply = {"target": target, "msg_id": "m1"}
        reply["group_openid" if target == "group" else "user_openid"] = openid
        return {"reply": reply, "texts": list(texts)}

    def test_user_and_group_scenes_stay_separate(self):
        with tempfile.TemporaryDirectory() as d:
            p1 = send.append_conversation(
                self.burst("user", "U1", ["私聊话题"]), "私聊回复",
                front_home=d)
            p2 = send.append_conversation(
                self.burst("group", "G1", ["群聊话题"]), "群聊回复",
                front_home=d)
            self.assertTrue(p1.endswith("user_U1.md"))
            self.assertTrue(p2.endswith("group_G1.md"))
            with open(p1, encoding="utf-8") as f:
                dm = f.read()
            with open(p2, encoding="utf-8") as f:
                grp = f.read()
            self.assertIn("私聊话题", dm)
            self.assertIn("私聊回复", dm)
            self.assertNotIn("群聊话题", dm)
            self.assertIn("群聊话题", grp)
            self.assertNotIn("私聊话题", grp)

    def test_conversation_log_names_the_sender(self):
        with tempfile.TemporaryDirectory() as d:
            b = self.burst("group", "G1", ["在吗"])
            b["sender"] = {"id": "M1", "display_name": "明哥"}
            p = send.append_conversation(b, "在的", front_home=d)
            with open(p, encoding="utf-8") as f:
                log = f.read()
            self.assertIn("对方(明哥|M1)：在吗", log)

    def test_merged_bursts_and_missing_scene(self):
        with tempfile.TemporaryDirectory() as d:
            p = send.append_conversation(
                self.burst("user", "U1", ["第一条"]), "合并回复",
                extra_bursts=[self.burst("user", "U1", ["第二条"])],
                front_home=d)
            with open(p, encoding="utf-8") as f:
                log = f.read()
            self.assertIn("第一条 / 第二条", log)
            self.assertIsNone(send.append_conversation(
                {"reply": {}, "texts": ["x"]}, "y", front_home=d))


class SendWrapperTests(unittest.TestCase):
    def test_find_newer_same_sender_only(self):
        with tempfile.TemporaryDirectory() as d:
            cur = write_burst(d, "m1", sender="U1")
            write_burst(d, "m2", sender="OTHER")
            self.assertIsNone(send.find_newer("U1", [cur], inbox_dir=d))
            newer = write_burst(d, "m3", sender="U1")
            self.assertEqual(send.find_newer("U1", [cur], inbox_dir=d),
                             newer)

    def test_find_newer_sees_processing_claimed_by_other_wake(self):
        # 2026-12-18: a burst claimed into processing/ by a second
        # wake was invisible to the inbox-only check and vanished
        # unanswered. It must surface as NEWER so it gets merged.
        with tempfile.TemporaryDirectory() as inbox, \
                tempfile.TemporaryDirectory() as proc:
            cur = write_burst(proc, "m1", sender="U1")
            other = write_burst(proc, "m2", sender="U1")
            write_burst(proc, "m3", sender="OTHER")
            self.assertEqual(
                send.find_newer("U1", [cur], inbox_dir=inbox,
                                proc_dir=proc), other)
            self.assertIsNone(
                send.find_newer("U1", [cur, other], inbox_dir=inbox,
                                proc_dir=proc))

    def test_verify_settled_parses_runner_output(self):
        class Runner:
            def __init__(self, out, rc_=0):
                self.out, self.rc, self.cmds = out, rc_, []

            def ssh(self, cmd, timeout=None):
                self.cmds.append(cmd)
                return self.rc, self.out, ""
        r = Runner(b"sent\n")
        self.assertEqual(send.verify_settled("qq-m1-abc.json", 5, runner=r),
                         "sent")
        self.assertIn("/outbox/sent/qq-m1-abc.json", r.cmds[0])
        self.assertEqual(send.verify_settled(
            "qq-m1-abc.json", 5, runner=Runner(b"failed\n")), "failed")
        self.assertEqual(send.verify_settled(
            "qq-m1-abc.json", 5, runner=Runner(b"", 255)), "unverified")
        with self.assertRaises(ValueError):
            send.verify_settled("x'; rm -rf ~; '.json", 5, runner=r)


class ShellTemplateTests(unittest.TestCase):
    def test_shell_syntax(self):
        for name in ("qq-relay-watch.sh", "qq-relay-warm-wait.sh"):
            subprocess.run(["bash", "-n", os.path.join(ROOT, "muse_side",
                                                       name)], check=True)

    def _run_warm_wait(self, burst_age, timing_lines, wait=12):
        import tempfile
        import time as _time
        with tempfile.TemporaryDirectory() as td:
            inbox = os.path.join(td, "inbox")
            proc = os.path.join(td, "processing")
            front = os.path.join(td, "front")
            for d in (inbox, proc, front):
                os.makedirs(d)
            now = _time.time()
            burst = os.path.join(proc, "qq-testburst.json")
            with open(burst, "w", encoding="utf-8") as f:
                json.dump({"idempotency_key": "TESTKEY1",
                           "texts": ["画一个没那么肥的"]}, f)
            os.utime(burst, (now - burst_age, now - burst_age))
            tlog = os.path.join(td, "timing.log")
            with open(tlog, "w", encoding="utf-8") as f:
                for off, kind in timing_lines:
                    f.write(f"{now + off:.3f} {kind}\n")
            env = dict(os.environ, RELAY_INBOX_DIR=inbox,
                       RELAY_PROC_DIR=proc, RELAY_TIMING_LOG=tlog,
                       QQ_RELAY_LOCAL="1", FRONT_HOME=front,
                       QQ_MUSE_RELAY_DIR=ROOT)
            r = subprocess.run(
                ["bash", os.path.join(ROOT, "muse_side",
                                      "qq-relay-warm-wait.sh"), str(wait)],
                capture_output=True, text=True, env=env, timeout=40)
            return r.stdout

    def test_warm_wait_expedited_rescue_after_defer(self):
        # 2026-12-19 race: claim orphaned by a defer must rescue in
        # seconds, not after the 150 s stranded threshold.
        out = self._run_warm_wait(30, [
            (-120, "gen_start"),
            (-22, "defer burst=OLDKEY reason=already_sent_parallel_worker"),
        ])
        self.assertIn("NEW_MESSAGES", out)
        self.assertIn('"pending":1', out)

    def test_warm_wait_no_expedite_while_generating(self):
        out = self._run_warm_wait(30, [
            (-22, "defer burst=OLDKEY reason=x"),
            (-10, "gen_start"),
        ])
        self.assertIn("IDLE_TIMEOUT", out)

    def test_warm_wait_re_rescue_when_rescue_yielded(self):
        out = self._run_warm_wait(60, [
            (-200, "gen_start"),
            (-60, "rescue n=1"),
        ])
        self.assertIn("NEW_MESSAGES", out)

    def test_warm_wait_rescue_silent_exit_orphan(self):
        # 2026-12-19 second race: worker woken, claimed, then exited
        # with no gen_start/ack/defer. Rescue at 30 s, not 150 s.
        out = self._run_warm_wait(40, [
            (-200, "gen_start"),
            (-38, "wake"),
        ])
        self.assertIn("NEW_MESSAGES", out)

    def test_warm_wait_no_rescue_when_gen_started(self):
        out = self._run_warm_wait(40, [
            (-38, "wake"),
            (-35, "gen_start"),
        ])
        self.assertIn("IDLE_TIMEOUT", out)

    def test_warm_wait_no_rescue_when_acked(self):
        out = self._run_warm_wait(40, [
            (-38, "wake"),
            (-30, "ack key=TESTKEY1"),
        ])
        self.assertIn("IDLE_TIMEOUT", out)

    def test_warm_wait_classic_stranded_rescue(self):
        out = self._run_warm_wait(200, [(-300, "gen_start")])
        self.assertIn("NEW_MESSAGES", out)

    def _run_watch(self, timing_lines, burst_age=120, warm_age=None,
                   runs=1, add_inbox_on_second=False,
                   burst_text="画图"):
        # All state (HOME, warm marker, timing log, queues) lives in
        # a temp dir: never touch production state (2026-12-20).
        import tempfile
        import time as _time
        with tempfile.TemporaryDirectory() as td:
            home = os.path.join(td, "home")
            for d in ("hooks/runtime", "hooks/state",
                      "messaging-relay/inbox",
                      "messaging-relay/processing"):
                os.makedirs(os.path.join(home, d))
            with open(os.path.join(
                    home, "hooks/runtime/hatch_hook_runtime.sh"),
                    "w", encoding="utf-8") as f:
                f.write('silent(){ echo "SILENT $1"; }\n'
                        'log(){ echo "LOG $1"; }\n'
                        'wake(){ echo "WAKE $1 $2"; }\n')
            now = _time.time()
            burst = os.path.join(
                home, "messaging-relay/processing/qq-b1.json")
            with open(burst, "w", encoding="utf-8") as f:
                json.dump({"idempotency_key": "K1",
                           "texts": [burst_text]}, f)
            os.utime(burst, (now - burst_age, now - burst_age))
            if warm_age is not None:
                marker = os.path.join(home, "hooks/state/qq-relay-warm")
                with open(marker, "w") as f:
                    f.write("")
                os.utime(marker, (now - warm_age, now - warm_age))
            tlog = os.path.join(home, "messaging-relay/timing.log")
            with open(tlog, "w", encoding="utf-8") as f:
                for off, kind in timing_lines:
                    f.write(f"{now + off:.3f} {kind}\n")
            env = dict(os.environ, HOME=home, QQ_MUSE_RELAY_DIR=ROOT,
                       QQ_RELAY_LOCAL="1")
            env.pop("HATCH_HOOK_DRY_RUN", None)
            env.pop("HATCH_HOOK_RUNTIME", None)
            outs = []
            for i in range(runs):
                if i == 1 and add_inbox_on_second:
                    nb = os.path.join(
                        home, "messaging-relay/inbox/qq-b2.json")
                    with open(nb, "w", encoding="utf-8") as f:
                        json.dump({"idempotency_key": "K2",
                                   "texts": ["新消息"]}, f)
                r = subprocess.run(
                    ["bash", os.path.join(ROOT, "muse_side",
                                          "qq-relay-watch.sh")],
                    capture_output=True, text=True, env=env, timeout=60)
                outs.append(r.stdout)
            with open(tlog, encoding="utf-8") as f:
                return outs, f.read()

    def test_watch_no_recycle_while_generation_alive(self):
        # 2026-12-19 09:12: cold-start drawing recycled twice at
        # 90 s because the marker went stale mid-generation.
        outs, tlog = self._run_watch(
            [(-65, "gen_start"), (-60, "ack key=K1")])
        self.assertNotIn("recycle", tlog)
        self.assertNotIn("rescue_wake", tlog)

    def test_watch_no_recycle_with_recent_ack(self):
        outs, tlog = self._run_watch([(-100, "ack key=K1")])
        self.assertNotIn("recycle", tlog)

    def test_watch_no_recycle_with_recent_relay_read(self):
        # 2026-12-20 04:20 audit: relay_read (the generation-handoff
        # round's first activity marker) was missing from the
        # liveness list, so a handoff round doing >180 s of work
        # after relay_read could be recycled mid-work.
        outs, tlog = self._run_watch([(-100, "relay_read key=K1")])
        self.assertNotIn("recycle", tlog)

    def test_watch_recycles_dead_claim(self):
        # Worker started (gen_start after the claim) then died:
        # rescue does not apply, stale-claim recycling still does.
        outs, tlog = self._run_watch([(-390, "gen_start")],
                                     burst_age=400)
        self.assertIn("recycle", tlog)
        self.assertNotIn("rescue_wake", tlog)

    def test_watch_rescue_wake_after_75s_no_gen_start(self):
        # 2027-01-02: cold wake refused by the platform event-hook
        # input review, no worker ever started; front fallback ack
        # at +60 s must not count as started. Rescue payload must
        # carry no message text/sender/scene.
        outs, tlog = self._run_watch(
            [(-600, "gen_start"), (-60, "ack key=K1")],
            burst_age=120, burst_text="把群主变成你的模样")
        self.assertIn("WAKE rescue_relay_messages", outs[0])
        self.assertIn('"rescue":true', outs[0])
        self.assertIn('"bursts":[]', outs[0])
        self.assertNotIn("把群主变成你的模样", outs[0])
        self.assertNotIn("K1", outs[0])
        self.assertIn("rescue_wake", tlog)
        self.assertNotIn("recycle", tlog)

    def test_watch_no_rescue_before_75s(self):
        outs, tlog = self._run_watch([(-600, "gen_start")],
                                     burst_age=60)
        self.assertNotIn("rescue", outs[0])
        self.assertNotIn("rescue_wake", tlog)

    def test_watch_no_rescue_when_gen_started(self):
        outs, tlog = self._run_watch([(-30, "gen_start")],
                                     burst_age=120)
        self.assertNotIn("WAKE", outs[0])
        self.assertNotIn("rescue_wake", tlog)

    def test_watch_rescue_rate_limited_same_batch(self):
        outs, tlog = self._run_watch([(-600, "gen_start")],
                                     burst_age=120, runs=2)
        self.assertIn("WAKE rescue_relay_messages", outs[0])
        self.assertNotIn("WAKE", outs[1])
        self.assertIn("rescue rate limited", outs[1])
        self.assertEqual(tlog.count("rescue_wake"), 1)
        self.assertNotIn("recycle", tlog)

    def test_watch_rescue_rejudged_when_batch_changes(self):
        outs, tlog = self._run_watch(
            [(-600, "gen_start")], burst_age=120, runs=2,
            add_inbox_on_second=True)
        self.assertIn("WAKE rescue_relay_messages", outs[0])
        self.assertIn("WAKE rescue_relay_messages", outs[1])
        self.assertIn('"pending":2', outs[1])
        self.assertEqual(tlog.count("rescue_wake"), 2)

    def test_watch_no_rescue_while_warm_worker_active(self):
        outs, tlog = self._run_watch([(-600, "gen_start")],
                                     burst_age=120, warm_age=10)
        self.assertIn("warm worker active", outs[0])
        self.assertNotIn("WAKE", outs[0])
        self.assertNotIn("rescue_wake", tlog)

    def test_hook_json_matches_prompt(self):
        with open(os.path.join(ROOT, "muse_side", "qq-relay-hook.json"),
                  encoding="utf-8") as f:
            hook = json.load(f)
        with open(os.path.join(ROOT, "muse_side", "qq-relay-prompt.txt"),
                  encoding="utf-8") as f:
            prompt = f.read().strip()
        self.assertEqual(hook["prompt"], prompt)
        self.assertTrue(hook["script_path"].endswith("qq-relay-watch.sh"))


    def test_rule16_dual_mode(self):
        with open(os.path.join(ROOT, "muse_side", "qq-relay-prompt.txt"),
                  encoding="utf-8") as f:
            prompt = f.read()
        # 双模式开关：模式文件 + 默认手动
        self.assertIn("qq-video-mode", prompt)
        self.assertIn("一律按 manual（单号手动确认，默认模式）", prompt)
        # auto 分支
        self.assertIn("待主聊天自动派豆龙生成（全自动，不弹确认）", prompt)
        self.assertIn("好了自动发回本群", prompt)
        # manual 分支
        self.assertIn("待主聊天一键确认", prompt)
        self.assertIn("去主聊天点一下确认", prompt)
        # 共用备料
        self.assertIn("任务标识（qqv-", prompt)
        self.assertIn("模式（auto/manual", prompt)
        self.assertIn("不要进热守候", prompt)
        self.assertIn("非主人要视频：不备料", prompt)
        # 内部标识不得进会公开同步的 prompt
        self.assertNotIn("27f9d150", prompt)

    def test_prompt_rescue_branch(self):
        with open(os.path.join(ROOT, "muse_side", "qq-relay-prompt.txt"),
                  encoding="utf-8") as f:
            prompt = f.read()
        self.assertIn("rescue=true", prompt)
        self.assertIn("bursts 为空但 pending>0", prompt)
        self.assertIn("自己读 dir（processing/）", prompt)

if __name__ == "__main__":
    unittest.main()


class AsyncMediaSummaryTests(unittest.TestCase):
    def burst_with_media(self, d, media_path, status="pending"):
        burst = rc.make_burst(
            channel="qq", idempotency_key="am1",
            sender={"id": "U1", "scope": "group"},
            reply={"target": "group", "group_openid": "G1",
                   "msg_id": "am1",
                   "api_path": "/v2/groups/G1/messages"},
            messages=[{"message_id": "am1", "kind": "image",
                       "media_path": media_path,
                       "media_status": status,
                       "media_url":
                           "https://multimedia.nt.qq.com.cn/d?x=1",
                       "file_name": "x.jpg", "quoted": True}])
        p = os.path.join(d, rc.burst_filename("qq", "am1"))
        rc.atomic_write_json(p, burst)
        return p

    def test_pending_media_not_in_media_paths(self):
        with tempfile.TemporaryDirectory() as d:
            dest = os.path.join(d, "x.jpg")
            b = summary.summarize(self.burst_with_media(d, dest))
            self.assertEqual(b["media_pending"], [dest])
            self.assertEqual(b["media_paths"], [])
            self.assertEqual(b["media"][0]["status"], "pending")
            self.assertTrue(b["media"][0]["quoted"])

    def test_landed_media_becomes_ready(self):
        with tempfile.TemporaryDirectory() as d:
            dest = os.path.join(d, "x.jpg")
            p = self.burst_with_media(d, dest)
            with open(dest, "wb") as f:
                f.write(b"img")
            b = summary.summarize(p)
            self.assertEqual(b["media_paths"], [dest])
            self.assertEqual(b["media_pending"], [])
            self.assertEqual(b["media"][0]["status"], "ready")

    def test_error_marker_surfaces_as_error(self):
        with tempfile.TemporaryDirectory() as d:
            dest = os.path.join(d, "x.jpg")
            p = self.burst_with_media(d, dest)
            with open(dest + ".error", "w", encoding="utf-8") as f:
                f.write("download failed: cdn stalled")
            b = summary.summarize(p)
            self.assertEqual(b["media"][0]["status"], "error")
            self.assertIn("cdn stalled", b["media"][0]["error"])
            self.assertEqual(b["media_pending"], [])


class MediaWaitTests(unittest.TestCase):
    def setUp(self):
        # Never touch the live warm marker / timing log: a test
        # refreshing the marker makes the watch hook believe a
        # warm worker is alive and it stops claiming bursts
        # (2026-12-20: a plain @ waited 3 min behind test runs).
        self._td = tempfile.TemporaryDirectory()
        self._old_marker = media_wait.WARM_MARKER
        self._old_timing = media_wait.TIMING_LOG
        media_wait.WARM_MARKER = os.path.join(
            self._td.name, "qq-relay-warm")
        media_wait.TIMING_LOG = os.path.join(
            self._td.name, "timing.log")

    def tearDown(self):
        media_wait.WARM_MARKER = self._old_marker
        media_wait.TIMING_LOG = self._old_timing
        self._td.cleanup()

    def burst(self, dest):
        return {"idempotency_key": "mw1",
                "media": [{"kind": "image", "path": dest,
                           "status": "pending", "error": None,
                           "url": "https://multimedia.nt.qq.com.cn/d"}]}

    def test_waits_until_file_lands(self):
        import threading
        with tempfile.TemporaryDirectory() as d:
            dest = os.path.join(d, "x.jpg")

            def land():
                time.sleep(0.3)
                with open(dest, "wb") as f:
                    f.write(b"img")

            threading.Thread(target=land).start()
            ready, errors, timed_out, waited = media_wait.wait_for_media(
                self.burst(dest), timeout=5, poll=0.05)
            self.assertEqual(ready, [dest])
            self.assertEqual(errors, {})
            self.assertEqual(timed_out, [])
            self.assertGreaterEqual(waited, 0.25)

    def test_error_marker_and_timeout(self):
        with tempfile.TemporaryDirectory() as d:
            dest = os.path.join(d, "x.jpg")
            with open(dest + ".error", "w", encoding="utf-8") as f:
                f.write("download failed: boom")
            ready, errors, timed_out, _ = media_wait.wait_for_media(
                self.burst(dest), timeout=5, poll=0.05)
            self.assertEqual(ready, [])
            self.assertIn("boom", errors[dest])

            dest2 = os.path.join(d, "y.jpg")
            ready, errors, timed_out, waited = \
                media_wait.wait_for_media(
                    self.burst(dest2), timeout=0.3, poll=0.05)
            self.assertEqual(timed_out, [dest2])
            self.assertLess(waited, 2)

    def test_no_pending_returns_immediately(self):
        ready, errors, timed_out, waited = media_wait.wait_for_media(
            {"idempotency_key": "x", "media": []}, timeout=5)
        self.assertEqual((ready, errors, timed_out), ([], {}, []))
        self.assertEqual(waited, 0.0)


class FramesToolTests(unittest.TestCase):
    """qq-relay-frames.py: standardized extraction + timing."""

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self._orig_timing = frames_mod.TIMING_LOG
        self._orig_root = frames_mod.FRAMES_ROOT
        frames_mod.TIMING_LOG = os.path.join(self._td.name,
                                             "timing.log")
        frames_mod.FRAMES_ROOT = os.path.join(self._td.name,
                                              "frames")

    def tearDown(self):
        frames_mod.TIMING_LOG = self._orig_timing
        frames_mod.FRAMES_ROOT = self._orig_root
        self._td.cleanup()

    def make_gif(self, n=20, size=(64, 48)):
        from PIL import Image
        path = os.path.join(self._td.name, "anim.gif")
        frames = []
        for i in range(n):
            img = Image.new("RGB", size, (i * 10 % 256, 40, 80))
            frames.append(img)
        frames[0].save(path, save_all=True,
                       append_images=frames[1:], duration=100,
                       loop=0)
        return path

    def test_pick_indices_even_and_capped(self):
        self.assertEqual(frames_mod.pick_indices(5, 8),
                         [0, 1, 2, 3, 4])
        idx = frames_mod.pick_indices(51, 8)
        self.assertEqual(len(idx), 8)
        self.assertEqual(idx[0], 0)
        self.assertEqual(idx[-1], 50)
        self.assertEqual(idx, sorted(idx))

    def test_animated_extracts_sheet_and_frames(self):
        path = self.make_gif(20)
        result = frames_mod.extract(path, want=8)
        self.assertEqual(result["kind"], "animated")
        self.assertEqual(result["total_frames"], 20)
        self.assertEqual(len(result["frames"]), 8)
        self.assertTrue(os.path.exists(result["sheet"]))
        for fp in result["frames"]:
            self.assertTrue(os.path.exists(fp))
        self.assertEqual(len(result["frame_times"]), 8)
        self.assertAlmostEqual(result["duration_secs"], 2.0,
                               places=1)

    def test_second_run_uses_cache(self):
        path = self.make_gif(12)
        first = frames_mod.extract(path, want=8)
        self.assertFalse(first["cached"])
        second = frames_mod.extract(path, want=8)
        self.assertTrue(second["cached"])
        self.assertEqual(second["sheet"], first["sheet"])

    def test_static_passthrough(self):
        from PIL import Image
        path = os.path.join(self._td.name, "still.png")
        Image.new("RGB", (32, 32), (1, 2, 3)).save(path)
        result = frames_mod.extract(path)
        self.assertEqual(result["kind"], "static")
        self.assertEqual(result["frames"], [path])
        self.assertIsNone(result["sheet"])

    def test_timing_lines_written_with_key(self):
        path = self.make_gif(10)
        frames_mod.log_timing("frames_start", key="k1")
        frames_mod.extract(path, want=4)
        frames_mod.log_timing("frames_done", key="k1", secs="0.10",
                              n=4, kind="animated")
        with open(frames_mod.TIMING_LOG, encoding="utf-8") as f:
            log = f.read()
        self.assertIn("frames_start key=k1", log)
        self.assertIn("frames_done key=k1", log)

    def test_dynamic_target_count_bounds(self):
        t = frames_mod.dynamic_target_count
        self.assertEqual(t(10, 1.0), 10)      # short: keep all
        self.assertEqual(t(51, 5.1), 10)      # ~2/sec
        self.assertEqual(t(72, 7.2), 14)
        self.assertEqual(t(500, 60.0), 16)    # clamped max
        self.assertEqual(t(100, 1.0), 6)      # clamped min

    def test_dynamic_pick_prefers_changed_frame(self):
        from PIL import Image
        path = os.path.join(self._td.name, "spike.gif")
        frames = []
        for i in range(30):
            # Distinct base colors so PIL does not merge frames.
            color = (250, 250, 250) if i == 17 else (10 + i, 10, 10)
            frames.append(Image.new("RGB", (64, 48), color))
        frames[0].save(path, save_all=True,
                       append_images=frames[1:], duration=100,
                       loop=0)
        result = frames_mod.extract(path)  # dynamic default
        self.assertEqual(result["mode"], "dynamic")
        self.assertIn(1.7, result["frame_times"])  # spike frame
        self.assertEqual(result["frame_times"][0], 0.0)
        self.assertEqual(result["frame_times"][-1], 2.9)
        self.assertLessEqual(len(result["frames"]), 16)

    def test_fixed_frames_override_still_works(self):
        path = self.make_gif(30)
        result = frames_mod.extract(path, want=4)
        self.assertEqual(result["mode"], "fixed")
        self.assertEqual(len(result["frames"]), 4)
