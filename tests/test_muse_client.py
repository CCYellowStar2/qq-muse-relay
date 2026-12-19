import contextlib
import io
import json
import os
import re
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import relay_common as rc
from muse_client import fetch_inbox, send_reply
from muse_client.relay import RemoteFront


class FakeCompleted:
    def __init__(self, rc_=0, stdout=b"", stderr=b""):
        self.returncode = rc_
        self.stdout = stdout
        self.stderr = stderr


class FakeSsh:
    """In-memory stand-in for the front server's filesystem behind the ssh CLI.

    Interprets exactly the remote command shapes relay.RemoteFront
    issues (mkdir/mv/ls/cat/rm) against a temp dir tree.
    """

    def __init__(self, root):
        self.root = root

    def __call__(self, argv, input=None, capture_output=True, timeout=None):
        cmd = argv[-1]
        try:
            return FakeCompleted(0, self._dispatch(cmd, input))
        except Exception as e:
            return FakeCompleted(1, b"", str(e).encode())

    def _local(self, remote_path):
        # Remote paths are absolute under the fake remote home.
        return os.path.join(self.root, remote_path.lstrip("/"))

    def _dispatch(self, cmd, input_bytes):
        if "for f in" in cmd:  # claim: mv inbox/*.json -> processing; ls
            inbox = self._local(re.search(r"for f in (\S+)/\*\.json", cmd).group(1))
            proc = self._local(re.search(r"mv -- \"\$f\" (\S+)/;", cmd).group(1))
            os.makedirs(inbox, exist_ok=True)
            os.makedirs(proc, exist_ok=True)
            for n in os.listdir(inbox):
                if n.endswith(".json"):
                    os.rename(os.path.join(inbox, n),
                              os.path.join(proc, n))
            return ("\n".join(sorted(os.listdir(proc)))).encode()
        m = re.match(r"cat -- (\S+)$", cmd)
        if m:
            with open(self._local(m.group(1)), "rb") as f:
                return f.read()
        m = re.match(r"rm( -f)? -- (\S+)$", cmd)
        if m:
            try:
                os.unlink(self._local(m.group(2)))
            except FileNotFoundError:
                if not m.group(1):
                    raise
            return b""
        m = re.match(r"mkdir -p (\S+) && mv -f -- (\S+) (\S+)$", cmd)
        if m:  # quarantine: move claimed burst to inbox-bad/
            os.makedirs(self._local(m.group(1)), exist_ok=True)
            os.replace(self._local(m.group(2)), self._local(m.group(3)))
            return b""
        m = re.match(r"mv -- (\S+) (\S+)$", cmd)
        if m:  # poison: rename claimed burst inside processing/
            os.replace(self._local(m.group(1)), self._local(m.group(2)))
            return b""
        if "cat >" in cmd:  # push: [umask 077 &&] mkdir && cat > tmp && mv tmp final
            tmp = re.search(r"cat > (\S+) &&", cmd).group(1)
            final = re.search(r"mv -- \S+ (\S+)$", cmd).group(1)
            lp = self._local(tmp)
            os.makedirs(os.path.dirname(lp), exist_ok=True)
            with open(lp, "wb") as f:
                f.write(input_bytes or b"")
            os.replace(lp, self._local(final))
            return b""
        raise ValueError(f"unhandled fake command: {cmd}")


def make_remote(tmp):
    runner = FakeSsh(tmp)
    # SshRunner's run= is our fake; host strings are decorative here.
    from muse_client.relay import SshRunner
    ssh = SshRunner(host="front.example", run=runner)
    return RemoteFront(ssh, remote_dir="/home/qqfront/messaging-front")


def seed_burst(remote_root, key="m1"):
    inbox = os.path.join(remote_root, "home/qqfront/messaging-front/inbox")
    os.makedirs(inbox, exist_ok=True)
    burst = rc.make_burst(
        channel="wechat", idempotency_key=key, sender={"id": "u1"},
        reply={"to": "u1", "context_token": "ctx"},
        messages=[{"message_id": key, "kind": "text", "text": "hi"}])
    name = rc.burst_filename("wechat", key)
    with open(os.path.join(inbox, name), "w") as f:
        json.dump(burst, f)
    return name


class FetchTests(unittest.TestCase):
    def test_fetch_claims_downloads_and_releases(self):
        with tempfile.TemporaryDirectory() as d:
            remote = make_remote(d)
            name = seed_burst(d)
            local = os.path.join(d, "local-inbox")
            fetched = fetch_inbox.fetch(remote, local)
            self.assertEqual(len(fetched), 1)
            data = rc.load_json(os.path.join(local, name))
            self.assertEqual(data["texts"], ["hi"])
            # Remote processing copy released after local write.
            proc = os.path.join(
                d, "home/qqfront/messaging-front/inbox-processing")
            self.assertEqual(os.listdir(proc), [])

    def test_second_fetch_is_empty_and_dedupes(self):
        with tempfile.TemporaryDirectory() as d:
            remote = make_remote(d)
            seed_burst(d)
            local = os.path.join(d, "local-inbox")
            fetch_inbox.fetch(remote, local)
            self.assertEqual(fetch_inbox.fetch(remote, local), [])

    def test_release_claimed_missing_file_is_success(self):
        with tempfile.TemporaryDirectory() as d:
            remote = make_remote(d)
            # rm -f semantics: a concurrent fetcher may already have
            # released the same claim; that must not raise.
            remote.release_claimed("wechat-missing-123456.json")

    def test_poison_burst_is_quarantined_and_good_burst_fetched(self):
        # 2026-12-06 merge: the poison file now leaves inbox-processing/
        # for the front server inbox-bad/ (was: renamed to .poison in place); the
        # POISON output line is unchanged for the Muse hook.
        with tempfile.TemporaryDirectory() as d:
            remote = make_remote(d)
            seed_burst(d)
            inbox = os.path.join(
                d, "home/qqfront/messaging-front/inbox")
            bad_name = "wechat-poison-abcdef123456.json"
            with open(os.path.join(inbox, bad_name), "wb") as f:
                f.write(b"{not json")
            local = os.path.join(d, "local-inbox")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                fetched = fetch_inbox.fetch(remote, local)
            self.assertEqual(len(fetched), 1)
            self.assertIn(f"POISON {bad_name}:", out.getvalue())
            proc = os.path.join(
                d, "home/qqfront/messaging-front/inbox-processing")
            self.assertEqual(os.listdir(proc), [])
            bad = os.path.join(d, "home/qqfront/messaging-front/inbox-bad")
            self.assertEqual(os.listdir(bad), [bad_name])

    def test_poison_quarantine_failure_does_not_stop_the_fetch(self):
        with tempfile.TemporaryDirectory() as d:
            remote = make_remote(d)
            seed_burst(d)
            inbox = os.path.join(d, "home/qqfront/messaging-front/inbox")
            with open(os.path.join(inbox, "wechat-bad-1.json"), "wb") as f:
                f.write(b"{")

            def boom(name):
                raise RuntimeError("mv failed")

            remote.quarantine_claimed = boom
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                fetched = fetch_inbox.fetch(remote, os.path.join(d, "l"))
            self.assertEqual(len(fetched), 1)
            self.assertIn("POISON_FAILED wechat-bad-1.json", out.getvalue())


class FetchLockTests(unittest.TestCase):
    def test_lock_contention_returns_none(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, ".fetch.lock")
            first = fetch_inbox.acquire_fetch_lock(path, timeout=0)
            self.assertIsNotNone(first)
            try:
                self.assertIsNone(
                    fetch_inbox.acquire_fetch_lock(path, timeout=0))
            finally:
                first.close()
            third = fetch_inbox.acquire_fetch_lock(path, timeout=0)
            self.assertIsNotNone(third)
            third.close()

    def test_main_skips_when_lock_busy(self):
        calls = []
        orig = fetch_inbox.acquire_fetch_lock
        fetch_inbox.acquire_fetch_lock = lambda *a, **k: None
        orig_fetch = fetch_inbox.fetch
        fetch_inbox.fetch = lambda *a, **k: calls.append(a)
        try:
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc_ = fetch_inbox.main(["--wait", "4"])
        finally:
            fetch_inbox.acquire_fetch_lock = orig
            fetch_inbox.fetch = orig_fetch
        self.assertEqual(rc_, 0)
        self.assertEqual(calls, [])  # no SSH at all
        self.assertIn("LOCK_BUSY", out.getvalue())
        self.assertIn("FETCH_OK 0", out.getvalue())

    def test_main_holds_lock_during_wait_fetch(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, ".fetch.lock")
            seen = {}
            orig = fetch_inbox.acquire_fetch_lock
            orig_fetch = fetch_inbox.fetch
            fetch_inbox.acquire_fetch_lock = lambda: orig(path, timeout=0)

            def fake_fetch(remote, local_dir, wait=None):
                seen["wait"] = wait
                # A second fetch must not get the lock meanwhile.
                seen["second"] = orig(path, timeout=0)

            fetch_inbox.fetch = fake_fetch
            try:
                with contextlib.redirect_stdout(io.StringIO()):
                    fetch_inbox.main(["--wait", "4"])
            finally:
                fetch_inbox.acquire_fetch_lock = orig
                fetch_inbox.fetch = orig_fetch
            self.assertEqual(seen["wait"], 4.0)
            self.assertIsNone(seen["second"])


class SendReplyTests(unittest.TestCase):
    def test_build_and_push_wechat_reply(self):
        with tempfile.TemporaryDirectory() as d:
            remote = make_remote(d)
            burst = rc.make_burst(
                channel="wechat", idempotency_key="m1",
                sender={"id": "u1"},
                reply={"to": "u1", "context_token": "ctx"},
                messages=[{"message_id": "m1", "kind": "text",
                           "text": "hi"}])
            reply = send_reply.build_reply(
                burst, [{"type": "text", "text": "answer"}])
            name = send_reply.push(remote, reply)
            landed = os.path.join(
                d, "home/qqfront/messaging-front/outbox", name)
            data = rc.load_json(landed)
            self.assertEqual(data["bubbles"][0]["text"], "answer")
            self.assertEqual(data["reply"]["context_token"], "ctx")

    def test_build_qq_reply_carries_enqueue_ts(self):
        burst = rc.make_burst(
            channel="qq", idempotency_key="g1", sender={"id": "M1"},
            reply={"target": "group", "group_openid": "G",
                   "msg_id": "g1", "api_path": "/v2/groups/G/messages"},
            messages=[{"message_id": "g1", "kind": "text", "text": "?"}])
        burst["enqueued_at"] = "2026-12-04T14:00:00+08:00"
        reply = send_reply.build_reply(
            burst, [{"type": "text", "text": "a"}])
        self.assertIn("in_reply_to_enqueued_ts", reply)
        self.assertGreater(reply["in_reply_to_enqueued_ts"], 1700000000)

    def test_unsafe_name_rejected(self):
        from muse_client.relay import safe_name
        with self.assertRaises(ValueError):
            safe_name("../evil.json")
        with self.assertRaises(ValueError):
            safe_name("a;rm -rf.json")
        self.assertEqual(safe_name("wechat-m1-abc123.json"),
                         "wechat-m1-abc123.json")


if __name__ == "__main__":
    unittest.main()
