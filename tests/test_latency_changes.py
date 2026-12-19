"""Offline tests for the 2026-12-05 latency changes (no network)."""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))

import relay_common as rc  # noqa: E402
import inbox_wait  # noqa: E402
from muse_client import fetch_inbox  # noqa: E402
from muse_client.relay import RemoteFront, SshRunner, CONTROL_OPTS  # noqa: E402

HELPER = os.path.join(ROOT, "tools", "inbox_wait.py")


def burst(key, channel="qq"):
    return rc.make_burst(channel, key, {"id": "U"}, {"msg_id": key},
                         [{"message_id": key, "text": f"t-{key}"}])


def put(base, name, obj):
    d = os.path.join(base, "inbox")
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, name), "w") as f:
        f.write(obj if isinstance(obj, str) else json.dumps(obj))


class InboxWaitTest(unittest.TestCase):
    def test_claims_immediately(self):
        with tempfile.TemporaryDirectory() as b:
            put(b, "qq-a-1.json", burst("a"))
            t0 = time.monotonic()
            r = inbox_wait.wait_and_claim(b, wait=10)
            self.assertLess(time.monotonic() - t0, 1)
            self.assertEqual([c["name"] for c in r["claimed"]], ["qq-a-1.json"])
            self.assertEqual(os.listdir(os.path.join(b, "inbox")), [])

    def test_empty_waits_then_returns_nothing(self):
        with tempfile.TemporaryDirectory() as b:
            t0 = time.monotonic()
            r = inbox_wait.wait_and_claim(b, wait=0.5, interval=0.05)
            self.assertGreaterEqual(time.monotonic() - t0, 0.45)
            self.assertEqual(r["claimed"], [])

    def test_returns_as_soon_as_a_burst_arrives(self):
        with tempfile.TemporaryDirectory() as b:
            threading.Timer(0.3, put, (b, "qq-b-2.json", burst("b"))).start()
            t0 = time.monotonic()
            r = inbox_wait.wait_and_claim(b, wait=10, interval=0.05)
            took = time.monotonic() - t0
            self.assertLess(took, 2)
            self.assertEqual(len(r["claimed"]), 1)

    def test_leftovers_and_unsafe_names(self):
        with tempfile.TemporaryDirectory() as b:
            os.makedirs(os.path.join(b, "inbox-processing"))
            with open(os.path.join(b, "inbox-processing", "qq-old-1.json"),
                      "w") as f:
                f.write("{}")
            put(b, ".hidden.json", "{}")
            put(b, "x; rm -rf ~.json", "{}")
            r = inbox_wait.wait_and_claim(b, wait=5)
            self.assertEqual([c["name"] for c in r["claimed"]],
                             ["qq-old-1.json"])

    def test_wait_is_capped(self):
        clock = [0.0]
        sleeps = []

        def sleep(s):
            sleeps.append(s)
            clock[0] += s

        with tempfile.TemporaryDirectory() as b:
            inbox_wait.wait_and_claim(b, wait=999, interval=10,
                                      clock=lambda: clock[0], sleep=sleep)
        self.assertLessEqual(clock[0], inbox_wait.MAX_WAIT + 10)


class SshRunnerTest(unittest.TestCase):
    def _argv(self, **kw):
        seen = {}

        def run(argv, **k):
            seen["argv"] = argv
            return subprocess.CompletedProcess(argv, 0, b"", b"")

        SshRunner(host="front.example", run=run, **kw).ssh("true")
        return seen["argv"]

    def test_connection_reuse_on_by_default(self):
        argv = self._argv()
        for opt in CONTROL_OPTS:
            self.assertIn(opt, argv)
        self.assertEqual(argv[-1], "true")

    def test_connection_reuse_can_be_disabled(self):
        self.assertNotIn("ControlMaster=auto", self._argv(control=False))

    def test_known_hosts_follows_key_dir_and_accepts_new_only(self):
        argv = self._argv(key="/home/muse/.ssh/id_ed25519")
        self.assertIn("UserKnownHostsFile=/home/muse/.ssh/known_hosts", argv)
        self.assertIn("StrictHostKeyChecking=accept-new", argv)
        argv = self._argv(known_hosts="/x/kh")
        self.assertIn("UserKnownHostsFile=/x/kh", argv)


class LocalBashRunner:
    """Stands in for ssh: runs the remote command with local bash, so
    the real helper script and shell commands are exercised."""

    def __init__(self):
        self.calls = []

    def ssh(self, cmd, stdin_bytes=None, timeout=60):
        self.calls.append(cmd)
        r = subprocess.run(["bash", "-c", cmd], input=stdin_bytes,
                           capture_output=True, timeout=timeout)
        return r.returncode, r.stdout, r.stderr.decode()


class LegacyRunnerFake:
    """Old-style fake without a timeout kwarg (must keep working for
    the legacy path)."""

    def ssh(self, cmd, stdin_bytes=None):
        r = subprocess.run(["bash", "-c", cmd], input=stdin_bytes,
                           capture_output=True)
        return r.returncode, r.stdout, r.stderr.decode()


class FetchEndToEndTest(unittest.TestCase):
    def test_wait_mode_two_ssh_calls_total(self):
        with tempfile.TemporaryDirectory() as base, \
                tempfile.TemporaryDirectory() as local:
            put(base, "qq-a-1.json", burst("a"))
            put(base, "qq-b-2.json", burst("b"))
            put(base, "qq-bad-3.json", "{oops")
            runner = LocalBashRunner()
            remote = RemoteFront(runner, remote_dir=base, wait_helper=HELPER)
            got = fetch_inbox.fetch(remote, local, wait=5)
            self.assertEqual(len(got), 2)
            # claim(1) + quarantine(1, only because of the bad file) + release(1)
            self.assertEqual(len(runner.calls), 3)
            self.assertEqual(os.listdir(os.path.join(base, "inbox-processing")),
                             [])
            self.assertEqual(os.listdir(os.path.join(base, "inbox-bad")),
                             ["qq-bad-3.json"])
            # Re-run: nothing new, a duplicate left in processing is released.
            os.makedirs(os.path.join(base, "inbox-processing"), exist_ok=True)
            with open(os.path.join(base, "inbox-processing", "qq-a-1.json"),
                      "w") as f:
                json.dump(burst("a"), f)
            self.assertEqual(fetch_inbox.fetch(remote, local, wait=0), [])
            self.assertEqual(os.listdir(os.path.join(base, "inbox-processing")),
                             [])

    def test_wait_mode_returns_on_arrival(self):
        with tempfile.TemporaryDirectory() as base, \
                tempfile.TemporaryDirectory() as local:
            remote = RemoteFront(LocalBashRunner(), remote_dir=base,
                                 wait_helper=HELPER)
            threading.Timer(0.5, put, (base, "qq-c-4.json", burst("c"))).start()
            t0 = time.monotonic()
            got = fetch_inbox.fetch(remote, local, wait=20)
            self.assertLess(time.monotonic() - t0, 5)
            self.assertEqual(len(got), 1)

    def test_legacy_mode_with_old_runner_fake(self):
        with tempfile.TemporaryDirectory() as base, \
                tempfile.TemporaryDirectory() as local:
            put(base, "qq-a-1.json", burst("a"))
            remote = RemoteFront(LegacyRunnerFake(), remote_dir=base)
            self.assertEqual(len(fetch_inbox.fetch(remote, local)), 1)
            self.assertEqual(os.listdir(os.path.join(base, "inbox-processing")),
                             [])


if __name__ == "__main__":
    unittest.main()
