#!/usr/bin/env python3
"""QQ official-bot front for the front server: receive + send ONLY, never replies.

Runs as qq-front.service on an always-on server with a fixed egress IP
(the QQ Open Platform IP allowlist). Network access is isolated in the
transport layer so the core is unit-tested offline with fakes.

Flow (official bot API, WebSocket mode):
  1. POST https://bots.qq.com/app/getAppAccessToken
     {appId, clientSecret} -> {access_token, expires_in}
  2. GET  https://api.sgroup.qq.com/gateway
     (Authorization: QQBot <token>) -> {url: wss://...}
  3. WebSocket: op10 Hello -> op2 Identify
     {token: "QQBot <token>", intents: 1<<25, shard: [0, 1]}
     intents bit 25 = GROUP_AND_C2C_EVENT: GROUP_AT_MESSAGE_CREATE
     (group messages that @ the bot) + C2C_MESSAGE_CREATE (DMs).
  4. op1 heartbeats with the last dispatch seq; op0 READY carries
     session_id, kept (with seq) for op6 Resume after a drop.
     Reconnect: exponential backoff; resume first, fresh identify
     when the gateway rejects resume (op9 / close).
  5. Message dispatches are enqueued into the SAME inbox format as
     every channel front (channel="qq"). The cursor concept does not
     exist here — the durability point is the enqueue itself, and
     QQ redelivery is bounded by the platform, so enqueue is done
     synchronously in the dispatch handler before any further frame
     is processed.
  6. Replies arrive as outbox files (pushed by the Muse side) and
     are sent as PASSIVE replies using the original msg_id:
       group: POST /v2/groups/{group_openid}/messages
       c2c:   POST /v2/users/{user_openid}/messages
     text {content, msg_type 0}, markdown {markdown, msg_type 2, only
     with QQ_MARKDOWN=1}, media {media.file_info, msg_type 7} after an
     upload to .../files (file_data, srv_send_msg=false); every
     message carries msg_id + a msg_seq from the persistent SeqLedger.
     Windows: C2C 60 min, group 5 min; at most MAX_REPLIES_PER_MSG
     messages per msg_id, checked before anything is sent. An expired
     window / exhausted budget is a terminal failure, filed to
     outbox/failed/, never retried blindly and never silently upgraded
     to a proactive message (different permission + quota).
  7. Liveness: gateway and outbox run in worker threads that report
     progress; the main thread pings the systemd watchdog
     (WATCHDOG=1) and exits (-> Restart=on-failure) when a thread dies
     or stalls. State: $FRONT_HOME/state/qq-front-health.json.

Secrets: AppID/AppSecret come from a 0600 env file (path from
QQ_BOT_ENV_FILE, default ~/messaging-front/qq-bot.env). The loader
REFUSES a file readable by group/other. Values are never logged,
never written to inbox/outbox files, and error messages name keys,
never values.
"""
import base64
import hashlib
import http.client
import json
import os
import re
import socket
import ssl
import stat
import struct
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import relay_common as rc  # noqa: E402

TOKEN_URL = "https://bots.qq.com/app/getAppAccessToken"
API_BASE = os.environ.get("QQ_API_BASE", "https://api.sgroup.qq.com").rstrip("/")
SANDBOX_API_BASE = "https://sandbox.api.sgroup.qq.com"
# Platform error codes meaning "caller IP not on the allowlist".
# On these, a formal-base call is retried once against the sandbox
# base (sandbox is allowlist-exempt) and the base switches for the
# rest of the process lifetime. QQ_NO_SANDBOX_FALLBACK=1 disables.
IP_ALLOWLIST_CODES = ("11298", "40023002")
# Platform dedupe rejection: the same (msg_id, msg_seq) was already
# accepted. After a connection-drop retry this means the FIRST
# attempt landed and only its response was lost — delivered, not
# failed. On a first attempt it means a msg_seq collision, remedied
# by reposting once with a fresh seq.
DEDUPE_CODE = "40054005"
_api_base = {"current": API_BASE, "fell_back": False}


def api_base():
    return _api_base["current"]


def _maybe_sandbox_fallback(err):
    """Switch to the sandbox API base on an IP-allowlist rejection.
    Returns True when the caller should retry the same call once."""
    if _api_base["fell_back"] or os.environ.get("QQ_NO_SANDBOX_FALLBACK"):
        return False
    if api_base() == SANDBOX_API_BASE:
        return False
    text = str(err)
    if not any(code in text for code in IP_ALLOWLIST_CODES):
        return False
    _api_base["current"] = SANDBOX_API_BASE
    _api_base["fell_back"] = True
    log("QQ_FRONT: IP allowlist rejection; switched API base to "
        "sandbox (allowlist-exempt) for this process")
    return True
INTENTS_GROUP_C2C = 1 << 25
# Passive-reply windows per scene (official docs, verified
# 2026-12-16: C2C 60 min, group 60 min — older docs said group
# 5 min). QQ_REPLY_WINDOW_SECS, if set, still overrides both.
_LEGACY_WINDOW = os.environ.get("QQ_REPLY_WINDOW_SECS")
REPLY_WINDOW_C2C_SECS = float(os.environ.get("QQ_REPLY_WINDOW_C2C_SECS",
                                             "3600"))
REPLY_WINDOW_GROUP_SECS = float(os.environ.get("QQ_REPLY_WINDOW_GROUP_SECS",
                                               "3600"))
# The window is measured from our enqueue (a few seconds after the
# platform's own timestamp): keep a small safety margin.
REPLY_WINDOW_MARGIN_SECS = 15.0
# Passive replies per msg_id. Official docs say 5, some docs/SDKs say
# 4 — default to the conservative 4.
MAX_REPLIES_PER_MSG = int(os.environ.get("QQ_MAX_REPLIES_PER_MSG", "4"))
# Connection-drop recovery for dedupe-safe bodies (owner decision
# 2026-12-17): after a connection-level drop, repost the SAME body
# on a fresh connection every 5s, up to 12 retries (~1 min). The
# platform dedupes on (msg_id, msg_seq), so a retry after an
# attempt that actually landed is rejected as a dupe (40054005)
# and treated as delivered — never double-posted.
CONN_RETRY_MAX = int(os.environ.get("QQ_CONN_RETRY_MAX", "12"))
CONN_RETRY_INTERVAL_SECS = float(
    os.environ.get("QQ_CONN_RETRY_INTERVAL_SECS", "5"))
# Long texts are split into several messages of at most this length.
TEXT_CHUNK_CHARS = int(os.environ.get("QQ_TEXT_CHUNK_CHARS", "1800"))
# Native markdown (msg_type 2) needs a platform permission; off by
# default, markdown bubbles are then sent as plain text.
MARKDOWN_ENABLED = os.environ.get("QQ_MARKDOWN", "0") == "1"
FRONT_HOME = os.environ.get(
    "FRONT_HOME", os.path.expanduser("~/messaging-front"))
INBOX_DIR = os.path.join(FRONT_HOME, "inbox")
OUTBOX_DIR = os.path.join(FRONT_HOME, "outbox")
STATE_DIR = os.path.join(FRONT_HOME, "state")
SEQ_LEDGER_PATH = os.path.join(STATE_DIR, "qq-msg-seq.json")
SESSION_STATE_PATH = os.path.join(STATE_DIR, "qq-gateway-session.json")
MEMBER_NAMES_PATH = os.path.join(STATE_DIR, "qq-member-names.json")
HEALTH_PATH = os.path.join(STATE_DIR, "qq-front-health.json")
# Inbound attachments are downloaded here so bursts carry an the front server
# path, (CONTRACT: media[].path on the front server).
MEDIA_DIR = os.path.join(FRONT_HOME, "media", "qq")
MEDIA_MAX_BYTES = int(os.environ.get("QQ_MEDIA_MAX_BYTES",
                                     str(20 * 1024 * 1024)))
# Inbound downloads only from QQ's own CDNs (host == or ends with
# "." + one of these), https on 443, every redirect hop re-checked.
MEDIA_HOSTS = tuple(
    h.strip().lower().lstrip(".") for h in os.environ.get(
        "QQ_MEDIA_HOSTS", "qq.com,qq.com.cn,qpic.cn,qlogo.cn,gtimg.cn"
    ).split(",") if h.strip())
# Direct-egress circuit breaker for media hosts: QQ's media CDN can
# stall host-wide from this VM's egress (verified 2026-12-18), and
# paying two 15s timeouts before the PC fallback on EVERY image
# made quoted-image replies wait ~30s. Once a host's direct path
# fails and the PC fallback proves it can fetch, remember the host
# as direct-dead for a while and go PC-first; after the window,
# probe direct once with a short timeout so recovery is picked up
# automatically. State persists across front restarts.
MEDIA_DIRECT_DEAD_SECS = float(os.environ.get(
    "QQ_MEDIA_DIRECT_DEAD_SECS", "600"))
MEDIA_DIRECT_PROBE_TIMEOUT = float(os.environ.get(
    "QQ_MEDIA_DIRECT_PROBE_TIMEOUT", "5"))
MEDIA_BREAKER_PATH = os.path.join(STATE_DIR, "qq-media-direct.json")
# Outbound media: the front uploads ONLY files under these dirs (Muse
# pushes its files to outbox-media/ with send_reply.py), never an
# arbitrary path named in an outbox file.
OUTBOX_MEDIA_DIR = os.path.join(FRONT_HOME, "outbox-media")
UPLOAD_ROOTS = (OUTBOX_MEDIA_DIR, MEDIA_DIR)
UPLOAD_MAX_BYTES = int(os.environ.get("QQ_UPLOAD_MAX_BYTES",
                                      str(10 * 1024 * 1024)))
MEDIA_FILE_TYPES = {"image": 1, "video": 2, "file": 4}  # 4: not yet open
# Liveness: the process exits (systemd restarts it) when a worker
# thread dies or stops making progress for this long.
GATEWAY_STALL_SECS = float(os.environ.get("QQ_GATEWAY_STALL_SECS", "180"))
OUTBOX_STALL_SECS = float(os.environ.get("QQ_OUTBOX_STALL_SECS", "900"))
HEALTH_INTERVAL_SECS = 10.0
OUTBOX_MEDIA_KEEP_DAYS = float(os.environ.get("QQ_OUTBOX_MEDIA_KEEP_DAYS",
                                              "7"))
# Optional sender allowlist (comma-separated openids). Unset/empty =
# accept everyone (the worker then enforces the owner rule, as before).
ALLOWED_OPENIDS = frozenset(
    s.strip() for s in os.environ.get("QQ_ALLOWED_OPENIDS", "").split(",")
    if s.strip())
# Backlog notice (owner decision 2027-01-02): when the oldest queued
# burst ages past the threshold with no recent worker activity, send
# ONE proactive C2C notice to the owner (never to a group) so a VM
# freeze / stuck worker is not silent. Pure script, zero tokens.
# QQ_OWNER_OPENID unset = feature off.
OWNER_OPENID = os.environ.get("QQ_OWNER_OPENID", "").strip()
BACKLOG_THRESHOLD_SECS = float(
    os.environ.get("QQ_BACKLOG_THRESHOLD_SECS", "300"))
BACKLOG_COOLDOWN_SECS = float(
    os.environ.get("QQ_BACKLOG_COOLDOWN_SECS", "1800"))
BACKLOG_WORKER_QUIET_SECS = float(
    os.environ.get("QQ_BACKLOG_WORKER_QUIET_SECS", "180"))
BACKLOG_STATE_PATH = os.path.join(STATE_DIR, "qq-backlog-notice.json")
RELAY_TIMING_LOG = os.environ.get(
    "RELAY_TIMING_LOG", os.path.expanduser("~/messaging-relay/timing.log"))
RELAY_QUEUE_DIRS = tuple(
    d for d in os.environ.get(
        "QQ_RELAY_QUEUE_DIRS",
        os.pathsep.join([
            INBOX_DIR,
            os.path.expanduser("~/messaging-relay/inbox"),
            os.path.expanduser("~/messaging-relay/processing"),
        ])).split(os.pathsep) if d)


def log(msg):
    """Journal line; flushed so ordering survives a block-buffered pipe.
    Timestamped: gap analysis (VM replacements, gateway drops) is
    impossible from untimestamped lines."""
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


# --------------------------------------------------------------------------
# Credentials
# --------------------------------------------------------------------------

class CredentialError(RuntimeError):
    pass


def load_env_file(path):
    """Parse a KEY=VALUE env file, enforcing 0600-or-stricter perms.

    Returns a dict. Raises CredentialError naming the problem but
    never any value.
    """
    st = os.stat(path)  # FileNotFoundError propagates, names path only
    if st.st_mode & 0o077:
        raise CredentialError(
            f"{path}: permissions {oct(st.st_mode & 0o777)} are too "
            "open for a credential file; chmod 600 it")
    out = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" not in line:
                raise CredentialError(f"{path}: malformed line (no '=')")
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def load_credentials(path=None):
    path = path or os.environ.get(
        "QQ_BOT_ENV_FILE", os.path.join(FRONT_HOME, "qq-bot.env"))
    env = load_env_file(path)
    # The allowlist may live in the env file (binding writes it there);
    # process env wins when both are set.
    global ALLOWED_OPENIDS, OWNER_OPENID
    if not ALLOWED_OPENIDS and env.get("QQ_ALLOWED_OPENIDS"):
        ALLOWED_OPENIDS = frozenset(
            s.strip() for s in env["QQ_ALLOWED_OPENIDS"].split(",")
            if s.strip())
    if not OWNER_OPENID and env.get("QQ_OWNER_OPENID"):
        OWNER_OPENID = env["QQ_OWNER_OPENID"].strip()
    app_id = env.get("QQ_APP_ID", "")
    secret = env.get("QQ_APP_SECRET", "")
    if not app_id or not secret:
        raise CredentialError(
            f"{path}: QQ_APP_ID / QQ_APP_SECRET missing or empty")
    return app_id, secret


# --------------------------------------------------------------------------
# Transport layer (the ONLY part that touches the real network)
# --------------------------------------------------------------------------

class HttpError(RuntimeError):
    """HTTP-level failure; .status is the HTTP code (None = network).
    .conn_error marks a connection-level drop (peer closed/reset the
    connection before a usable response) — the one failure class a
    fresh-connection retry may recover, for dedupe-safe bodies only."""

    def __init__(self, msg, status=None, conn_error=False):
        super().__init__(msg)
        self.status = status
        self.conn_error = conn_error


# Connection-level drops seen in production (2026-12-17): the sandbox
# egress proxy recycles long-lived tunnels, so a POST can land exactly
# on a tunnel teardown — "Remote end closed connection without
# response" (http.client.RemoteDisconnected). Timeouts and DNS errors
# are deliberately NOT in this set: a timeout may mean the platform
# is still processing, and a DNS failure will not heal in one retry.
_CONN_ERROR_TYPES = (http.client.RemoteDisconnected,
                     http.client.IncompleteRead,
                     ConnectionResetError, ConnectionAbortedError,
                     BrokenPipeError, ssl.SSLError)


def _is_conn_error(exc):
    if isinstance(exc, _CONN_ERROR_TYPES):
        return True
    reason = getattr(exc, "reason", None)
    if reason is not None and reason is not exc:
        return _is_conn_error(reason)
    return "Remote end closed" in str(exc)


class HttpTransport:
    """JSON-over-HTTPS via urllib. Methods return parsed JSON dicts
    and raise HttpError (a RuntimeError) carrying the HTTP status on
    failure. The access token is passed per call and never stored or
    logged here."""

    def __init__(self, timeout=30, opener=None):
        self.timeout = timeout
        self._custom_opener = opener is not None
        self._opener = opener or urllib.request.build_opener()

    def _fresh_connection(self):
        """Drop any per-opener connection state so the next call dials
        a brand-new TCP/TLS (and proxy CONNECT tunnel). urllib never
        pools connections across requests, but rebuilding the opener
        also discards handler-level state after a tunnel teardown."""
        if not self._custom_opener:
            self._opener = urllib.request.build_opener()

    def _call(self, method, url, body=None, token=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if token:
            req.add_header("Authorization", f"QQBot {token}")
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8") or "{}")
        except urllib.error.HTTPError as e:
            # Body may carry a platform error code/message; it never
            # carries our secret. Truncate hard anyway.
            detail = e.read().decode("utf-8", "replace")[:200]
            raise HttpError(f"HTTP {e.code} from {url}: {detail}",
                            status=e.code)
        except urllib.error.URLError as e:
            conn = _is_conn_error(e)
            if conn:
                self._fresh_connection()
            raise HttpError(f"network error calling {url}: {e.reason}",
                            conn_error=conn)
        except _CONN_ERROR_TYPES as e:
            # RemoteDisconnected & friends can escape urllib unwrapped
            # (e.g. raised while reading the response body). Normalize
            # them so callers see one failure shape.
            self._fresh_connection()
            raise HttpError(str(e) or type(e).__name__, conn_error=True)

    def post_json(self, url, body, token=None):
        return self._call("POST", url, body=body, token=token)

    def get_json(self, url, token=None):
        return self._call("GET", url, token=token)


class StdlibWebSocket:
    """Minimal RFC 6455 client over ssl/socket — stdlib only.

    Supports exactly what the QQ gateway needs: text frames, ping ->
    pong, close, fragmented-message reassembly. Client frames are
    masked as the RFC requires. NOT a general-purpose ws library.
    """

    def __init__(self, url, timeout=40):
        if not url.startswith("wss://"):
            raise ValueError("gateway url must be wss://")
        hostport, _, path = url[6:].partition("/")
        host, _, port = hostport.partition(":")
        self._timeout = timeout
        self._sock = ssl.create_default_context().wrap_socket(
            self._connect_raw(host, int(port or 443), timeout),
            server_hostname=host)
        self._sock.settimeout(timeout)
        self._buf = b""
        self._frag = []  # text fragments of a message still being received
        key = base64.b64encode(os.urandom(16)).decode()
        req = (f"GET /{path} HTTP/1.1\r\nHost: {hostport}\r\n"
               "Upgrade: websocket\r\nConnection: Upgrade\r\n"
               f"Sec-WebSocket-Key: {key}\r\n"
               "Sec-WebSocket-Version: 13\r\n\r\n")
        self._sock.sendall(req.encode())
        resp = self._read_until(b"\r\n\r\n").decode("latin1")
        if " 101 " not in resp.split("\r\n", 1)[0]:
            raise RuntimeError(f"websocket upgrade refused: "
                               f"{resp.splitlines()[0] if resp else 'empty'}")
        expect = base64.b64encode(hashlib.sha1(
            (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
            .encode()).digest()).decode()
        if expect not in resp:
            raise RuntimeError("websocket upgrade: bad Sec-WebSocket-Accept")

    @staticmethod
    def _connect_raw(host, port, timeout):
        """TCP connect, honoring HTTPS_PROXY via HTTP CONNECT.

        Some sandboxes only allow egress through a forward proxy;
        a direct TLS handshake there fails with WRONG_VERSION_NUMBER.
        When no proxy env is set this is a plain direct connect.
        """
        proxy = (os.environ.get("HTTPS_PROXY")
                 or os.environ.get("https_proxy") or "")
        if not proxy:
            return socket.create_connection((host, port), timeout=timeout)
        parts = urllib.parse.urlsplit(proxy)
        if not parts.hostname:
            return socket.create_connection((host, port), timeout=timeout)
        sock = socket.create_connection(
            (parts.hostname, parts.port or 3128), timeout=timeout)
        lines = [f"CONNECT {host}:{port} HTTP/1.1",
                 f"Host: {host}:{port}"]
        if parts.username:
            cred = f"{urllib.parse.unquote(parts.username)}:" \
                   f"{urllib.parse.unquote(parts.password or '')}"
            lines.append("Proxy-Authorization: Basic "
                         + base64.b64encode(cred.encode()).decode())
        sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = sock.recv(4096)
            if not chunk:
                sock.close()
                raise ConnectionError("proxy closed during CONNECT")
            resp += chunk
            if len(resp) > 65536:
                sock.close()
                raise ConnectionError("proxy CONNECT response too large")
        status = resp.split(b"\r\n", 1)[0].decode("latin1")
        if " 200 " not in status:
            sock.close()
            raise ConnectionError(f"proxy CONNECT refused: {status}")
        return sock

    def _read_until(self, marker):
        while marker not in self._buf:
            chunk = self._sock.recv(4096)
            if not chunk:
                raise ConnectionError("socket closed during handshake")
            self._buf += chunk
        head, _, rest = self._buf.partition(marker)
        self._buf = rest
        return head + marker

    def send_text(self, text):
        payload = text.encode("utf-8")
        mask = os.urandom(4)
        n = len(payload)
        if n < 126:
            head = bytes([0x81, 0x80 | n])
        elif n < 65536:
            head = bytes([0x81, 0xFE]) + struct.pack(">H", n)
        else:
            head = bytes([0x81, 0xFF]) + struct.pack(">Q", n)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        # recv_text may have shrunk the socket timeout; sends always
        # get the full timeout.
        self._sock.settimeout(self._timeout)
        self._sock.sendall(head + mask + masked)

    def _send_control(self, opcode, payload=b""):
        mask = os.urandom(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self._sock.settimeout(self._timeout)
        self._sock.sendall(bytes([0x80 | opcode, 0x80 | len(payload)])
                           + mask + masked)

    def _try_parse_frame(self):
        """Pop one complete frame off the buffer: (fin, opcode, payload),
        or None when the buffer does not hold a whole frame yet. Never
        consumes a partial frame, so a read timeout cannot desync the
        stream."""
        buf = self._buf
        if len(buf) < 2:
            return None
        b0, b1 = buf[0], buf[1]
        ln = b1 & 0x7F
        pos = 2
        if ln == 126:
            if len(buf) < 4:
                return None
            ln = struct.unpack(">H", buf[2:4])[0]
            pos = 4
        elif ln == 127:
            if len(buf) < 10:
                return None
            ln = struct.unpack(">Q", buf[2:10])[0]
            pos = 10
        mask = None
        if b1 & 0x80:
            if len(buf) < pos + 4:
                return None
            mask = buf[pos:pos + 4]
            pos += 4
        if len(buf) < pos + ln:
            return None
        payload = buf[pos:pos + ln]
        if mask is not None:
            payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self._buf = buf[pos + ln:]
        return b0 & 0x80, b0 & 0x0F, payload

    def recv_text(self, timeout=None):
        """Return the next complete text message; auto-pongs pings.

        timeout=None: block, and let the socket's default timeout
        raise (handshake/legacy behaviour). timeout=N: return None if
        no complete message arrives within N seconds — partial frames
        stay buffered for the next call. This is what lets the session
        loop wake up to send heartbeats on an idle connection.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            frame = self._try_parse_frame()
            if frame is not None:
                fin, opcode, raw = frame
                if opcode == 0x9:  # ping
                    self._send_control(0xA, raw)
                    continue
                if opcode == 0x8:
                    raise ConnectionError("websocket closed by server")
                if opcode in (0x1, 0x0):
                    self._frag.append(raw)
                    if fin:
                        data, self._frag = b"".join(self._frag), []
                        return data.decode("utf-8")
                continue  # pong / other control frames: ignore
            if deadline is None:
                self._sock.settimeout(self._timeout)
            else:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._sock.settimeout(remaining)
            try:
                chunk = self._sock.recv(65536)
            except TimeoutError:  # socket.timeout is an alias (3.10+)
                if deadline is None:
                    raise
                return None
            if not chunk:
                raise ConnectionError("socket closed mid-frame")
            self._buf += chunk

    def close(self):
        try:
            self._send_control(0x8)
        except Exception:
            pass
        try:
            self._sock.close()
        except Exception:
            pass


def ws_connect(url):
    return StdlibWebSocket(url)


# --------------------------------------------------------------------------
# Core logic (transport-injected, offline-testable)
# --------------------------------------------------------------------------

class TokenManager:
    def __init__(self, http, app_id, secret, clock=time.time):
        self.http = http
        self.app_id = app_id
        self._secret = secret
        self.clock = clock
        self._token = None
        self._expires_at = 0

    def get(self):
        if self._token and self.clock() < self._expires_at - 60:
            return self._token
        body = {"appId": self.app_id, "clientSecret": self._secret}
        try:
            data = self.http.post_json(TOKEN_URL, body)
        except HttpError as e:
            # Fetching a token sends nothing and changes nothing on
            # the platform: one fresh-connection retry is always safe.
            if not e.conn_error:
                raise
            data = self.http.post_json(TOKEN_URL, body)
        token = data.get("access_token")
        if not token:
            raise RuntimeError("token endpoint returned no access_token")
        self._token = token
        self._expires_at = self.clock() + float(data.get("expires_in", 7200))
        return token

    def invalidate(self):
        self._token = None
        self._expires_at = 0


def _attachment_kind(content_type, filename):
    ct = (content_type or "").lower()
    for kind in ("image", "video"):
        if ct.startswith(kind):
            return kind
    if ct.startswith("audio") or ct == "voice" or \
            (filename or "").lower().endswith((".silk", ".amr")):
        return "voice"
    return "file"


def _attachment_url(url):
    url = (url or "").strip()
    if url.startswith("http://"):
        url = "https://" + url[len("http://"):]  # QQ CDNs all serve TLS
    elif url and not url.startswith("https://"):
        url = "https://" + url  # QQ often omits the scheme
    return url


def media_url_allowed(url, hosts=None):
    """True only for https://<QQ CDN host>[:443]/... with no userinfo.
    Blocks the download path from being pointed at arbitrary hosts
    (internal addresses, attacker servers) by a crafted event."""
    hosts = MEDIA_HOSTS if hosts is None else hosts
    try:
        p = urllib.parse.urlsplit(url)
        port = p.port
    except ValueError:
        return False
    host = (p.hostname or "").rstrip(".").lower()
    if p.scheme != "https" or not host or p.username or p.password:
        return False
    if port not in (None, 443):
        return False
    return any(host == h or host.endswith("." + h) for h in hosts)


class _CheckedRedirect(urllib.request.HTTPRedirectHandler):
    """Re-validate every redirect hop against the CDN allowlist."""
    max_redirections = 3

    def __init__(self, hosts):
        super().__init__()
        self.hosts = hosts

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not media_url_allowed(newurl, self.hosts):
            host = urllib.parse.urlsplit(newurl).hostname
            raise ValueError(f"redirect to disallowed host {host!r}")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


# --- media direct-egress circuit breaker (see MEDIA_DIRECT_DEAD_SECS)
_direct_dead_until = {}
_direct_breaker_lock = threading.Lock()
_direct_breaker_loaded = False


def _breaker_path():
    return os.environ.get("QQ_MEDIA_BREAKER_PATH", MEDIA_BREAKER_PATH)


def _breaker_load_locked():
    global _direct_breaker_loaded
    if _direct_breaker_loaded:
        return
    _direct_breaker_loaded = True
    try:
        with open(_breaker_path(), encoding="utf-8") as f:
            data = json.load(f)
        now = time.time()
        for host, until in data.items():
            if isinstance(until, (int, float)) and until > now:
                _direct_dead_until[str(host).lower()] = float(until)
    except Exception:
        pass


def _breaker_save_locked():
    try:
        path = _breaker_path()
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_direct_dead_until, f)
        os.replace(tmp, path)
    except Exception:
        pass


def _direct_breaker_state(host):
    """'open': skip direct, PC-first. 'probe': dead window passed,
    try direct once with a short timeout. 'closed': normal."""
    if not host:
        return "closed"
    with _direct_breaker_lock:
        _breaker_load_locked()
        until = _direct_dead_until.get(host)
        if until is None:
            return "closed"
        return "open" if time.time() < until else "probe"


def _mark_direct_dead(host):
    if not host:
        return
    with _direct_breaker_lock:
        _breaker_load_locked()
        _direct_dead_until[host] = time.time() + MEDIA_DIRECT_DEAD_SECS
        _breaker_save_locked()
    log(f"QQ_FRONT: media direct path dead for {host}; "
        f"PC-first for {int(MEDIA_DIRECT_DEAD_SECS)}s")


def _clear_direct_dead(host):
    if not host:
        return
    with _direct_breaker_lock:
        _breaker_load_locked()
        if _direct_dead_until.pop(host, None) is not None:
            _breaker_save_locked()
            log(f"QQ_FRONT: media direct path recovered for {host}")


def _reset_direct_breaker():
    """Test helper: forget all breaker state (memory + file)."""
    global _direct_breaker_loaded
    with _direct_breaker_lock:
        _direct_dead_until.clear()
        _direct_breaker_loaded = True
        _breaker_save_locked()


def _pc_ssh_base():
    """SSH argv prefix reaching the user's Windows PC over Tailscale
    (proxy auth from HTTPS_PROXY, never logged). None when the proxy
    env is missing."""
    import urllib.parse as _up
    proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
    if not proxy:
        return None
    u = _up.urlsplit(proxy)
    if not u.hostname or not u.username:
        return None
    auth = f"{u.username}:{u.password or ''}"
    host = os.environ.get("QQ_MEDIA_PC_HOST", "")
    if not host:
        return None
    return ["ssh", "-i", os.path.expanduser("~/.ssh/id_ed25519"),
            "-o", f"ProxyCommand=socat - PROXY:{u.hostname}:%h:%p,"
                  f"proxyport=3130,proxyauth={auth}",
            "-o", "ConnectTimeout=15", "-o", "StrictHostKeyChecking=no",
            host]


def _stdout_bytes(result):
    out = getattr(result, "stdout", None) or b""
    return out.encode() if isinstance(out, str) else out


def _stdout_text(result):
    return _stdout_bytes(result).decode("utf-8", "replace")


# Copy-back tuning (measured 2026-12-20): the VM->PC path through
# the egress proxy + Tailscale caps a single stream at ~110KB/s
# (scp, legacy scp and ssh-stdout all alike), so a 5MB GIF spent
# 54s of its 66s PC fetch in the scp copy-back. Parallel chunk
# streams lift the aggregate to ~160KB/s (x8: 30s vs 45s), and
# each SSH handshake costs ~4s, so the remote temp-file delete
# also leaves the critical path.
_PC_CHUNK_BYTES = 512 * 1024
_PC_MAX_STREAMS = 8
_PC_SINGLE_STREAM_MAX = 1_000_000


def _pc_copy_back(base, remote_path, size, tmp, run):
    """Stream the PC-side temp file back in parallel chunks and
    assemble it at `tmp`. Raises on any chunk that fails twice."""
    if size <= 0:
        open(tmp, "wb").close()
        return 0
    if size <= _PC_SINGLE_STREAM_MAX:
        n_chunks = 1
    else:
        n_chunks = min(_PC_MAX_STREAMS,
                       -(-size // _PC_CHUNK_BYTES))
    bounds = [(size * i // n_chunks,
               size * (i + 1) // n_chunks - size * i // n_chunks)
              for i in range(n_chunks)]

    def fetch_chunk(i):
        start, length = bounds[i]
        script = (
            "import sys\n"
            f"f=open({json.dumps(remote_path)},'rb')\n"
            f"f.seek({start})\n"
            f"sys.stdout.buffer.write(f.read({length}))\n")
        last = None
        for _attempt in range(2):
            r = run(base + ["python -"], inp=script, timeout=120)
            data = _stdout_bytes(r)
            if r.returncode == 0 and len(data) == length:
                return data
            last = RuntimeError(
                f"pc copy-back chunk {i} failed "
                f"(rc={r.returncode}, {len(data)}/{length} bytes)")
        raise last

    if n_chunks == 1:
        chunks = [fetch_chunk(0)]
    else:
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=n_chunks) as ex:
            chunks = list(ex.map(fetch_chunk, range(n_chunks)))
    with open(tmp, "wb") as f:
        for chunk in chunks:
            f.write(chunk)
    if os.path.getsize(tmp) != size:
        raise RuntimeError("pc copy-back size mismatch")
    return n_chunks


def _pc_delete_quiet(base, remote_path, run):
    try:
        run(base + [f'del "{remote_path}"'], timeout=30)
    except Exception:
        pass


def _pc_fetch(url, dest_path, max_bytes, runner=None,
              tmp_suffix=".part", timings=None):
    """Download `url` on the user's PC (different egress) and copy it
    back. QQ's media CDN stalls host-wide from this VM's egress proxy
    (verified 2026-12-18: 0 bytes at 90s, all TLS variants), while
    the PC reaches it in <1s. The URL is embedded as a JSON string
    literal in the remote script — never shell-interpolated.
    Returns dest_path; raises on failure."""
    import subprocess
    import uuid as _uuid
    base = _pc_ssh_base()
    if base is None:
        raise RuntimeError("pc fallback unavailable (no proxy env)")

    def default_run(cmd, inp=None, timeout=90):
        inp_b = inp.encode() if isinstance(inp, str) else inp
        return subprocess.run(cmd, input=inp_b, capture_output=True,
                              timeout=timeout)

    run = runner or default_run
    tag = _uuid.uuid4().hex[:12]
    remote_name = f"qqmedia-{tag}.bin"
    script = (
        "import urllib.request,os,sys\n"
        f"url={json.dumps(url)}\n"
        f"cap={int(max_bytes)}\n"
        "req=urllib.request.Request(url,headers={'User-Agent':'Mozilla/5.0'})\n"
        "try:\n"
        "    data=urllib.request.urlopen(req,timeout=30).read(cap+1)\n"
        "except Exception as e:\n"
        "    print('ERR',type(e).__name__,getattr(e,'code',''));sys.exit(1)\n"
        "if len(data)>cap:\n"
        "    print('ERR too-big');sys.exit(1)\n"
        f"p=os.path.join(os.environ.get('TEMP','C:\\\\Windows\\\\Temp'),{json.dumps(remote_name)})\n"
        "open(p,'wb').write(data)\n"
        "print('OK',p,len(data))\n")
    t0 = time.time()
    r = run(base + ["python -"], inp=script, timeout=90)
    if timings is not None:
        timings["pc_download_secs"] = round(time.time() - t0, 1)
    out = _stdout_text(r).strip()
    if r.returncode != 0 or not out.startswith("OK "):
        raise RuntimeError(f"pc fetch failed: {out[:120]}")
    parts = out.split()
    remote_path, size = parts[1], int(parts[2])
    tmp = dest_path + tmp_suffix
    t0 = time.time()
    try:
        n_chunks = _pc_copy_back(base, remote_path, size, tmp, run)
        if timings is not None:
            timings["pc_copyback_secs"] = round(time.time() - t0, 1)
            timings["pc_chunks"] = n_chunks
            timings["pc_size"] = size
    except Exception:
        if os.path.exists(tmp):
            os.remove(tmp)
        threading.Thread(
            target=_pc_delete_quiet, args=(base, remote_path, run),
            daemon=True).start()
        raise RuntimeError("pc fetch copy-back failed")
    os.replace(tmp, dest_path)
    # Temp-file cleanup is one more ~4s SSH handshake; it must not
    # tax the reply, so it runs after the file has landed.
    threading.Thread(
        target=_pc_delete_quiet, args=(base, remote_path, run),
        daemon=True).start()
    return dest_path


# --- IP-based direct fetch -------------------------------------
# Measured 2026-12-20: hostname-based CONNECT through the egress
# proxy stalls for multimedia.nt.qq.com.cn (the proxy-side
# resolution path for this host), while CONNECT to real CDN edge
# IPs succeeds (TLS handshake 6-9s, then HTTP flows). QQ is not
# blocking this egress IP; resolving via DoH and connecting by
# IP (SNI + cert verification against the hostname) restores the
# direct path. Some edges still stall, so IPs are raced.

_DOH_URL = "https://dns.google/resolve"
_IP_CACHE_TTL = 600
_IP_RACE_MAX = 4
_IP_HEADER_BUDGET_FLOOR = 30  # cold edges: TLS stalls 6-20s+
_IP_WAVE_CAP = 15  # per-IP socket timeout inside one wave
_ip_cache = {}
_ip_cache_lock = threading.Lock()


def _doh_resolve(host, timeout=10):
    q = urllib.parse.urlencode({"name": host, "type": "A"})
    req = urllib.request.Request(
        f"{_DOH_URL}?{q}", headers={"accept": "application/dns-json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = json.loads(r.read())
    ips = []
    for ans in data.get("Answer", []):
        if ans.get("type") == 1:
            ip = ans.get("data", "")
            # 198.18.0.0/15 is the proxy's fake-IP range, never a
            # real CDN edge.
            if ip and not ip.startswith("198.18."):
                ips.append(ip)
    return ips


def _resolve_ips(host, resolver=None):
    if resolver is not None:
        return resolver(host)
    now = time.time()
    with _ip_cache_lock:
        hit = _ip_cache.get(host)
        if hit and now - hit[0] < _IP_CACHE_TTL:
            return list(hit[1])
    ips = _doh_resolve(host)
    if ips:
        with _ip_cache_lock:
            _ip_cache[host] = (now, list(ips))
    return ips


def _proxy_connect(ip, host, timeout):
    """CONNECT to ip:443 via the egress proxy; TLS with SNI and
    certificate verification against `host`. Returns the wrapped
    socket. Module-level so tests can patch it."""
    proxy = os.environ.get("HTTPS_PROXY") or \
        os.environ.get("https_proxy")
    if not proxy:
        raise RuntimeError("no proxy env for ip direct")
    u = urllib.parse.urlsplit(proxy)
    auth = base64.b64encode(
        f"{u.username}:{u.password or ''}".encode()).decode()
    s = socket.create_connection(
        (u.hostname, u.port or 3128), timeout=timeout)
    try:
        s.sendall(
            (f"CONNECT {ip}:443 HTTP/1.1\r\nHost: {ip}:443\r\n"
             f"Proxy-Authorization: Basic {auth}\r\n\r\n").encode())
        s.settimeout(timeout)
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = s.recv(4096)
            if not chunk:
                raise ConnectionError("proxy closed during CONNECT")
            resp += chunk
            if len(resp) > 65536:
                raise ConnectionError("proxy CONNECT response too large")
        line = resp.split(b"\r\n")[0].decode(errors="replace")
        if " 200" not in line:
            raise ConnectionError(f"proxy CONNECT failed: {line[:80]}")
        ctx = ssl.create_default_context()
        return ctx.wrap_socket(s, server_hostname=host)
    except Exception:
        try:
            s.close()
        except Exception:
            pass
        raise


def _race_ips(ips, host, path, budget, connector):
    """Race CONNECT+TLS+GET-headers across `ips` in waves of
    _IP_RACE_MAX; first valid HTTP response wins. Edge quality
    varies (cold edges stall TLS for 6-15s+, warm ones answer
    in <1s), so waves keep trying fresh edges until the budget
    runs out. Returns (resp, sock)."""
    deadline = time.time() + budget
    errors = []
    for wave_start in range(0, len(ips), _IP_RACE_MAX):
        wave = ips[wave_start:wave_start + _IP_RACE_MAX]
        remaining = deadline - time.time()
        if remaining <= 0:
            break
        results = {}
        done = threading.Event()
        lock = threading.Lock()
        wave_timeout = min(remaining, _IP_WAVE_CAP)

        def attempt(ip, wave_timeout=wave_timeout):
            try:
                sock = connector(ip, host, timeout=wave_timeout)
                try:
                    req = (f"GET {path} HTTP/1.1\r\nHost: {host}\r\n"
                           "User-Agent: Mozilla/5.0\r\n"
                           "Accept-Encoding: identity\r\n"
                           "Connection: close\r\n\r\n")
                    sock.sendall(req.encode())
                    resp = http.client.HTTPResponse(sock)
                    resp.begin()
                except Exception:
                    sock.close()
                    raise
                with lock:
                    if "winner" not in results:
                        results["winner"] = (resp, sock)
                        done.set()
                    else:
                        sock.close()
            except Exception as e:  # noqa: BLE001 - aggregated below
                with lock:
                    results.setdefault("errors", []).append((ip, e))
                    if len(results["errors"]) >= len(wave):
                        done.set()

        threads = [threading.Thread(target=attempt, args=(ip,),
                                     daemon=True) for ip in wave]
        for t in threads:
            t.start()
        done.wait(min(max(0.0, deadline - time.time()),
                      _IP_WAVE_CAP + 5))
        if "winner" in results:
            return results["winner"]
        errors.extend(results.get("errors", []))
    detail = "; ".join(f"{ip}:{type(e).__name__}"
                        for ip, e in errors) or "no response"
    log(f"QQ_FRONT: media ip direct failed host={host} {detail}")
    raise TimeoutError(f"ip direct failed for {host}: {detail}")


def _ip_open_response(url, hosts, budget, resolver=None,
                      connector=None):
    """Open `url` via IP-based direct fetch, following redirects
    (allowlist-checked per hop). Returns (resp, sock) with
    headers already read."""
    connector = connector or _proxy_connect
    current = url
    for _hop in range(4):
        if not media_url_allowed(current, hosts):
            raise RuntimeError(
                f"media redirect to disallowed host: {current!r}")
        parts = urllib.parse.urlsplit(current)
        host = (parts.hostname or "").lower()
        ips = _resolve_ips(host, resolver=resolver)
        if not ips:
            raise TimeoutError(f"no IPs resolved for {host}")
        path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        resp, sock = _race_ips(ips, host, path,
                               budget, connector)
        if resp.status in (301, 302, 303, 307, 308):
            loc = resp.headers.get("Location")
            sock.close()
            if not loc:
                raise ConnectionError("redirect without Location")
            current = urllib.parse.urljoin(current, loc)
            continue
        if resp.status != 200:
            sock.close()
            raise ConnectionError(f"media HTTP {resp.status}")
        return resp, sock
    raise ConnectionError("too many media redirects")


def _direct_attempt_ip(url, dest_path, tmp, max_bytes, hosts,
                       timeout, resolver=None, connector=None):
    budget = max(timeout, _IP_HEADER_BUDGET_FLOOR)
    resp, sock = _ip_open_response(
        url, hosts, budget, resolver=resolver, connector=connector)
    try:
        declared = resp.headers.get("Content-Length")
        if declared and declared.isdigit() and \
                int(declared) > max_bytes:
            raise RuntimeError(
                f"attachment exceeds {max_bytes} bytes")
        total = 0
        with open(tmp, "wb") as f:
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    raise RuntimeError(
                        f"attachment exceeds {max_bytes} bytes")
                f.write(chunk)
        os.replace(tmp, dest_path)
        return dest_path
    finally:
        try:
            sock.close()
        except Exception:
            pass
        if os.path.exists(tmp):
            os.remove(tmp)


def _direct_attempt(url, dest_path, tmp, max_bytes, hosts, opener,
                    timeout):
    """One direct-egress attempt. Production (opener=None) uses
    the IP-based fetch above; an injected opener (tests) keeps
    the legacy urllib path. Returns dest_path; raises the
    network error. Size-cap violations raise RuntimeError
    immediately."""
    if opener is None:
        return _direct_attempt_ip(
            url, dest_path, tmp, max_bytes, hosts, timeout)
    use_opener = opener
    req = urllib.request.Request(
        url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with use_opener.open(req, timeout=timeout) as resp, \
                open(tmp, "wb") as f:
            declared = resp.headers.get("Content-Length") if \
                getattr(resp, "headers", None) is not None else None
            if declared and declared.isdigit() and \
                    int(declared) > max_bytes:
                raise RuntimeError(
                    f"attachment exceeds {max_bytes} bytes")
            total = 0
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    raise RuntimeError(
                        f"attachment exceeds {max_bytes} bytes")
                f.write(chunk)
        os.replace(tmp, dest_path)
        return dest_path
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def _direct_download(url, dest_path, tmp, max_bytes, hosts, opener,
                     timeout, attempts):
    """Try this VM's direct egress `attempts` times. Returns
    dest_path; raises the last network error."""
    last_exc = None
    for _attempt in range(attempts):
        try:
            return _direct_attempt(url, dest_path, tmp, max_bytes,
                                   hosts, opener, timeout)
        except (TimeoutError, ConnectionError, OSError,
                urllib.error.URLError) as e:
            last_exc = e
            continue
    raise last_exc


# In the closed-breaker race the PC fetch starts this long after
# the direct retry, so a healthy direct path never pays an SSH
# round trip; a stalled direct path stops taxing the reply after
# roughly stagger + PC time instead of two full timeouts.
MEDIA_PC_STAGGER_SECS = float(os.environ.get(
    "QQ_MEDIA_PC_STAGGER_SECS", "2"))


def _pc_stagger_secs():
    try:
        return float(os.environ.get("QQ_MEDIA_PC_STAGGER_SECS",
                                    MEDIA_PC_STAGGER_SECS))
    except ValueError:
        return MEDIA_PC_STAGGER_SECS


def _race_pc_direct(url, dest_path, max_bytes, hosts, opener,
                    pc_runner, direct_timeout, pc_stagger_secs, host,
                    timings=None):
    """Fetch via direct egress and the PC fallback concurrently;
    first success wins. Both racers write their own tmp file and
    atomically rename onto dest_path, so a late loser can only
    replace the winner's file with identical bytes.

    Breaker bookkeeping: a direct success clears the dead mark; a
    PC success with the direct attempt failed (re)marks the host
    dead. When the PC wins while direct is still running, the
    caller returns at once and a bookkeeping thread settles the
    breaker when the direct attempt ends. Raises the direct
    error when both routes fail; a size-cap RuntimeError from
    direct propagates immediately (the PC route enforces the
    same cap)."""
    results = {}
    direct_done = threading.Event()
    pc_done = threading.Event()

    def run_direct():
        try:
            _direct_attempt(url, dest_path, dest_path + ".part.d",
                            max_bytes, hosts, opener, direct_timeout)
            results["direct"] = None
        except Exception as e:  # noqa: BLE001 - reported to caller
            results["direct"] = e
        finally:
            direct_done.set()

    def run_pc():
        try:
            if pc_stagger_secs > 0:
                direct_done.wait(pc_stagger_secs)
                if results.get("direct") is None and \
                        direct_done.is_set():
                    results["pc"] = "skipped"
                    return
            _pc_fetch(url, dest_path, max_bytes, runner=pc_runner,
                      tmp_suffix=".part.p", timings=timings)
            results["pc"] = None
        except Exception as e:  # noqa: BLE001 - reported to caller
            results["pc"] = e
        finally:
            pc_done.set()

    def settle_breaker():
        direct_done.wait()
        if results.get("direct") is None:
            _clear_direct_dead(host)
        elif isinstance(results.get("direct"), RuntimeError):
            pass  # size cap: not a reachability signal
        else:
            _mark_direct_dead(host)

    t_direct = threading.Thread(target=run_direct, daemon=True)
    t_pc = threading.Thread(target=run_pc, daemon=True)
    t_direct.start()
    t_pc.start()
    while True:
        if results.get("direct") is None and direct_done.is_set():
            _clear_direct_dead(host)
            return dest_path
        if isinstance(results.get("direct"), RuntimeError):
            raise results["direct"]
        if results.get("pc") is None and pc_done.is_set():
            # PC won. Settle the breaker now if direct already
            # finished (the common fake/fast case); otherwise let
            # a bookkeeping thread do it without delaying us.
            if direct_done.wait(0.5):
                settle_breaker()
            else:
                threading.Thread(target=settle_breaker,
                                 daemon=True).start()
            return dest_path
        if direct_done.is_set() and pc_done.is_set():
            break
        time.sleep(0.02)
    raise results["direct"]


def download_attachment(url, dest_path, max_bytes=None, timeout=15,
                        hosts=None, opener=None, pc_runner=None,
                        timings=None):
    """Stream one attachment to dest_path (tmp + rename), size-capped.
    Only QQ CDN hosts (MEDIA_HOSTS) are fetched, on every redirect hop.
    Returns dest_path. Raises on any failure; never leaves a partial
    file under the final name.

    Route choice per host (circuit breaker, see
    MEDIA_DIRECT_DEAD_SECS): a host whose direct path recently
    failed while the PC fallback worked is fetched PC-first, so
    replies stop paying direct timeouts per image; after the dead
    window the direct path is probed in a race against the PC
    fetch, so recovery is picked up without taxing the reply.
    With no dead mark, direct races the PC fetch from the start
    (PC staggered by MEDIA_PC_STAGGER_SECS), so a cold-edge TLS
    stall overlaps the PC fetch instead of preceding it. The PC path is only a
    shortcut, never a single point of failure: when it fails,
    direct is tried as the last resort."""
    max_bytes = MEDIA_MAX_BYTES if max_bytes is None else max_bytes
    hosts = MEDIA_HOSTS if hosts is None else hosts
    if not media_url_allowed(url, hosts):
        host = urllib.parse.urlsplit(url).hostname if url else None
        raise ValueError(f"media host not allowed: {host!r}")
    host = (urllib.parse.urlsplit(url).hostname or "").lower()
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    tmp = dest_path + ".part"
    pc_enabled = os.environ.get("QQ_MEDIA_PC_FALLBACK", "1") != "0"
    state = _direct_breaker_state(host)
    if state == "open" and pc_enabled:
        try:
            return _pc_fetch(url, dest_path, max_bytes,
                             runner=pc_runner, tmp_suffix=".part.p",
                             timings=timings)
        except Exception:
            pass  # PC unreachable: direct below is the last resort
        try:
            out = _direct_download(url, dest_path, tmp, max_bytes,
                                   hosts, opener, timeout, 1)
            _clear_direct_dead(host)
            return out
        except (TimeoutError, ConnectionError, OSError,
                urllib.error.URLError) as e:
            # PC failed too and direct just failed again: direct
            # is confirmed still dead, restart the dead window.
            _mark_direct_dead(host)
            raise e
    if not pc_enabled:
        out = _direct_download(url, dest_path, tmp, max_bytes,
                               hosts, opener, timeout, 2)
        _clear_direct_dead(host)
        return out
    if state == "probe":
        return _race_pc_direct(
            url, dest_path, max_bytes, hosts, opener, pc_runner,
            direct_timeout=min(timeout, MEDIA_DIRECT_PROBE_TIMEOUT),
            pc_stagger_secs=0, host=host, timings=timings)
    # Closed breaker: race direct against the PC fetch from the
    # start (PC staggered a couple of seconds). Edge TLS quality
    # varies minute to minute (0.7s warm, 20s+ stalled), so a
    # serialized direct-first attempt taxes the reply whenever
    # the edges are cold; racing overlaps the flake with the PC
    # fetch instead.
    return _race_pc_direct(
        url, dest_path, max_bytes, hosts, opener, pc_runner,
        direct_timeout=timeout,
        pc_stagger_secs=_pc_stagger_secs(), host=host,
        timings=timings)


def _clean_name(value, limit=40):
    """Sanitize a platform display name for bursts and scene logs.

    QQ group events carry author.username (QQ nickname) and, since
    2026-11-16, author.member_nickname (the in-group card name);
    mentions carry the same fields. Names are user-controlled text:
    collapse whitespace/newlines and strip characters that would
    break the scene-log format or forge extra log lines.
    """
    if not isinstance(value, str):
        return ""
    name = value
    for ch in "()|[]{}<>:：\r\n\t":
        name = name.replace(ch, " ")
    name = " ".join(name.split())
    return name[:limit].strip()


def _names_from(obj):
    """Extract {username, member_nickname, display_name} from an
    author or mention dict; display prefers the in-group card name."""
    if not isinstance(obj, dict):
        return {}
    out = {}
    username = _clean_name(obj.get("username"))
    member = _clean_name(obj.get("member_nickname"))
    if username:
        out["username"] = username
    if member:
        out["member_nickname"] = member
    display = member or username
    if display:
        out["display_name"] = display
    return out


def _mention_label(mid, names):
    display = (names or {}).get("display_name")
    if display:
        return f"(@{display}|{str(mid)[-4:]})"
    return f"(@成员{str(mid)[-4:]})"


def _ext_entry_shape(entry):
    """Shape of one message_scene.ext entry.

    QQ packs scene metadata as "key=value" strings; the key names
    are exactly what field discovery needs (e.g. whether quoting
    a message adds a reference key), while values stay hidden
    behind a length. Entries without a clean key prefix fall
    back to a plain length so nothing value-like can leak."""
    if isinstance(entry, str):
        key, sep, rest = entry.partition("=")
        if sep and re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,39}", key):
            return f"{key}=str({len(rest)})"
        return f"str({len(entry)})"
    return _event_shape(entry, 3)


def _event_shape(obj, depth=0):
    """Key-only shape of a gateway payload, for field discovery.

    Logs structure without values: dicts recurse (depth-capped),
    lists report their length and first element's shape, scalars
    report only their type name. Used to check whether the
    platform sends quote/reference fields we do not parse yet
    (owner decision 2026-12-18: log field names first, verify
    with a real quoted message, then implement parsing)."""
    if isinstance(obj, dict):
        if depth >= 3:
            return "{...}"
        parts = []
        for k, v in sorted(obj.items()):
            if k == "ext" and isinstance(v, list):
                # message_scene.ext: every entry's key matters,
                # not just the first one's shape.
                parts.append("ext: [" + ", ".join(
                    _ext_entry_shape(e) for e in v) + "]")
            else:
                parts.append(f"{k}: {_event_shape(v, depth + 1)}")
        return "{" + ", ".join(parts) + "}"
    if isinstance(obj, list):
        if not obj:
            return "[]"
        return f"[{len(obj)} x {_event_shape(obj[0], depth + 1)}]"
    if isinstance(obj, str):
        return f"str({len(obj)})"
    return type(obj).__name__


def _parse_quote(d):
    """Extract quote/reference info from a message payload.

    Verified against a live quoted group message (2026-12-18):
    message_scene.ext carries ref_msg_idx=<idx> alongside the
    message's own msg_idx, and msg_elements[0] holds the quoted
    message ({msg_idx, message_type, content, attachments}).
    Returns None when the message quotes nothing."""
    scene = d.get("message_scene") or {}
    ref_idx = None
    for item in scene.get("ext") or []:
        if isinstance(item, str) and item.startswith("ref_msg_idx="):
            ref_idx = item.split("=", 1)[1] or None
    elements = d.get("msg_elements") or []
    el = elements[0] if elements and isinstance(elements[0], dict) else None
    if not ref_idx and el is None:
        return None
    quote = {"ref_msg_idx": ref_idx}
    if el is not None:
        quote["quoted_msg_idx"] = el.get("msg_idx")
        quote["quoted_message_type"] = el.get("message_type")
        # Strip QQ's inline face/attachment placeholder tags from the
        # quoted text (e.g. <faceType=6,...> before an image) so the
        # [引用：...] prefix stays readable.
        quote["quoted_text"] = re.sub(
            r"<(?:faceType|attachmentType)=[^>]*>",
            "", el.get("content") or "").strip()
        atts = []
        for att in el.get("attachments") or []:
            if not isinstance(att, dict):
                continue
            atts.append({
                "kind": _attachment_kind(att.get("content_type"),
                                         att.get("filename") or ""),
                "url": _attachment_url(att.get("url")),
                "file_name": att.get("filename") or "",
            })
        quote["quoted_attachments"] = atts
    return quote


def parse_message_event(event_type, d, fetch_media=None, media_dir=None,
                        defer_media=None):
    """Normalize a GROUP_AT/C2C dispatch payload into a burst, or
    return None for events we do not queue.

    Attachments (images, files, voice, video) become extra message
    entries. With fetch_media (callable(url, dest_path) -> path) they
    are downloaded into media_dir under a name derived from the msg id
    (a redelivery overwrites the same file instead of piling up
    copies); a failed download keeps the entry with media_error + url
    so the worker still sees that something arrived. With defer_media
    (callable(url, dest_path) -> "ready"|"pending") the download is
    registered for async completion instead: the entry carries the
    final media_path plus media_status, and the burst can be
    enqueued (and acked) before the bytes land."""
    if event_type not in ("GROUP_AT_MESSAGE_CREATE", "C2C_MESSAGE_CREATE",
                          "GROUP_MESSAGE_CREATE"):
        return None
    msg_id = d.get("id")
    if not msg_id:
        return None
    author = d.get("author") or {}
    if event_type in ("GROUP_AT_MESSAGE_CREATE", "GROUP_MESSAGE_CREATE"):
        openid = author.get("member_openid") or author.get("id")
        reply = {"target": "group", "group_openid": d.get("group_openid"),
                 "msg_id": msg_id}
        api_path = f"/v2/groups/{d.get('group_openid')}/messages"
    else:
        openid = author.get("user_openid") or author.get("id")
        reply = {"target": "user", "user_openid": openid, "msg_id": msg_id}
        api_path = f"/v2/users/{openid}/messages"
    reply["api_path"] = api_path
    text = (d.get("content") or "").strip()
    mentions_out = []
    if event_type in ("GROUP_AT_MESSAGE_CREATE", "GROUP_MESSAGE_CREATE"):
        # Group content may keep <@openid> tokens. Drop the bot's own
        # token; render other members' tokens with their display name
        # when the event carries one (mentions[].username /
        # member_nickname), falling back to the id tail.
        for m in d.get("mentions") or []:
            if not isinstance(m, dict):
                continue
            mid = m.get("id") or m.get("member_openid") or m.get("openid")
            if not mid:
                continue
            names = _names_from(m)
            entry = {"id": mid}
            entry.update(names)
            if m.get("is_you") is True:
                entry["is_you"] = True
            mentions_out.append(entry)
            for tok in (f"<@{mid}>", f"<@!{mid}>",
                        f'<qqbot-at-user id="{mid}" />',
                        f'<qqbot-at-user id="{mid}"/>'):
                if m.get("is_you") is True:
                    text = text.replace(tok, "")
                else:
                    text = text.replace(tok, _mention_label(mid, names))
        text = text.strip()
    entries = []
    if text:
        entries.append({"message_id": msg_id, "kind": "text", "text": text,
                        "timestamp": d.get("timestamp")})
    stem = hashlib.sha1(str(msg_id).encode()).hexdigest()[:16]
    for i, att in enumerate(d.get("attachments") or []):
        if not isinstance(att, dict):
            continue
        url = _attachment_url(att.get("url"))
        fname = att.get("filename") or ""
        kind = _attachment_kind(att.get("content_type"), fname)
        entry = {"message_id": msg_id, "kind": kind, "file_name": fname,
                 "media_url": url, "timestamp": d.get("timestamp")}
        ext_override = None
        if kind == "voice":
            # Voice: the platform's own transcript goes into the text
            # stream so Muse can answer without decoding SILK; the WAV
            # rendition (when offered) is downloaded instead of SILK.
            asr = (att.get("asr_refer_text") or "").strip()
            if asr:
                entry["asr_refer_text"] = asr
                entry["text"] = f"[语音转写] {asr}"
            wav = _attachment_url(att.get("voice_wav_url"))
            if wav:
                url = wav
                entry["media_url"] = wav
                ext_override = "wav"
        if not url:
            entry["media_error"] = "attachment has no url"
        elif media_dir and (defer_media is not None or
                            fetch_media is not None):
            ext = ext_override or (
                fname.rsplit(".", 1)[-1][:8] if "." in fname else
                {"image": "jpg", "video": "mp4", "voice": "silk"}.get(
                    kind, "bin"))
            ext = rc.sanitize_key(ext) or "bin"
            dest = os.path.join(media_dir, f"{stem}-{i}.{ext}")
            if defer_media is not None:
                entry["media_path"] = dest
                entry["media_status"] = defer_media(url, dest)
            else:
                try:
                    entry["media_path"] = fetch_media(url, dest)
                except Exception as e:
                    entry["media_error"] = (
                        f"download failed: {str(e)[:120]}")
        entries.append(entry)
    quote = _parse_quote(d)
    if quote:
        # Quoted attachments become their own entries (downloaded
        # like regular ones) so the worker can see what was quoted;
        # the quoted text rides on the first entry as quoted_*.
        for qi, qatt in enumerate(quote.pop("quoted_attachments", [])):
            qentry = {"message_id": msg_id, "kind": qatt["kind"],
                      "file_name": qatt["file_name"],
                      "media_url": qatt["url"], "quoted": True,
                      "timestamp": d.get("timestamp")}
            if not qatt["url"]:
                qentry["media_error"] = "quoted attachment has no url"
            elif media_dir and (defer_media is not None or
                                fetch_media is not None):
                ext = (qatt["file_name"].rsplit(".", 1)[-1][:8]
                       if "." in qatt["file_name"] else
                       {"image": "jpg", "video": "mp4",
                        "voice": "silk"}.get(qatt["kind"], "bin"))
                ext = rc.sanitize_key(ext) or "bin"
                dest = os.path.join(media_dir, f"{stem}-q{qi}.{ext}")
                if defer_media is not None:
                    qentry["media_path"] = dest
                    qentry["media_status"] = defer_media(qatt["url"], dest)
                else:
                    try:
                        qentry["media_path"] = fetch_media(qatt["url"], dest)
                    except Exception as e:
                        qentry["media_error"] = (
                            f"download failed: {str(e)[:120]}")
            entries.append(qentry)
        if entries:
            entries[0].update(quote)
    if not entries:
        # Nothing parseable (e.g. empty content, no attachments): still
        # surface the turn instead of dropping it silently.
        entries.append({"message_id": msg_id, "kind": "text", "text": "",
                        "timestamp": d.get("timestamp")})
        if quote:
            entries[0].update(quote)
    sender = {"id": openid, "scope": reply["target"]}
    sender.update(_names_from(author))
    if isinstance(author.get("bot"), bool):
        sender["bot"] = author["bot"]
    burst = rc.make_burst(
        channel="qq",
        idempotency_key=str(msg_id),
        sender=sender,
        reply=reply,
        messages=entries,
        first_ts=d.get("timestamp") or rc.now_iso(),
        last_ts=d.get("timestamp") or rc.now_iso(),
    )
    if mentions_out:
        burst["mentions"] = mentions_out
    return burst


class QQFrontCore:
    """One gateway session: identify/resume, heartbeat, dispatch ->
    enqueue. run_session() returns when the socket dies; run()
    reconnects with backoff and resumes when possible."""

    def __init__(self, http, ws_factory, token_mgr, enqueue,
                 clock=time.time, sleep=time.sleep, log=log,
                 fetch_media=None, media_dir=None, allowed_openids=None,
                 liveness=None, ambient_dir=None, session_state_path=None,
                 member_names_path=None, ack_outbox_dir=None,
                 media_resume_dirs=()):
        self.http = http
        self.liveness = liveness
        self.ws_factory = ws_factory
        self.tokens = token_mgr
        self.enqueue = enqueue  # callable(burst) -> path
        self.clock = clock
        self.sleep = sleep
        self.log = log
        self.fetch_media = fetch_media
        self.media_dir = media_dir
        # Async media (QQ_MEDIA_ASYNC=0 reverts to blocking
        # downloads): bursts enqueue at once with media entries
        # marked pending; background jobs land the bytes and
        # drop <dest>.done / <dest>.error markers the worker
        # waits on. A slow or frozen download then delays only
        # the media-aware part of the reply, never the ack.
        self._media_async = bool(media_dir) and \
            os.environ.get("QQ_MEDIA_ASYNC", "1") != "0"
        self._media_jobs = {}
        self._media_jobs_lock = threading.Lock()
        self._media_sem = threading.Semaphore(4)
        self._pending_media_jobs = []
        self.media_resume_dirs = tuple(media_resume_dirs or ())
        self.allowed_openids = frozenset(allowed_openids or ())
        self.session_id = None
        self.seq = None
        # Persist (session_id, seq) so a PROCESS restart (VM
        # replacement kills the front) can still Resume: a fresh
        # Identify does not replay events sent while disconnected,
        # so without this, messages arriving during the restart gap
        # are silently lost. Verified live 2026-12-16.
        self.session_state_path = session_state_path
        self._recent_msg_ids = []  # bounded dedupe for repeat pushes
        self._load_session()
        self.heartbeat_interval = 45.0
        self._last_heartbeat = 0.0
        self._heartbeat_acked = True
        self.identified = False  # READY/RESUMED seen in this session
        self.dropped_senders = 0
        self.ambient_dir = ambient_dir
        # Bounded per-group display-name cache learned from events
        # (author/mentions username + member_nickname). Some events
        # carry only the member_openid; the cache lets later lines
        # still show who is who. Names only, never credentials.
        self.member_names_path = member_names_path
        self._member_names = {}
        self._load_member_names()
        # Immediate ack ("收到啦，本鲸去干活了") written to the outbox
        # at dispatch time, so the sender sees work has started
        # before the worker finishes generating (user request
        # 2026-12-18; reverses the earlier no-ack choice). Coalesced
        # per scene so rapid-fire messages do not spam acks.
        self.ack_outbox_dir = ack_outbox_dir
        self._last_ack_at = {}
        self._ack_count = 0

    def _beat(self):
        if self.liveness is not None:
            self.liveness.beat("gateway")

    def _load_session(self):
        if not self.session_state_path:
            return
        try:
            with open(self.session_state_path, encoding="utf-8") as f:
                st = json.load(f)
            sid = st.get("session_id")
            seq = st.get("seq")
            saved = float(st.get("saved_at") or 0)
            # Stale sessions cannot resume anyway; drop day-old ones.
            if isinstance(sid, str) and sid and \
                    isinstance(seq, int) and seq >= 0 and \
                    self.clock() - saved < 86400:
                self.session_id = sid
                self.seq = seq
                # Dedupe ids persist too: a Resume replay after a
                # restart must not re-enqueue (and re-reply to) a
                # message the previous process already handled.
                seen = st.get("seen_msg_ids")
                if isinstance(seen, list):
                    self._recent_msg_ids = [
                        s for s in seen if isinstance(s, str)][-512:]
        except Exception:
            pass  # missing/corrupt state = fresh identify, as before

    def _save_session(self):
        if not self.session_state_path or not self.session_id:
            return
        try:
            rc.atomic_write_json(self.session_state_path, {
                "session_id": self.session_id,
                "seq": self.seq if isinstance(self.seq, int) else 0,
                "saved_at": self.clock(),
                "seen_msg_ids": list(self._recent_msg_ids)[-512:],
            })
        except Exception:
            pass  # persistence is best-effort; in-memory resume works

    def _clear_session(self):
        self.session_id = None
        self.seq = None
        if self.session_state_path:
            try:
                os.remove(self.session_state_path)
            except OSError:
                pass

    # -- member display-name cache --------------------------------------

    def _load_member_names(self):
        if not self.member_names_path:
            return
        try:
            with open(self.member_names_path, encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            return
        if not isinstance(data, dict):
            return
        for gid, members in data.items():
            if not isinstance(members, dict):
                continue
            clean = {}
            for mid, names in members.items():
                kept = _names_from(names)
                if kept:
                    kept["updated_at"] = float(
                        (names or {}).get("updated_at") or 0)
                    clean[str(mid)] = kept
            if clean:
                self._member_names[str(gid)] = clean

    def _save_member_names(self):
        if not self.member_names_path:
            return
        try:
            rc.atomic_write_json(self.member_names_path, self._member_names)
        except Exception:
            pass  # best-effort; the in-memory cache still works

    def _remember_member(self, group_openid, member_openid, names):
        if not group_openid or not member_openid or not names:
            return
        gid, mid = str(group_openid), str(member_openid)
        members = self._member_names.setdefault(gid, {})
        merged = dict(members.get(mid) or {})
        changed = False
        for k in ("username", "member_nickname"):
            if names.get(k) and merged.get(k) != names[k]:
                merged[k] = names[k]
                changed = True
        if not changed:
            return
        merged["display_name"] = (merged.get("member_nickname")
                                  or merged.get("username"))
        merged["updated_at"] = self.clock()
        members[mid] = merged
        # Bound the cache: oldest members (and groups) fall out first.
        if len(members) > 500:
            for old in sorted(members,
                              key=lambda k: members[k].get("updated_at", 0)
                              )[:len(members) - 500]:
                del members[old]
        if len(self._member_names) > 50:
            def group_age(g):
                return max((v.get("updated_at", 0)
                            for v in self._member_names[g].values()),
                           default=0)
            for old in sorted(self._member_names, key=group_age
                              )[:len(self._member_names) - 50]:
                del self._member_names[old]
        self._save_member_names()

    def _lookup_member(self, group_openid, member_openid):
        if not group_openid or not member_openid:
            return {}
        return dict((self._member_names.get(str(group_openid)) or {})
                    .get(str(member_openid)) or {})

    def _learn_and_enrich_names(self, d):
        """Learn display names from this group event and fill any
        missing ones from the cache, mutating author/mentions in
        place so ambient lines and bursts both see the names."""
        gid = d.get("group_openid")
        if not gid:
            return
        author = d.get("author")
        if isinstance(author, dict):
            mid = author.get("member_openid") or author.get("id")
            names = _names_from(author)
            if names:
                self._remember_member(gid, mid, names)
            elif mid:
                cached = self._lookup_member(gid, mid)
                for k in ("username", "member_nickname"):
                    if cached.get(k):
                        author[k] = cached[k]
        for m in d.get("mentions") or []:
            if not isinstance(m, dict):
                continue
            mid = m.get("id") or m.get("member_openid") or m.get("openid")
            if not mid:
                continue
            names = _names_from(m)
            if names:
                self._remember_member(gid, mid, names)
            else:
                cached = self._lookup_member(gid, mid)
                for k in ("username", "member_nickname"):
                    if cached.get(k):
                        m[k] = cached[k]

    # -- frame handling -------------------------------------------------

    def handle_frame(self, frame):
        """Process one decoded gateway frame. Returns an action:
        'hello' | 'identified' | 'dispatch' | 'heartbeat_ack' |
        'reconnect' | 'invalid_session' | 'ignored'.

        The dispatch seq is recorded only AFTER the frame was handled:
        if enqueue raises, the session drops with the previous seq and
        the Resume replays this event instead of skipping it."""
        op = frame.get("op")
        if op == 10:  # Hello
            self.heartbeat_interval = (
                (frame.get("d") or {}).get("heartbeat_interval", 45000)
                / 1000.0)
            return "hello"
        if op == 11:
            self._heartbeat_acked = True
            return "heartbeat_ack"
        if op == 7:
            return "reconnect"
        if op == 9:
            return "invalid_session"
        if op == 0:  # Dispatch
            t = frame.get("t")
            d = frame.get("d") or {}
            if t == "READY":
                self.session_id = d.get("session_id")
                self.identified = True
                result = "identified"
            elif t == "RESUMED":
                self.identified = True
                result = "identified"
            else:
                result = self._dispatch_message(t, d)
            if frame.get("s") is not None:
                self.seq = frame["s"]
            # Persist after handling: a crash before this save makes
            # Resume replay the event (dedupe by msg_id covers it).
            self._save_session()
            return result
        return "ignored"

    def _seen(self, msg_id):
        if not msg_id:
            return False
        if msg_id in self._recent_msg_ids:
            return True
        self._recent_msg_ids.append(msg_id)
        del self._recent_msg_ids[:-512]
        return False

    def _record_ambient(self, d):
        """Full-message mode, bot not @-mentioned: append the line to
        the group's scene record as context; never wakes the worker,
        never downloads media. Returns True when recorded."""
        if not self.ambient_dir:
            return False
        gid = d.get("group_openid")
        if not gid:
            return False
        author = d.get("author") or {}
        member = (author.get("member_openid") or author.get("id") or "?")
        label = "机器人" if author.get("bot") else "群成员"
        display = _names_from(author).get("display_name")
        who = f"{display}|{member}" if display else str(member)
        text = (d.get("content") or "").strip()
        for m in d.get("mentions") or []:
            if isinstance(m, dict):
                mid = m.get("id") or m.get("member_openid") or m.get("openid")
                if mid:
                    for tok in (f"<@{mid}>", f"<@!{mid}>",
                                f'<qqbot-at-user id="{mid}" />',
                                f'<qqbot-at-user id="{mid}"/>'):
                        text = text.replace(
                            tok, _mention_label(mid, _names_from(m)))
        parts = [text] if text else []
        quote = _parse_quote(d)
        if quote:
            qtext = quote.get("quoted_text") or ""
            qkinds = [f"[{a['kind']}]"
                      for a in quote.get("quoted_attachments") or []]
            qlabel = " ".join(x for x in [qtext, *qkinds] if x)
            parts.insert(0, f"[引用：{qlabel}]" if qlabel else "[引用]")
        for att in d.get("attachments") or []:
            if not isinstance(att, dict):
                continue
            kind = _attachment_kind(att.get("content_type"),
                                    att.get("filename") or "")
            asr = (att.get("asr_refer_text") or "").strip()
            parts.append(f"[语音转写] {asr}" if asr else f"[{kind}]")
        if not parts:
            return False
        ts = (d.get("timestamp") or rc.now_iso())[:19].replace("T", " ")
        path = os.path.join(self.ambient_dir,
                            f"group_{rc.sanitize_key(str(gid))}.md")
        os.makedirs(self.ambient_dir, exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"[{ts}] {label}({who})：{' '.join(parts)}\n")
        if os.path.getsize(path) > 256 * 1024:
            with open(path, encoding="utf-8") as f:
                lines = f.readlines()
            with open(path, "w", encoding="utf-8") as f:
                f.writelines(lines[-300:])
        return True

    def _dispatch_message(self, t, d):
        if t not in ("GROUP_AT_MESSAGE_CREATE", "C2C_MESSAGE_CREATE",
                     "GROUP_MESSAGE_CREATE"):
            return "ignored"
        if self._seen(d.get("id")):
            return "ignored"
        if os.environ.get("QQ_LOG_EVENT_SHAPE", "1") == "1":
            # Field discovery for quote/reference support: keys
            # only, never values (see _event_shape). Logged here,
            # before the ambient branch, so unmentioned group
            # messages are covered too — a quoted message that
            # does not @ the bot must still leave a sample.
            self.log(f"QQ_FRONT: event shape {t} {_event_shape(d)}")
        if t in ("GROUP_AT_MESSAGE_CREATE", "GROUP_MESSAGE_CREATE"):
            self._learn_and_enrich_names(d)
        if t == "GROUP_MESSAGE_CREATE":
            mentioned = any(isinstance(m, dict) and m.get("is_you") is True
                            for m in (d.get("mentions") or []))
            if not mentioned:
                return "ambient" if self._record_ambient(d) else "ignored"
        if self.allowed_openids:
            author = d.get("author") or {}
            sender = (author.get("member_openid") or author.get("user_openid")
                      or author.get("id"))
            if sender not in self.allowed_openids:
                self.dropped_senders += 1
                self.log("QQ_FRONT: dropped a message from a sender not in "
                         f"QQ_ALLOWED_OPENIDS (sender {sender}, "
                         f"total {self.dropped_senders})")
                return "ignored"
        self._pending_media_jobs = []
        if self._media_async:
            burst = parse_message_event(
                t, d, media_dir=self.media_dir,
                defer_media=self._register_media_job)
        else:
            burst = parse_message_event(t, d,
                                        fetch_media=self.fetch_media,
                                        media_dir=self.media_dir)
        if burst is None:
            return "ignored"
        self.enqueue(burst)  # raises -> seq not advanced -> replay
        if self._pending_media_jobs:
            self._start_media_jobs(
                self._pending_media_jobs,
                burst.get("idempotency_key", ""))
            self._pending_media_jobs = []
        self._maybe_send_ack(burst)
        return "dispatch"

    # --- async media jobs (see _media_async) ---

    def _register_media_job(self, url, dest):
        """parse-time defer hook: record a download for after the
        enqueue; returns the entry status for the burst."""
        if os.path.exists(dest):
            return "ready"
        # A stale error marker from an earlier attempt must not
        # fail this retry in the worker's eyes; clear it now,
        # before the burst becomes visible.
        try:
            os.remove(dest + ".error")
        except OSError:
            pass
        self._pending_media_jobs.append((url, dest))
        return "pending"

    def _start_media_jobs(self, jobs, burst_key=""):
        for url, dest in jobs:
            if os.path.exists(dest):
                continue
            with self._media_jobs_lock:
                if dest in self._media_jobs:
                    continue
                t = threading.Thread(
                    target=self._media_job, args=(url, dest, burst_key),
                    daemon=True)
                self._media_jobs[dest] = t
            t.start()

    @staticmethod
    def _write_media_marker(marker_path, text):
        tmp = marker_path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(text)
            os.replace(tmp, marker_path)
        except OSError:
            pass

    def _media_job(self, url, dest, burst_key=""):
        started = time.time()
        timings = {}
        try:
            with self._media_sem:
                download_attachment(url, dest, timings=timings)
            self._write_media_marker(dest + ".done", rc.now_iso())
            seg = ""
            if timings:
                seg = (f" pc_dl={timings.get('pc_download_secs')} "
                       f"pc_copy={timings.get('pc_copyback_secs')} "
                       f"chunks={timings.get('pc_chunks')} "
                       f"size={timings.get('pc_size')}")
            self.log(f"QQ_FRONT: media job done dest={os.path.basename(dest)} "
                     f"secs={time.time() - started:.1f}{seg} key={burst_key}")
        except Exception as e:  # noqa: BLE001 - marker carries it
            self._write_media_marker(
                dest + ".error", f"download failed: {str(e)[:200]}")
            self.log(f"QQ_FRONT: media job failed dest={os.path.basename(dest)} "
                     f"secs={time.time() - started:.1f} err={str(e)[:120]}")
        finally:
            with self._media_jobs_lock:
                self._media_jobs.pop(dest, None)

    def resume_pending_media(self):
        """Restart downloads for bursts enqueued before a front
        restart (their job threads died with the process)."""
        if not self._media_async:
            return 0
        started = 0
        for directory in self.media_resume_dirs:
            try:
                names = os.listdir(directory)
            except OSError:
                continue
            for name in names:
                if not name.endswith(".json"):
                    continue
                try:
                    with open(os.path.join(directory, name),
                              encoding="utf-8") as f:
                        burst = json.load(f)
                except (OSError, ValueError):
                    continue
                jobs = []
                for item in burst.get("media") or []:
                    if not isinstance(item, dict):
                        continue
                    url, dest = item.get("url"), item.get("path")
                    if not url or not dest or item.get("error"):
                        continue
                    if os.path.exists(dest) or \
                            os.path.exists(dest + ".error"):
                        continue
                    jobs.append((url, dest))
                if jobs:
                    self._start_media_jobs(
                        jobs, burst.get("idempotency_key", ""))
                    started += len(jobs)
        if started:
            self.log(f"QQ_FRONT: resumed {started} pending media "
                     f"download(s) after restart")
        return started

    _ACK_TEXTS = ("收到啦 🐳", "收到收到 🐳", "听见啦 🐳")
    _ACK_TASK_HINTS = ("画", "图", "视频", "动画", "查", "搜", "下载",
                       "生成", "翻译", "总结", "帮我", "做个", "写个",
                       "找一下", "看看", "分析", "整理", "制作")

    def _ack_mode(self):
        mode = os.environ.get("QQ_ACK_MODE")
        if mode is None:
            # State-file fallback so the mode can flip without a
            # front restart (env is fixed at process start).
            try:
                with open(os.path.expanduser(
                        "~/.qq-relay-data/state/qq-ack-mode"),
                        encoding="utf-8") as f:
                    mode = f.read().strip()
            except OSError:
                mode = "all"
        return mode

    def _ack_wanted(self, burst):
        """QQ_ACK_MODE=all (default): ack every dispatched burst.
        smart: ack only when the burst looks like a task (media
        attached/quoted, or task keywords); plain chat never gets
        an ack, warm or cold. worker: the front never acks
        immediately — the worker acks itself right before slow
        work (qq-relay-ack.py), and the front only schedules a
        60 s fallback ack for a burst still unanswered then."""
        mode = self._ack_mode()
        if mode == "worker":
            return False
        if mode != "smart":
            return True
        if burst.get("media"):
            return True
        text = " ".join(burst.get("texts") or [])
        return any(h in text for h in self._ACK_TASK_HINTS)

    def _schedule_fallback_ack(self, burst):
        delay = float(os.environ.get("QQ_ACK_FALLBACK_SECS", "60"))
        timer = threading.Timer(delay, self._fallback_ack, args=(burst,))
        timer.daemon = True
        timer.start()

    def _fallback_ack(self, burst):
        """Worker-mode safety net: ack a burst that is still
        unanswered QQ_ACK_FALLBACK_SECS after dispatch (worker
        forgot to ack, or generation is simply slow). Skips when
        an ack or the real reply already settled."""
        try:
            if not self.ack_outbox_dir or \
                    os.environ.get("QQ_ACK", "1") == "0":
                return
            key = burst.get("idempotency_key", "")
            ack_name = rc.burst_filename("qq", f"{key}-ack")
            reply_name = rc.burst_filename("qq", key)
            for sub in ("", "sent", "failed"):
                base = os.path.join(self.ack_outbox_dir, sub)
                if os.path.exists(os.path.join(base, ack_name)):
                    return
                if sub == "sent" and \
                        os.path.exists(os.path.join(base, reply_name)):
                    return
            self._write_ack(burst)
        except Exception as e:
            self.log(f"QQ_FRONT: fallback ack failed (non-fatal): {e}")

    def _write_ack(self, burst):
        """Write one ack reply to the outbox (scene-coalesced)."""
        reply = burst.get("reply") or {}
        scene = (f"group:{reply.get('group_openid')}"
                 if reply.get("target") == "group"
                 else f"user:{reply.get('user_openid')}")
        cooldown = float(os.environ.get("QQ_ACK_COOLDOWN_SECS", "20"))
        now = self.clock()
        if now - self._last_ack_at.get(scene, 0.0) < cooldown:
            return False
        text = self._ACK_TEXTS[self._ack_count % len(self._ACK_TEXTS)]
        sender_id = (burst.get("sender") or {}).get("id")
        if reply.get("target") == "group" and sender_id and \
                re.fullmatch(r"[A-Za-z0-9_-]{1,128}", str(sender_id)):
            bubble = {"type": "markdown",
                      "text": f'<qqbot-at-user id="{sender_id}" /> '
                              f"{text}"}
        else:
            bubble = {"type": "text", "text": text}
        ack = {"version": rc.FORMAT_VERSION, "channel": "qq",
               "idempotency_key":
                   f"{burst.get('idempotency_key', '')}-ack",
               "reply": reply, "bubbles": [bubble],
               "created_at": rc.now_iso()}
        raw = burst.get("enqueued_at")
        if raw:
            try:
                from datetime import datetime
                ack["in_reply_to_enqueued_ts"] = \
                    datetime.fromisoformat(raw).timestamp()
            except ValueError:
                pass
        rc.validate_outbox(ack)
        name = rc.burst_filename("qq", ack["idempotency_key"])
        rc.atomic_write_json(os.path.join(self.ack_outbox_dir, name), ack)
        self._last_ack_at[scene] = now
        self._ack_count += 1
        return True

    def _maybe_send_ack(self, burst):
        """Write an immediate ack reply to the outbox so the sender
        sees work has started while the worker is still generating.
        Best-effort: any failure is logged and never blocks dispatch.
        In worker mode the front only schedules the 60 s fallback."""
        try:
            if not self.ack_outbox_dir or \
                    os.environ.get("QQ_ACK", "1") == "0":
                return
            if self._ack_mode() == "worker":
                self._schedule_fallback_ack(burst)
                return
            if not self._ack_wanted(burst):
                return
            self._write_ack(burst)
        except Exception as e:
            self.log(f"QQ_FRONT: ack failed (non-fatal): {e}")

    def identify_payload(self, token, resume=False):
        if resume and self.session_id:
            return {"op": 6, "d": {"token": f"QQBot {token}",
                                    "session_id": self.session_id,
                                    "seq": self.seq}}
        return {"op": 2, "d": {"token": f"QQBot {token}",
                               "intents": INTENTS_GROUP_C2C,
                               "shard": [0, 1],
                               "properties": {"$os": "linux",
                                              "$browser": "muse-front",
                                              "$device": "muse-front"}}}

    def maybe_heartbeat(self, ws, now=None):
        """Send op1 if due. Raises ConnectionError when the previous
        heartbeat was never ACKed (zombie connection -> reconnect)."""
        now = self.clock() if now is None else now
        if now - self._last_heartbeat >= self.heartbeat_interval:
            if not self._heartbeat_acked:
                raise ConnectionError(
                    "gateway: previous heartbeat not acknowledged")
            ws.send_text(json.dumps({"op": 1, "d": self.seq}))
            self._last_heartbeat = now
            self._heartbeat_acked = False
            return True
        return False

    # -- session loop ---------------------------------------------------

    def run_session(self):
        self.identified = False
        token = self.tokens.get()
        try:
            gw = self.http.get_json(f"{api_base()}/gateway", token=token)
        except HttpError as e:
            if not _maybe_sandbox_fallback(e):
                raise
            gw = self.http.get_json(f"{api_base()}/gateway", token=token)
        url = gw.get("url")
        if not url:
            raise RuntimeError("gateway endpoint returned no url")
        ws = self.ws_factory(url)
        try:
            hello = json.loads(ws.recv_text())
            if self.handle_frame(hello) != "hello":
                raise RuntimeError("gateway: expected Hello frame")
            resuming = bool(self.session_id)
            ws.send_text(json.dumps(
                self.identify_payload(token, resume=resuming)))
            self._last_heartbeat = self.clock()
            self._heartbeat_acked = True
            while True:
                self._beat()
                self.maybe_heartbeat(ws)
                # Wake up no later than the next heartbeat is due: the
                # old loop blocked in recv past the socket timeout on an
                # idle connection, so no heartbeat was ever sent and
                # every session died after ~40 s.
                wait = (self._last_heartbeat + self.heartbeat_interval
                        - self.clock())
                raw = ws.recv_text(timeout=max(wait, 0.05))
                if raw is None:
                    continue
                was_identified = self.identified
                action = self.handle_frame(json.loads(raw))
                if action == "identified" and not was_identified:
                    self.log("QQ_FRONT: gateway session "
                             f"{'resumed' if resuming else 'ready'}")
                if action == "reconnect":
                    return "resume"
                if action == "invalid_session":
                    # d=True means resumable per platform docs; treat
                    # any op9 as drop-session (conservative, VERIFY).
                    self._clear_session()
                    return "identify"
        finally:
            ws.close()

    def run(self, max_sessions=None):
        backoff = 1
        sessions = 0
        while max_sessions is None or sessions < max_sessions:
            sessions += 1
            self._beat()
            try:
                mode = self.run_session()
                backoff = 1
                self.log(f"QQ_FRONT: gateway asked to reconnect ({mode})")
                if mode == "identify":
                    self.sleep(1)
            except Exception as e:
                if self.identified:
                    # The session was healthy until now: a fresh drop,
                    # not a persistent failure — reconnect quickly.
                    backoff = 1
                self.log(f"QQ_FRONT: session dropped ({type(e).__name__}: "
                         f"{str(e)[:160]}); reconnecting in {backoff}s")
                if not isinstance(e, (OSError, HttpError)):
                    traceback.print_exc()
                self._beat()  # a backoff sleep is progress, not a hang
                self.sleep(backoff)
                backoff = min(backoff * 2, 60)


# --------------------------------------------------------------------------
# Outbox side: passive replies via the OpenAPI
# --------------------------------------------------------------------------


class SeqLedger:
    """Persistent passive-reply bookkeeping per msg_id: the next
    msg_seq and how many replies were already attempted.

    The platform dedupes on (msg_id, msg_seq), so a seq must never be
    reused for a DIFFERENT message — the old in-memory counter
    restarted at 1 after every front restart. A seq is reserved (and
    written to disk) BEFORE the send; a failed send keeps it consumed
    (no reuse, no guessing whether it was delivered). path=None keeps
    the ledger in memory (tests)."""

    def __init__(self, path=None, clock=time.time, keep_secs=3 * 3600):
        self.path = path
        self.clock = clock
        self.keep_secs = keep_secs
        self._lock = threading.Lock()
        self._msgs = self._load() if path else {}

    def _load(self):
        try:
            data = rc.load_json(self.path)
        except FileNotFoundError:
            return {}
        except Exception as e:
            # Worst case of starting empty: a reused seq is REJECTED by
            # the platform (duplicate msg_seq) — never a double message.
            log(f"QQ_FRONT: seq ledger unreadable ({type(e).__name__}); "
                "starting empty")
            return {}
        msgs = data.get("msgs") if isinstance(data, dict) else None
        return msgs if isinstance(msgs, dict) else {}

    def used(self, msg_id):
        with self._lock:
            return int((self._msgs.get(str(msg_id)) or {}).get("used", 0))

    def reserve(self, msg_id):
        """Return the msg_seq to use for one more reply to msg_id."""
        with self._lock:
            now = self.clock()
            key = str(msg_id)
            ent = self._msgs.get(key) or {}
            seq = int(ent.get("next", 1))
            self._msgs[key] = {"next": seq + 1,
                               "used": int(ent.get("used", 0)) + 1,
                               "ts": now}
            cutoff = now - self.keep_secs
            for k in [k for k, v in self._msgs.items()
                      if float((v or {}).get("ts", 0)) < cutoff]:
                del self._msgs[k]
            if self.path:
                rc.atomic_write_json(self.path,
                                     {"version": 1, "msgs": self._msgs})
            return seq


class PartialSendError(RuntimeError):
    """A send failed after `sent` messages of the reply went out."""

    def __init__(self, msg, sent, total):
        super().__init__(msg)
        self.sent = sent
        self.total = total


def split_text(text, limit):
    """Split text into chunks of at most `limit` chars, preferring
    paragraph, then line, then sentence boundaries."""
    text = (text or "").strip()
    out = []
    while len(text) > limit:
        half = limit // 2
        cut = text.rfind("\n\n", 0, limit + 1)
        if cut < half:
            cut = text.rfind("\n", 0, limit + 1)
        if cut < half:
            cut = max(text.rfind(p, 0, limit) for p in "。！？；.!?;")
            cut = cut + 1 if cut >= half else -1
        if cut < half:
            cut = limit
        head = text[:cut].rstrip()
        if head:
            out.append(head)
        text = text[cut:].lstrip()
    if text:
        out.append(text)
    return out


def plan_messages(bubbles, chunk_chars=TEXT_CHUNK_CHARS):
    """Turn outbox bubbles into the list of platform messages to send.
    Each op: {"kind": "text"|"markdown", "text"} or
    {"kind": "media", "media_type", "path"}."""
    ops = []
    for b in bubbles:
        t = b.get("type")
        if t in ("text", "markdown"):
            for part in split_text(b.get("text"), chunk_chars):
                ops.append({"kind": t, "text": part})
        elif t in MEDIA_FILE_TYPES:
            ops.append({"kind": "media", "media_type": t,
                        "path": b.get("path")})
        else:
            raise ValueError(f"unsupported bubble type for QQ: {t!r}")
    return ops


def merge_text_ops(ops, chunk_chars=TEXT_CHUNK_CHARS):
    """Merge adjacent same-kind text ops while they fit one message —
    used only when a reply would exceed the per-msg_id reply budget."""
    out = []
    for op in ops:
        prev = out[-1] if out else None
        if prev and op["kind"] in ("text", "markdown") and \
                prev["kind"] == op["kind"] and \
                len(prev["text"]) + 2 + len(op["text"]) <= chunk_chars:
            out[-1] = {"kind": op["kind"],
                       "text": prev["text"] + "\n\n" + op["text"]}
        else:
            out.append(dict(op))
    return out


def resolve_upload_path(path, roots=None, max_bytes=None):
    """Validate an outbound media path: a regular file under one of the
    allowed roots (symlinks resolved first), non-empty, size-capped.
    Returns the real path; raises ValueError otherwise."""
    roots = UPLOAD_ROOTS if roots is None else roots
    max_bytes = UPLOAD_MAX_BYTES if max_bytes is None else max_bytes
    if not path:
        raise ValueError("media bubble has no path")
    real = os.path.realpath(path)
    if not any(real.startswith(os.path.realpath(r) + os.sep) for r in roots):
        raise ValueError(
            f"media path {path!r} is outside the allowed upload dirs "
            "(push it with send_reply.py, which stores it in outbox-media/)")
    try:
        st = os.stat(real)
    except FileNotFoundError:
        raise ValueError(f"media file not found on the front server: {path!r}")
    if not stat.S_ISREG(st.st_mode):
        raise ValueError(f"media path is not a regular file: {path!r}")
    if st.st_size == 0:
        raise ValueError(f"media file is empty: {path!r}")
    if st.st_size > max_bytes:
        raise ValueError(f"media file is {st.st_size} bytes, over the "
                         f"{max_bytes}-byte upload limit")
    return real


def _sniff_image(data):
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return "png"
    if data[:3] == b"\xff\xd8\xff":
        return "jpg"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return "gif"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp"
    return None


def _webp_to_png(data, path=""):
    import io
    try:
        from PIL import Image
    except ImportError:
        raise ValueError("QQ does not accept webp images and Pillow "
                         "is unavailable to convert; convert to "
                         "png/jpg first")
    try:
        im = Image.open(io.BytesIO(data))
        im.load()
        if im.mode not in ("RGB", "RGBA"):
            im = im.convert("RGBA" if "A" in im.getbands() else "RGB")
        out = io.BytesIO()
        im.save(out, format="PNG")
        return out.getvalue()
    except Exception as e:
        raise ValueError(f"webp image {path!r} could not be converted "
                         f"to png: {e}")


class SendProgress:
    """Per-outbox-file send progress, persisted next to the claim.

    Written BEFORE each bubble's API call (pinning its msg_seq) and
    after it succeeds. If the front dies mid-send (VM replacement),
    the next process requeues the claim and resumes: done bubbles
    are skipped, an attempted-but-unconfirmed passive bubble is
    reposted with its pinned msg_seq (the platform dedupes on
    (msg_id, msg_seq), so this cannot double-deliver), and an
    attempted active bubble is treated as sent (no dedupe key).
    """

    def __init__(self, path):
        self.path = path
        self.data = {"ops": [], "recoveries": 0}
        try:
            with open(path, encoding="utf-8") as f:
                loaded = json.load(f)
            if isinstance(loaded, dict) and isinstance(
                    loaded.get("ops"), list):
                self.data = loaded
        except Exception:
            pass

    def _save(self):
        try:
            rc.atomic_write_json(self.path, self.data)
        except Exception:
            pass  # progress is best-effort; loss degrades to old path

    def op(self, index):
        ops = self.data["ops"]
        while len(ops) <= index:
            ops.append({"seq": None, "attempted": False, "done": False})
        return ops[index]

    def pin(self, index, seq):
        st = self.op(index)
        st["seq"] = seq
        st["attempted"] = True
        self._save()

    def mark_attempted(self, index):
        self.op(index)["attempted"] = True
        self._save()

    def mark_done(self, index):
        st = self.op(index)
        st["attempted"] = True
        st["done"] = True
        self._save()

    def bump_recoveries(self):
        self.data["recoveries"] = int(self.data.get("recoveries") or 0) + 1
        self._save()
        return self.data["recoveries"]


class QQSender:
    """Sends one outbox reply as passive replies (msg_id + msg_seq).

    Rules (unchanged in spirit since the skeleton):
      - retries are narrow: one token refresh on HTTP 401, plus —
        for dedupe-safe bodies only — connection-drop retries
        every CONN_RETRY_INTERVAL_SECS up to CONN_RETRY_MAX times
        (owner decision 2026-12-17; same body, platform dedupes);
      - an expired passive window is a terminal failure, never
        upgraded to a proactive message;
      - NEW: per-scene windows (C2C 60 min / group 5 min), a per-msg_id
        reply budget checked BEFORE anything is sent, persistent
        msg_seq (SeqLedger), long-text splitting, media upload
        (/files + msg_type 7) with every upload done before the first
        message, optional native markdown (msg_type 2)."""

    def __init__(self, http, token_mgr, clock=time.time,
                 reply_window_secs=None, ledger=None,
                 c2c_window_secs=REPLY_WINDOW_C2C_SECS,
                 group_window_secs=REPLY_WINDOW_GROUP_SECS,
                 max_replies=MAX_REPLIES_PER_MSG,
                 chunk_chars=TEXT_CHUNK_CHARS,
                 markdown=MARKDOWN_ENABLED, upload_roots=None,
                 conn_retry_max=CONN_RETRY_MAX,
                 conn_retry_interval=CONN_RETRY_INTERVAL_SECS,
                 sleep=time.sleep,
                 log=log):
        self.http = http
        self.tokens = token_mgr
        self.clock = clock
        if reply_window_secs is None and _LEGACY_WINDOW:
            reply_window_secs = float(_LEGACY_WINDOW)
        self.reply_window_secs = reply_window_secs
        self.c2c_window_secs = c2c_window_secs
        self.group_window_secs = group_window_secs
        self.ledger = ledger or SeqLedger(clock=clock)
        self.max_replies = max_replies
        self.chunk_chars = chunk_chars
        self.markdown = markdown
        self.upload_roots = upload_roots
        self.conn_retry_max = conn_retry_max
        self.conn_retry_interval = conn_retry_interval
        self.sleep = sleep
        self.log = log

    # -- helpers ---------------------------------------------------------

    def window_for(self, reply_block):
        if self.reply_window_secs is not None:
            return self.reply_window_secs
        if reply_block.get("target") == "user":
            return self.c2c_window_secs
        return self.group_window_secs

    def check_window(self, reply_block, enqueued_at_ts):
        if enqueued_at_ts is None:
            return
        window = self.window_for(reply_block)
        age = self.clock() - enqueued_at_ts
        if age > window - REPLY_WINDOW_MARGIN_SECS:
            raise RuntimeError(
                f"passive-reply window expired for this msg_id ({age:.0f}s "
                f"old, window {window:.0f}s); not sending (and NOT "
                "upgrading to a proactive message)")

    def _post(self, path, body, retry_safe=None):
        """POST with narrow, non-blind recoveries: sandbox-base
        fallback on an IP-allowlist rejection (once), a token
        refresh on 401 (once), and — for dedupe-safe bodies only —
        fresh-connection retries after a connection-level drop,
        every conn_retry_interval seconds up to conn_retry_max
        times (owner decision 2026-12-17).

        retry_safe defaults to "body carries msg_id": a passive reply
        is deduped by the platform on (msg_id, msg_seq) (the recovery
        path in _send_op already relies on that), so reposting the
        SAME body after a dropped connection cannot double-deliver —
        if an earlier attempt landed, the platform rejects the dupe
        (40054005) and the retry is treated as delivered.
        Proactive bodies have no dedupe key and are never retried.
        Media uploads pass retry_safe=True explicitly: an upload with
        srv_send_msg=false sends nothing, a retry only re-uploads."""
        if retry_safe is None:
            retry_safe = isinstance(body, dict) and "msg_id" in body
        token = self.tokens.get()
        conn_retries = 0
        auth_retried = False
        while True:
            try:
                return self.http.post_json(api_base() + path, body,
                                           token=token)
            except HttpError as e:
                if _maybe_sandbox_fallback(e):
                    continue
                if conn_retries and DEDUPE_CODE in str(e):
                    # A retry was deduped: an earlier attempt reached
                    # the platform and only its response died with
                    # the connection. Delivered — do not resend (a
                    # plain-text fallback here would double-post).
                    self.log("QQ_FRONT: conn-retry hit platform dedupe "
                             "(40054005); first attempt landed, "
                             "treating as delivered")
                    return {"deduped": True}
                if e.conn_error and retry_safe and \
                        conn_retries < self.conn_retry_max:
                    conn_retries += 1
                    self.log("QQ_FRONT: connection dropped mid-send; "
                             f"retry {conn_retries}/"
                             f"{self.conn_retry_max} in "
                             f"{self.conn_retry_interval:g}s on a "
                             "fresh connection (same body; platform "
                             "dedupes on msg_id/msg_seq)")
                    self.sleep(self.conn_retry_interval)
                    continue
                # Only a 401 is auth-retried: the platform rejected
                # the request before acting on it, so one token
                # refresh + one resend of the SAME body is an auth
                # recovery, not a blind retry. Anything else (5xx,
                # timeout, non-retry-safe network failure, or a
                # connection drop after conn_retry_max retries) may
                # have been delivered — it fails terminally into
                # outbox/failed/.
                if e.status != 401 or auth_retried:
                    raise
                auth_retried = True
                self.tokens.invalidate()
                token = self.tokens.get()

    def _upload(self, reply_block, op):
        real = resolve_upload_path(op["path"], self.upload_roots)
        with open(real, "rb") as f:
            data = f.read()
        if op["media_type"] == "image":
            fmt = _sniff_image(data)
            if fmt == "webp":
                # QQ rejects webp; image generators emit it by
                # default, so transcode to PNG here instead of
                # failing the whole reply (2026-12-17 incident).
                data = _webp_to_png(data, op["path"])
                fmt = "png"
            if fmt is None:
                raise ValueError(f"{op['path']!r} is not a png/jpg/gif image")
        files_path = reply_block["api_path"].rsplit("/", 1)[0] + "/files"
        body = {"file_type": MEDIA_FILE_TYPES[op["media_type"]],
                "file_data": base64.b64encode(data).decode("ascii"),
                "srv_send_msg": False}
        resp = self._post(files_path, body, retry_safe=True) or {}
        file_info = resp.get("file_info")
        if not file_info:
            raise RuntimeError(
                f"media upload returned no file_info: {str(resp)[:200]}")
        return file_info

    def _send_op(self, reply_block, op, progress=None, index=0):
        msg_id = reply_block["msg_id"]
        api_path = reply_block["api_path"]

        def text_body(text, seq):
            return {"content": text, "msg_type": 0,
                    "msg_id": msg_id, "msg_seq": seq}

        st = progress.op(index) if progress else None
        if st and st.get("done"):
            return {"skipped": True}
        recovering = bool(st and st.get("attempted"))
        seq = st.get("seq") if st else None
        if not isinstance(seq, int):
            seq = self.ledger.reserve(msg_id)
            if progress:
                progress.pin(index, seq)
        elif progress:
            progress.mark_attempted(index)

        def post(body):
            try:
                return self._post(api_path, body)
            except HttpError as e:
                if recovering:
                    # A previous process already attempted this exact
                    # (msg_id, msg_seq): the platform dedupes on that
                    # pair, so a rejection here means the original
                    # attempt landed. Treat as delivered.
                    self.log("QQ_FRONT: recovery repost rejected; "
                             "treating pinned msg_seq as delivered")
                    return {"recovered": True}
                if DEDUPE_CODE in str(e) and \
                        isinstance(body.get("msg_seq"), int):
                    # First-attempt dedupe = msg_seq collision (e.g.
                    # ledger reset): nothing of ours was delivered
                    # under this seq, so repost once with a fresh
                    # one. (Post-conn-retry dedupe never reaches
                    # here: _post already treated it as delivered.)
                    new_seq = self.ledger.reserve(msg_id)
                    if progress:
                        progress.pin(index, new_seq)
                    self.log("QQ_FRONT: platform dedupe (40054005) on "
                             "first attempt; reposting once with "
                             f"fresh msg_seq {new_seq}")
                    return self._post(api_path,
                                      {**body, "msg_seq": new_seq})
                raise

        if op["kind"] == "media":
            # msg_type 7: content must be at least one space (documented
            # platform quirk).
            result = post({
                "msg_type": 7, "content": " ",
                "media": {"file_info": op["file_info"]},
                "msg_id": msg_id, "msg_seq": seq})
        elif op["kind"] == "markdown" and self.markdown:
            try:
                result = post({
                    "msg_type": 2, "markdown": {"content": op["text"]},
                    "msg_id": msg_id, "msg_seq": seq})
            except HttpError as e:
                # A 4xx is a definite rejection (nothing was delivered),
                # typically "markdown not permitted": resend once as
                # plain text, if the reply budget still allows it.
                if e.status is None or e.status >= 500 or \
                        self.ledger.used(msg_id) >= self.max_replies:
                    raise
                self.log(f"QQ_FRONT: markdown rejected (HTTP {e.status}: "
                         f"{e}); sending as plain text")
                seq = self.ledger.reserve(msg_id)
                if progress:
                    progress.pin(index, seq)
                result = post(text_body(op["text"], seq))
        else:
            result = post(text_body(op["text"], seq))
        if progress:
            progress.mark_done(index)
        return result

    # -- public API ------------------------------------------------------

    def send_active(self, reply, progress=None):
        """Proactive message (no msg_id): platform quota is generous
        (1000/day per user or group; group requires the owner to have
        enabled bot speech in group settings; C2C fails if the user
        disabled proactive messages). Same no-retry discipline and
        upload-first rule as passive replies."""
        rb = reply["reply"]
        api_path = rb["api_path"]
        ops = plan_messages(reply["bubbles"], self.chunk_chars)
        uploads = 0
        for i, op in enumerate(ops):
            if progress and progress.op(i).get("done"):
                continue
            if op["kind"] == "media":
                op["file_info"] = self._upload(rb, op)
                uploads += 1
        sent = 0
        for i, op in enumerate(ops):
            if progress:
                st = progress.op(i)
                if st.get("done"):
                    sent += 1
                    continue
                if st.get("attempted"):
                    # Active messages have no dedupe key: an attempted
                    # bubble may already be delivered; do not repost.
                    self.log("QQ_FRONT: recovery skips attempted active "
                             "bubble (no dedupe key)")
                    progress.mark_done(i)
                    sent += 1
                    continue
                progress.mark_attempted(i)
            try:
                if op["kind"] == "media":
                    self._post(api_path, {
                        "msg_type": 7, "content": " ",
                        "media": {"file_info": op["file_info"]}})
                elif op["kind"] == "markdown" and self.markdown:
                    try:
                        self._post(api_path, {
                            "msg_type": 2,
                            "markdown": {"content": op["text"]}})
                    except HttpError as e:
                        if e.status is None or e.status >= 500:
                            raise
                        self._post(api_path, {"content": op["text"],
                                              "msg_type": 0})
                else:
                    self._post(api_path, {"content": op["text"],
                                          "msg_type": 0})
            except Exception as e:
                if sent == 0:
                    raise
                raise PartialSendError(
                    f"active send failed after {sent}/{len(ops)} "
                    f"messages: {type(e).__name__}: {e}", sent, len(ops))
            if progress:
                progress.mark_done(i)
            sent += 1
        return {"messages_sent": sent, "uploads": uploads,
                "active": True}

    def send_reply(self, reply, progress=None):
        """Send one validated outbox reply. Returns {"messages_sent": n,
        "uploads": m}. Raises before sending anything when the window,
        budget, or any media upload fails; raises PartialSendError when
        a send fails after some messages already went out."""
        if reply.get("active"):
            return self.send_active(reply, progress=progress)
        rb = reply["reply"]
        msg_id = rb["msg_id"]
        try:
            self.check_window(rb, reply.get("in_reply_to_enqueued_ts"))
        except RuntimeError:
            # Owner policy (2026-12-16): an expired passive window
            # falls back to a proactive message so the reply is not
            # lost. QQ_ACTIVE_FALLBACK=0 restores strict passive-only.
            if os.environ.get("QQ_ACTIVE_FALLBACK", "1") != "1":
                raise
            self.log("QQ_FRONT: passive window expired; falling back "
                     "to proactive message per owner policy")
            return self.send_active(reply, progress=progress)
        ops = plan_messages(reply["bubbles"], self.chunk_chars)
        room = self.max_replies - self.ledger.used(msg_id)
        if progress:
            # Bubbles already done or pinned consume no new budget.
            needed = sum(1 for i in range(len(ops))
                         if not progress.op(i).get("done")
                         and not isinstance(progress.op(i).get("seq"), int))
        else:
            needed = len(ops)
        if needed > room and not progress:
            ops = merge_text_ops(ops, self.chunk_chars)
            needed = len(ops)
        if needed > room:
            raise RuntimeError(
                f"reply needs {needed} messages but only {max(room, 0)} "
                f"passive replies are left for this msg_id (limit "
                f"{self.max_replies}); nothing sent — shorten the reply or "
                "use fewer media bubbles")
        uploads = 0
        for i, op in enumerate(ops):  # every upload first: a bad file sends nothing
            if progress and progress.op(i).get("done"):
                continue
            if op["kind"] == "media":
                op["file_info"] = self._upload(rb, op)
                uploads += 1
        sent = 0
        for i, op in enumerate(ops):
            try:
                self._send_op(rb, op, progress=progress, index=i)
            except Exception as e:
                if sent == 0:
                    raise
                raise PartialSendError(
                    f"failed after {sent}/{len(ops)} messages were sent: "
                    f"{type(e).__name__}: {e}", sent, len(ops))
            sent += 1
        return {"messages_sent": sent, "uploads": uploads}

    def send_bubble(self, reply_block, bubble, key, enqueued_at_ts=None):
        """Single-bubble convenience wrapper around send_reply."""
        return self.send_reply({"reply": reply_block, "bubbles": [bubble],
                                "idempotency_key": key,
                                "in_reply_to_enqueued_ts": enqueued_at_ts})


def _iso_to_ts(raw):
    try:
        from datetime import datetime
        return datetime.fromisoformat(raw).timestamp()
    except (TypeError, ValueError):
        return None


def _remove_quietly(path):
    try:
        os.remove(path)
    except OSError:
        pass


def requeue_stranded_sending(outbox_dir, max_age_secs=300, now=None,
                             max_recoveries=3):
    """Requeue stale '.sending' claims instead of failing them.

    A claim older than max_age_secs at watcher startup belongs to a
    dead process (VM replacement). Its SendProgress sidecar pins the
    msg_seq of every attempted bubble, so resuming the send cannot
    double-deliver a passive reply. Claims recovered more than
    max_recoveries times settle into failed/ (poison-loop guard).
    Returns the paths requeued.
    """
    if now is None:
        now = time.time()
    try:
        names = os.listdir(outbox_dir)
    except OSError:
        return []
    requeued = []
    for name in sorted(names):
        if not name.endswith(".json.sending") or \
                not name.startswith("qq-"):
            continue
        path = os.path.join(outbox_dir, name)
        try:
            age = now - os.path.getmtime(path)
        except OSError:
            continue
        if age < max_age_secs:
            continue
        progress = SendProgress(path + ".progress.json")
        if progress.bump_recoveries() > max_recoveries:
            try:
                rc.finish_claim(
                    path, os.path.join(outbox_dir, "failed"),
                    {"ok": False, "failed_at": rc.now_iso(now),
                     "error": "stranded claim exceeded recovery limit"})
                _remove_quietly(path + ".progress.json")
            except OSError:
                pass
            continue
        dest = path[: -len(".sending")]
        try:
            os.rename(path, dest)
            requeued.append(dest)
            log(f"QQ_FRONT: requeued stranded send {os.path.basename(dest)}"
                f" (recovery {progress.data.get('recoveries')})")
        except OSError:
            continue
    return requeued


def process_outbox_once(outbox_dir, sender, clock=time.time, log=log):
    """Claim/settle discipline: claim by
    rename, send in order, sent/ on success, failed/ on any failure,
    never auto-retry. The result sidecar carries timing for latency
    analysis (tools/qq_latency_report.py)."""
    outcomes = []
    for path in rc.scan_json_dir(outbox_dir):
        try:
            peek = rc.load_json(path)
        except Exception:
            peek = None
        if isinstance(peek, dict) and peek.get("channel") not in (
                None, "qq"):
            # Shared outbox: another front owns this file. Do not
            # claim it and do not settle it as this front's failure.
            continue
        claimed = rc.claim_file(path)
        if claimed is None:
            continue
        name = os.path.basename(path)
        claimed_at = clock()
        try:
            arrived_at = os.path.getmtime(claimed)  # mv keeps write mtime
        except OSError:
            arrived_at = None
        timing = {"arrived_at": arrived_at, "claimed_at": claimed_at}
        enq_ts = created_ts = None
        try:
            reply = rc.validate_outbox(
                peek if peek is not None else rc.load_json(claimed))
            if reply["channel"] != "qq":
                raise ValueError(
                    f"reply channel is {reply['channel']!r}, not 'qq'")
            enq_ts = reply.get("in_reply_to_enqueued_ts")
            created_ts = _iso_to_ts(reply.get("created_at"))
            progress = SendProgress(claimed + ".progress.json")
            summary = sender.send_reply(reply, progress=progress) or {}
            done = clock()
            timing.update(_timing_fields(enq_ts, created_ts, arrived_at,
                                         claimed_at, done))
            rc.finish_claim(claimed, os.path.join(outbox_dir, "sent"),
                            {"ok": True, "sent_at": rc.now_iso(done),
                             "messages_sent": summary.get("messages_sent"),
                             "uploads": summary.get("uploads"),
                             "timing": timing})
            _remove_quietly(claimed + ".progress.json")
            log(f"QQ_FRONT: sent {name} ({summary.get('messages_sent')} msg)"
                + _timing_log(timing))
            outcomes.append((name, True))
        except Exception as e:
            done = clock()
            timing.update(_timing_fields(enq_ts, created_ts, arrived_at,
                                         claimed_at, done))
            result = {"ok": False, "failed_at": rc.now_iso(done),
                      "error": str(e)[:300], "timing": timing}
            if isinstance(e, PartialSendError):
                result["messages_sent_before_failure"] = e.sent
                result["messages_total"] = e.total
            rc.finish_claim(claimed, os.path.join(outbox_dir, "failed"),
                            result)
            _remove_quietly(claimed + ".progress.json")
            log(f"QQ_FRONT: send FAILED {name}: {str(e)[:200]}")
            outcomes.append((name, False))
    return outcomes


def _timing_fields(enq_ts, created_ts, arrived_at, claimed_at, done):
    def d(a, b):
        return round(b - a, 3) if a is not None and b is not None else None
    return {"done_at": done,
            "enqueue_to_reply_created_s": d(enq_ts, created_ts),
            "reply_created_to_arrived_s": d(created_ts, arrived_at),
            "arrived_to_claimed_s": d(arrived_at, claimed_at),
            "send_s": d(claimed_at, done),
            "enqueue_to_sent_s": d(enq_ts, done)}


def _timing_log(t):
    total = t.get("enqueue_to_sent_s")
    if total is None:
        return ""
    parts = [f"enqueue→sent {total:.1f}s"]
    for k, label in (("enqueue_to_reply_created_s", "muse"),
                     ("reply_created_to_arrived_s", "push"),
                     ("arrived_to_claimed_s", "outbox"),
                     ("send_s", "api")):
        if t.get(k) is not None:
            parts.append(f"{label} {t[k]:.1f}s")
    return " [" + ", ".join(parts) + "]"


def prune_old_files(directory, max_age_secs, now=None):
    """Delete regular files older than max_age_secs in one directory
    (non-recursive). Returns the number removed."""
    now = time.time() if now is None else now
    removed = 0
    try:
        names = os.listdir(directory)
    except OSError:
        return 0
    for n in names:
        p = os.path.join(directory, n)
        try:
            st = os.lstat(p)
            if stat.S_ISREG(st.st_mode) and now - st.st_mtime > max_age_secs:
                os.remove(p)
                removed += 1
        except OSError:
            continue
    return removed


def outbox_watcher(outbox_dir, sender, stop_event, poll_secs=None,
                   liveness=None):
    # 0.5 s by default (was 2 s): the outbox holds a handful of files at
    # most, so a scan is ~free and replies leave up to 1.5 s sooner.
    if poll_secs is None:
        poll_secs = float(os.environ.get("QQ_OUTBOX_POLL_SECS", "0.5"))
    if liveness is not None:
        liveness.beat("outbox")
    # Only this channel's stranded claims: the outbox is shared, and a
    # QQ restart must never settle another front's in-flight send.
    requeue_stranded_sending(outbox_dir)
    last_requeue_check = time.time()
    while not stop_event.is_set():
        if liveness is not None:
            liveness.beat("outbox")
        # A claim stranded by a predecessor that died <300 s before
        # this process started ages into eligibility while we run.
        if time.time() - last_requeue_check >= 60:
            last_requeue_check = time.time()
            requeue_stranded_sending(outbox_dir)
        try:
            process_outbox_once(outbox_dir, sender)
        except Exception:
            traceback.print_exc()
        stop_event.wait(poll_secs)


# --------------------------------------------------------------------------
# Process liveness (systemd watchdog + self-exit on a stalled worker)
# --------------------------------------------------------------------------

class Liveness:
    """Last-progress timestamps of the worker threads."""

    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self._beats = {}
        self._lock = threading.Lock()

    def beat(self, name):
        with self._lock:
            self._beats[name] = self.clock()

    def ages(self):
        now = self.clock()
        with self._lock:
            return {k: now - v for k, v in self._beats.items()}


def health_problems(threads, ages, limits):
    """List of human-readable problems ([] = healthy)."""
    problems = []
    for name, t in threads.items():
        if not t.is_alive():
            problems.append(f"{name} thread died")
    for name, limit in limits.items():
        age = ages.get(name)
        if age is None:
            problems.append(f"{name} never reported progress")
        elif age > limit:
            problems.append(f"{name} stalled for {age:.0f}s (limit {limit:.0f}s)")
    return problems


def sd_notify(msg, env=None):
    """Send one sd_notify datagram; False when not under systemd."""
    addr = (env if env is not None else os.environ).get("NOTIFY_SOCKET")
    if not addr:
        return False
    if addr.startswith("@"):
        addr = "\0" + addr[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:
            s.connect(addr)
            s.sendall(msg.encode())
        return True
    except OSError:
        return False


_instance_lock_fd = None


def acquire_instance_lock():
    """Single-instance guard: two fronts sharing one gateway session
    kick each other off and trip gateway rate limits (seen
    2026-12-17 when both restart paths fired after a VM freeze).
    Hold an exclusive flock for the process lifetime; a second
    instance exits instead of fighting for the session."""
    global _instance_lock_fd
    import fcntl
    os.makedirs(STATE_DIR, exist_ok=True)
    fd = os.open(os.path.join(STATE_DIR, "qq-front-instance.lock"),
                 os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return False
    _instance_lock_fd = fd
    return True


# Worker-activity events in timing.log (same liveness list as
# muse_side/qq-relay-watch.sh; keep the two in sync).
WORKER_ACTIVITY_EVENTS = frozenset({
    "gen_start", "gen_wait_video", "gen_wait_image", "relay_read",
    "frames_start", "frames_done", "media_wait", "media_wait_done",
    "send_call", "pushed", "ack"})


def _iso_to_epoch(raw):
    try:
        from datetime import datetime
        return datetime.fromisoformat(raw).timestamp()
    except (TypeError, ValueError):
        return None


def backlog_status(queue_dirs):
    """(count, oldest_epoch, oldest_key) over queued burst files."""
    count, oldest, oldest_key = 0, None, None
    for d in queue_dirs:
        try:
            names = os.listdir(d)
        except OSError:
            continue
        for n in names:
            if not n.endswith(".json"):
                continue
            p = os.path.join(d, n)
            try:
                st = os.stat(p)
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            ts = st.st_mtime
            try:
                burst = rc.load_json(p)
                enq = _iso_to_epoch(burst.get("enqueued_at")
                                    or burst.get("first_received_at"))
                if enq is not None:
                    ts = min(ts, enq)
            except Exception:
                pass
            count += 1
            if oldest is None or ts < oldest:
                oldest, oldest_key = ts, n
    return count, oldest, oldest_key


def last_worker_activity(timing_log):
    """Epoch of the newest worker-activity line, or None."""
    last = None
    try:
        with open(timing_log, encoding="utf-8", errors="replace") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2 and parts[1] in WORKER_ACTIVITY_EVENTS:
                    try:
                        last = float(parts[0])
                    except ValueError:
                        continue
    except OSError:
        return None
    return last


def backlog_notice_check(now=None, queue_dirs=None, state_path=None,
                         timing_log=None, owner=None, outbox_dir=None,
                         threshold=None, cooldown=None, quiet=None):
    """Send at most one proactive owner notice per backlog episode.

    Returns "notified" / "reset" / None. State (episode key +
    last-notified epoch) persists in state_path; the episode resets
    when the queue drains, and cooldown bounds repeat notices across
    episodes. Only ever targets the owner's C2C, never a group.
    """
    now = time.time() if now is None else now
    queue_dirs = RELAY_QUEUE_DIRS if queue_dirs is None else queue_dirs
    state_path = BACKLOG_STATE_PATH if state_path is None else state_path
    timing_log = RELAY_TIMING_LOG if timing_log is None else timing_log
    owner = OWNER_OPENID if owner is None else owner
    outbox_dir = OUTBOX_DIR if outbox_dir is None else outbox_dir
    threshold = BACKLOG_THRESHOLD_SECS if threshold is None else threshold
    cooldown = BACKLOG_COOLDOWN_SECS if cooldown is None else cooldown
    quiet = BACKLOG_WORKER_QUIET_SECS if quiet is None else quiet
    if not owner or threshold <= 0:
        return None
    try:
        state = rc.load_json(state_path)
        if not isinstance(state, dict):
            state = {}
    except Exception:
        state = {}
    count, oldest, oldest_key = backlog_status(queue_dirs)
    if count == 0:
        if state.get("episode_key"):
            state.pop("episode_key", None)
            state.pop("notified_at", None)
            os.makedirs(os.path.dirname(state_path) or ".", exist_ok=True)
            rc.atomic_write_json(state_path, state)
            return "reset"
        return None
    if oldest is None or now - oldest < threshold:
        return None
    if state.get("episode_key") == oldest_key and state.get("notified_at"):
        return None
    last_notified = state.get("last_notified_at") or 0
    if now - last_notified < cooldown:
        return None
    activity = last_worker_activity(timing_log)
    if activity is not None and now - activity < quiet:
        return None
    age_min = max(1, int((now - oldest) // 60))
    text = (f"收到啦，刚才有点卡，积压 {count} 条正在处理"
            f"（最久一条等了约 {age_min} 分钟）🐳")
    reply = {
        "version": rc.FORMAT_VERSION, "channel": "qq",
        "idempotency_key": f"backlog-{int(now)}-{oldest_key}",
        "reply": {"target": "user", "user_openid": owner,
                  "api_path": f"/v2/users/{owner}/messages"},
        "bubbles": [{"type": "text", "text": text}],
        "created_at": rc.now_iso(now), "active": True,
    }
    rc.validate_outbox(reply)
    os.makedirs(outbox_dir, exist_ok=True)
    name = rc.burst_filename("qq", reply["idempotency_key"])
    rc.atomic_write_json(os.path.join(outbox_dir, name), reply)
    state.update({"episode_key": oldest_key, "notified_at": now,
                  "last_notified_at": now})
    os.makedirs(os.path.dirname(state_path) or ".", exist_ok=True)
    rc.atomic_write_json(state_path, state)
    log(f"QQ_FRONT: backlog notice queued (count={count} "
        f"oldest_age={now - oldest:.0f}s)")
    return "notified"


def main():
    if not acquire_instance_lock():
        log("QQ_FRONT: another instance holds the instance lock; exiting")
        return
    app_id, secret = load_credentials()
    http = HttpTransport()
    tokens = TokenManager(http, app_id, secret)
    os.makedirs(INBOX_DIR, exist_ok=True)
    os.makedirs(OUTBOX_DIR, exist_ok=True)
    os.makedirs(STATE_DIR, exist_ok=True)
    os.makedirs(OUTBOX_MEDIA_DIR, exist_ok=True)

    def enqueue(burst):
        path, _created = rc.enqueue_burst(INBOX_DIR, burst)
        return path

    live = Liveness()
    live.beat("gateway")
    live.beat("outbox")
    sender = QQSender(http, tokens, ledger=SeqLedger(SEQ_LEDGER_PATH))
    stop = threading.Event()
    t_out = threading.Thread(target=outbox_watcher, name="outbox",
                             args=(OUTBOX_DIR, sender, stop),
                             kwargs={"liveness": live}, daemon=True)
    ambient_dir = (None if os.environ.get("QQ_GROUP_AMBIENT") == "0"
                   else os.path.join(FRONT_HOME, "conversations"))
    core = QQFrontCore(http, ws_connect, tokens, enqueue,
                       fetch_media=download_attachment, media_dir=MEDIA_DIR,
                       media_resume_dirs=(
                           INBOX_DIR,
                           os.path.expanduser(
                               "~/messaging-relay/processing")),
                       allowed_openids=ALLOWED_OPENIDS, liveness=live,
                       ambient_dir=ambient_dir,
                       session_state_path=SESSION_STATE_PATH,
                       member_names_path=MEMBER_NAMES_PATH,
                       ack_outbox_dir=OUTBOX_DIR)
    core.resume_pending_media()
    t_gw = threading.Thread(target=core.run, name="gateway", daemon=True)
    t_out.start()
    t_gw.start()
    log("QQ_FRONT: started (enqueue-only; sender allowlist "
        f"{'ON, %d id(s)' % len(ALLOWED_OPENIDS) if ALLOWED_OPENIDS else 'off'}"
        f"; markdown {'on' if MARKDOWN_ENABLED else 'off'}"
        f"; watchdog {'systemd' if os.environ.get('NOTIFY_SOCKET') else 'self'})")
    sd_notify("READY=1")
    started = time.time()
    last_prune = 0.0
    threads = {"gateway": t_gw, "outbox": t_out}
    limits = {"gateway": GATEWAY_STALL_SECS, "outbox": OUTBOX_STALL_SECS}
    while True:
        time.sleep(HEALTH_INTERVAL_SECS)
        ages = live.ages()
        problems = health_problems(threads, ages, limits)
        try:
            rc.atomic_write_json(HEALTH_PATH, {
                "pid": os.getpid(), "updated_at": rc.now_iso(),
                "started_at": rc.now_iso(started),
                "healthy": not problems, "problems": problems,
                "progress_age_s": {k: round(v, 1) for k, v in ages.items()},
                "gateway_identified": core.identified})
        except OSError:
            pass
        if problems:
            log("QQ_FRONT: UNHEALTHY (" + "; ".join(problems) +
                ") — exiting so systemd restarts the front")
            stop.set()
            os._exit(3)
        sd_notify("WATCHDOG=1")
        try:
            backlog_notice_check()
        except Exception:
            traceback.print_exc()
        if time.time() - last_prune > 3600:
            last_prune = time.time()
            n = prune_old_files(OUTBOX_MEDIA_DIR,
                                OUTBOX_MEDIA_KEEP_DAYS * 86400)
            if n:
                log(f"QQ_FRONT: pruned {n} old file(s) from outbox-media/")


if __name__ == "__main__":
    main()
