#!/usr/bin/env python3
"""Telegram Bot API transport, formatting, redaction, and structured JSON logging.

Pure Python standard library only (zero third-party dependencies).
Extracted from ``tg_muse_ondemand_gateway.py`` for modular reuse while preserving
100% backward-compatible top-level re-exports in the gateway module.
"""

from __future__ import annotations

import asyncio
import hashlib
import html
import http.client
import importlib
import importlib.util
import errno
import json
import logging
import random
import re
import select
import socket
import ssl
import sys
import threading
import time
import traceback
import types
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

log = logging.getLogger("tg_muse_gateway")

MAX_IMAGE_BYTES = 2 * 1024 * 1024  # Matches musegadget service.py limit (2 MiB)
DEFAULT_TELEGRAM_API_HOSTS = frozenset({"api.telegram.org"})
_TG_BOT_URL_TOKEN_RE = re.compile(r"(/bot)([^/\s?#]+)")
_TG_BOT_TOKEN_RE = re.compile(r"(?<![A-Za-z0-9])\d{6,15}:[A-Za-z0-9_-]{20,}(?![A-Za-z0-9_-])")
_BEARER_OR_BASIC_RE = re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{6,}")
_API_KEY_PREFIX_RE = re.compile(r"\b(?:sk|pk|ghp|gho|ghu|ghs|ghr|xox[baprs])-[A-Za-z0-9_-]{10,}\b")
_SECRET_KV_RE = re.compile(
    r"(?i)\b((?:authorization|bot_token|token|api[_-]?key|secret|password|passwd|cookie|vm_auth_token)\s*[\"']?\s*[:=]\s*[\"']?)[^\s,;\"'\}&]+"
)
_HOST_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
INBOX_SAFE_NAME_RE = re.compile(r"[^\w.\- ()\[\]（）]+")
TG_MAX_CHARS = 3900


def redact_secrets(text: str, secrets: Iterable[str] = ()) -> str:
    """Redact Telegram bot tokens, auth headers, API keys, cookies, and explicit secrets."""
    cleaned = str(text)
    for secret in secrets:
        if secret:
            cleaned = cleaned.replace(secret, "[REDACTED]")
    cleaned = _TG_BOT_URL_TOKEN_RE.sub(r"\1[REDACTED]", cleaned)
    cleaned = _TG_BOT_TOKEN_RE.sub("[REDACTED]", cleaned)
    cleaned = _BEARER_OR_BASIC_RE.sub(r"\1 [REDACTED]", cleaned)
    cleaned = _API_KEY_PREFIX_RE.sub("[REDACTED]", cleaned)
    cleaned = _SECRET_KV_RE.sub(r"\1[REDACTED]", cleaned)
    return cleaned


class TokenRedactingFilter(logging.Filter):
    """Logging filter that redacts bot tokens from log messages and exception text."""

    def __init__(self, secrets: Iterable[str] = ()) -> None:
        super().__init__()
        self.secrets = tuple(s for s in secrets if s)

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            msg = record.getMessage()
            record.msg = redact_secrets(msg, self.secrets)
            record.args = ()
            if record.exc_text:
                record.exc_text = redact_secrets(record.exc_text, self.secrets)
            elif record.exc_info:
                formatted = "".join(traceback.format_exception(*record.exc_info))
                record.exc_text = redact_secrets(formatted, self.secrets)
                record.exc_info = None
        except Exception:
            record.msg = "<redacted log message>"
            record.args = ()
            record.exc_info = None
            record.exc_text = None
        return True


class JsonLogFormatter(logging.Formatter):
    """Pure-stdlib structured JSON log formatter with defense-in-depth token redaction.

    Emits single-line JSON objects containing ``ts``, ``level``, ``logger``,
    ``msg``, and ``exc_info``. Works seamlessly alongside ``TokenRedactingFilter``
    (which stores redacted tracebacks on ``record.exc_text`` and clears
    ``record.exc_info``) and also applies ``redact_secrets`` directly so tokens
    cannot leak even if formatted outside a filtered handler.
    """

    def __init__(self, secrets: Iterable[str] = ()) -> None:
        super().__init__()
        self.secrets = tuple(s for s in secrets if s)

    def format(self, record: logging.LogRecord) -> str:
        dt = datetime.fromtimestamp(record.created, tz=timezone.utc)
        ts = dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(record.msecs):03d}Z"
        msg = redact_secrets(record.getMessage(), self.secrets)

        exc_text: str | None = None
        if record.exc_text:
            exc_text = redact_secrets(record.exc_text, self.secrets)
        elif record.exc_info:
            exc_text = redact_secrets(self.formatException(record.exc_info), self.secrets)

        payload = {
            "ts": ts,
            "level": record.levelname,
            "logger": record.name,
            "msg": msg,
            "exc_info": exc_text,
        }
        return json.dumps(payload, ensure_ascii=False)


def configure_logging(
    log_format: str = "text",
    *,
    verbose: bool = False,
    secrets: Iterable[str] = (),
    stream: Any = None,
) -> TokenRedactingFilter:
    """Configure root and gateway logging in ``text`` or ``json`` format with redaction."""
    fmt = str(log_format or "text").strip().lower()
    if fmt not in ("text", "json"):
        raise ValueError(f"Invalid log_format: {log_format!r} (expected 'text' or 'json')")

    secret_tuple = tuple(s for s in secrets if s)
    redactor = TokenRedactingFilter(secret_tuple)
    formatter: logging.Formatter
    if fmt == "json":
        formatter = JsonLogFormatter(secret_tuple)
    else:
        formatter = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG if verbose else logging.INFO)

    if not root_logger.handlers:
        handler: logging.Handler = logging.StreamHandler(stream)
        root_logger.addHandler(handler)
    elif stream is not None:
        handler = logging.StreamHandler(stream)
        root_logger.handlers = [handler]

    # Replace prior TokenRedactingFilter instances cleanly to avoid duplicates.
    root_logger.filters = [
        f for f in root_logger.filters if not isinstance(f, TokenRedactingFilter)
    ]
    root_logger.addFilter(redactor)
    for h in root_logger.handlers:
        h.setFormatter(formatter)
        h.filters = [f for f in h.filters if not isinstance(f, TokenRedactingFilter)]
        h.addFilter(redactor)

    log.filters = [f for f in log.filters if not isinstance(f, TokenRedactingFilter)]
    log.addFilter(redactor)
    return redactor


def validate_telegram_api_base(
    raw: str,
    *,
    allowed_hosts: Iterable[str] | None = None,
    allow_insecure_localhost: bool = False,
) -> str:
    """Validate Telegram API base URL (HTTPS + host allowlist; fail-closed)."""
    if not isinstance(raw, str):
        raise ValueError("telegram_api_base must be a string")
    value = raw.strip().rstrip("/")
    if not value or len(value) > 2048 or any(ord(ch) < 32 for ch in value):
        raise ValueError("telegram_api_base is invalid")
    parsed = urllib.parse.urlsplit(value)
    if (
        parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("telegram_api_base must not contain credentials, query, or fragment")
    host = (parsed.hostname or "").lower()
    if not host or host.endswith("."):
        raise ValueError("telegram_api_base must specify a valid host")
    scheme = parsed.scheme.lower()
    if scheme == "http":
        if allow_insecure_localhost and host in ("127.0.0.1", "localhost", "::1"):
            return value
        raise ValueError("telegram_api_base must use https://")
    if scheme != "https":
        raise ValueError("telegram_api_base must use https://")
    if parsed.port not in (None, 443):
        raise ValueError("telegram_api_base must use standard HTTPS port 443")
    if len(host) > 253 or not all(_HOST_LABEL_RE.fullmatch(label) for label in host.split(".")):
        raise ValueError("telegram_api_base has an invalid hostname")
    allowed = {
        str(item).strip().rstrip(".").lower()
        for item in (allowed_hosts if allowed_hosts is not None else DEFAULT_TELEGRAM_API_HOSTS)
        if str(item).strip()
    }
    if host not in allowed:
        raise ValueError(f"telegram_api_base host {host!r} is not in the trusted allowlist")
    return value


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Reject all HTTP 3xx redirects so bot tokens in URLs can never leak."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            f"HTTP redirects are disabled for Telegram API ({code})",
            headers,
            fp,
        )


_IDEMPOTENT_TG_METHODS = frozenset(
    {
        "getMe",
        "getUpdates",
        "getFile",
        "setMyCommands",
        "sendChatAction",
        "editMessageText",
        "editMessageCaption",
        "editMessageReplyMarkup",
        "deleteMessage",
        "sendMessageDraft",
    }
)


def _is_idempotent_request(req: urllib.request.Request) -> bool:
    """Return True only when retrying a request after writing bytes is safe."""
    if req.get_method().upper() in ("GET", "HEAD"):
        return True
    if req.data is not None and not isinstance(req.data, (bytes, bytearray)):
        return False
    path = urllib.parse.urlsplit(req.full_url).path.rstrip("/")
    api_method = path.rsplit("/", 1)[-1]
    return api_method in _IDEMPOTENT_TG_METHODS


# Bounded retry policy for transient failures inside ``TelegramClient``.
RETRY_BASE_DELAY_SEC = 0.5
RETRY_MAX_DELAY_SEC = 8.0
# Honor a 429 ``retry_after`` in-line only up to this long; a longer flood wait
# is raised (with ``retry_after`` set) so the caller can schedule it instead of
# pinning a worker thread or retrying early and extending the ban.
MAX_INLINE_RETRY_AFTER_SEC = 30.0
_RETRYABLE_HTTP_STATUSES = frozenset({500, 502, 503, 504})
# errnos that can only happen before a single request byte reached the server.
_PRE_SEND_ERRNOS = frozenset(
    code
    for code in (
        getattr(errno, "ECONNREFUSED", None),
        getattr(errno, "ENETUNREACH", None),
        getattr(errno, "EHOSTUNREACH", None),
        getattr(errno, "EADDRNOTAVAIL", None),
        getattr(errno, "ENETDOWN", None),
    )
    if code is not None
)


def backoff_delay(
    attempt: int,
    *,
    base: float = RETRY_BASE_DELAY_SEC,
    cap: float = RETRY_MAX_DELAY_SEC,
    rng: Any = random.random,
) -> float:
    """Exponential backoff with "equal jitter": uniform in [d/2, d], d = base*2**attempt.

    Jitter keeps several bots/processes that lost the network at the same moment
    from reconnecting in lock-step; the d/2 floor guarantees real spacing.
    """
    delay = min(float(cap), float(base) * (2 ** max(0, int(attempt))))
    return delay / 2.0 + rng() * (delay / 2.0)


def is_pre_send_network_error(reason: BaseException | None) -> bool:
    """True when a connection failure provably happened before any bytes were sent.

    DNS failures and refused/unreachable connects are safe to retry even for
    non-idempotent methods (``sendMessage``): Telegram never saw the request.
    """
    if reason is None:
        return False
    if isinstance(reason, urllib.error.URLError) and isinstance(reason.reason, BaseException):
        reason = reason.reason
    if isinstance(reason, socket.gaierror):
        return True
    if isinstance(reason, ConnectionRefusedError):
        return True
    return isinstance(reason, OSError) and getattr(reason, "errno", None) in _PRE_SEND_ERRNOS


def _is_loopback_host(host: str) -> bool:
    return (host or "").lower().strip("[]") in ("127.0.0.1", "localhost", "::1")


class _PooledHTTPResponse:
    """Checkout/checkin wrapper around ``http.client.HTTPResponse``.

    A pooled connection is only returned to the idle list once the caller has
    closed this response *and* the underlying HTTP response was cleanly and
    fully consumed (2xx, Content-Length exhausted, not chunked, not closing).
    """

    def __init__(
        self,
        resp: Any,
        pool: "_KeepAlivePool",
        key: tuple[Any, ...],
        conn: Any,
    ) -> None:
        self._resp = resp
        self._pool = pool
        self._key = key
        self._conn: Any = conn
        self._release_lock = threading.Lock()
        self.url: str = getattr(resp, "url", "")
        self.msg: str = getattr(resp, "msg", "")

    def _release(self) -> None:
        with self._release_lock:
            conn = self._conn
            if conn is None:
                return
            self._conn = None
        try:
            self._resp.close()
        except Exception:
            self._pool.discard(conn)
            return
        reusable = self._pool._reusable(self._resp)
        self._pool.checkin(self._key, conn, reusable=reusable)

    def close(self) -> None:
        self._release()

    def __enter__(self) -> "_PooledHTTPResponse":
        return self

    def __exit__(self, _exc_type: Any, _exc: Any, _tb: Any) -> None:
        self.close()

    def __del__(self) -> None:
        if getattr(self, "_conn", None) is not None:
            try:
                self._release()
            except Exception:
                pass

    def read(self, amt: int | None = None) -> bytes:
        if amt is None:
            return self._resp.read()
        return self._resp.read(amt)

    def readline(self, limit: int = -1) -> bytes:
        return self._resp.readline(limit)

    def readlines(self, hint: int = -1) -> list[bytes]:
        return self._resp.readlines(hint)

    def info(self) -> Any:
        return self._resp.info()

    def geturl(self) -> str:
        return self.url

    def getcode(self) -> int:
        return self._resp.status

    def isclosed(self) -> bool:
        return self._conn is None or self._resp.isclosed()

    @property
    def status(self) -> int:
        return self._resp.status

    @property
    def code(self) -> int:
        return self._resp.status

    @property
    def reason(self) -> str:
        return self._resp.reason

    @property
    def headers(self) -> Any:
        return self._resp.headers

    @property
    def closed(self) -> bool:
        return self._conn is None or bool(getattr(self._resp, "closed", False))

    def __iter__(self) -> Any:
        return iter(self._resp)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._resp, name)


class _KeepAlivePool:
    """Thread-safe checkout/checkin pool of persistent HTTP(S) connections.

    urllib's stock handlers send ``Connection: close`` and pay a fresh TCP + TLS
    handshake on every Bot API call (often 100-500 ms to api.telegram.org). This
    pool keeps idle sockets open between calls so streaming edits, sendMessage
    bursts, and long polling reuse healthy connections.

    A connection is strictly checked out until ``_PooledHTTPResponse.close()``
    returns it, preventing concurrent ``isclosed()`` races. Before reuse, idle
    sockets are health-checked with non-blocking ``poll``/``select`` to evict
    peer-closed connections *before* writing bytes. Only explicitly idempotent
    requests retry once after a post-write stale-socket disconnect.
    """

    MAX_IDLE = 8
    IDLE_TTL_SEC = 45.0

    def __init__(self) -> None:
        self._lock = threading.Lock()
        # key -> list of (conn, idle_since_monotonic), oldest at index 0
        self._idle: dict[tuple[Any, ...], list[tuple[Any, float]]] = {}
        self._checked_out: set[Any] = set()
        self._closed = False

    def __del__(self) -> None:
        try:
            self.close_all()
        except Exception:
            pass

    @staticmethod
    def _close_quietly(conn: Any) -> None:
        try:
            conn.close()
        except Exception:
            pass

    @staticmethod
    def _is_socket_healthy(conn: Any) -> bool:
        sock = getattr(conn, "sock", None)
        if sock is None:
            return False
        try:
            if sock.fileno() < 0:
                return False
            pending = getattr(sock, "pending", None)
            if callable(pending) and pending() > 0:
                return False
            if hasattr(select, "poll"):
                poller = select.poll()
                poller.register(sock, select.POLLIN)
                return not poller.poll(0)
            readable, _, errored = select.select([sock], [], [sock], 0)
            return not readable and not errored
        except (OSError, ValueError):
            return False

    @staticmethod
    def _reusable(resp: Any) -> bool:
        if resp is None:
            return False
        try:
            status = getattr(resp, "status", 0)
            return (
                200 <= status < 300
                and resp.isclosed()
                and not resp.will_close
                and not getattr(resp, "chunked", False)
                and getattr(resp, "length", None) == 0
            )
        except Exception:
            return False

    def acquire(self, key: tuple[Any, ...]) -> Any | None:
        now = time.monotonic()
        stale: list[Any] = []
        found = None
        with self._lock:
            if self._closed:
                return None
            entries = self._idle.get(key)
            if not entries:
                return None
            # Drop TTL-expired sockets from the oldest end first.
            while entries and now - entries[0][1] >= self.IDLE_TTL_SEC:
                old_conn, _ = entries.pop(0)
                stale.append(old_conn)
            # Pop LIFO so the freshest connection is reused first.
            while entries:
                conn, idle_since = entries.pop()
                if now - idle_since >= self.IDLE_TTL_SEC or not self._is_socket_healthy(conn):
                    stale.append(conn)
                    continue
                found = conn
                self._checked_out.add(conn)
                break
            if not entries:
                self._idle.pop(key, None)
        for old_conn in stale:
            self._close_quietly(old_conn)
        return found

    def track_checkout(self, conn: Any) -> None:
        with self._lock:
            if not self._closed:
                self._checked_out.add(conn)

    def checkin(self, key: tuple[Any, ...], conn: Any, *, reusable: bool) -> None:
        evicted: list[Any] = []
        with self._lock:
            self._checked_out.discard(conn)
            should_close = (
                (not reusable)
                or self._closed
                or (not self._is_socket_healthy(conn))
            )
            if not should_close:
                entries = self._idle.setdefault(key, [])
                entries.append((conn, time.monotonic()))
                while len(entries) > self.MAX_IDLE:
                    old_conn, _ = entries.pop(0)
                    evicted.append(old_conn)
        if should_close:
            self._close_quietly(conn)
        for old_conn in evicted:
            self._close_quietly(old_conn)

    def discard(self, conn: Any) -> None:
        with self._lock:
            self._checked_out.discard(conn)
        self._close_quietly(conn)

    def close_all(self) -> None:
        to_close: list[Any] = []
        with self._lock:
            self._closed = True
            for entries in self._idle.values():
                for conn, _ in entries:
                    to_close.append(conn)
            self._idle.clear()
            to_close.extend(self._checked_out)
            self._checked_out.clear()
        for conn in to_close:
            self._close_quietly(conn)


_STALE_SOCKET_ERRORS = (
    http.client.RemoteDisconnected,
    http.client.BadStatusLine,
    ConnectionResetError,
    BrokenPipeError,
    ConnectionAbortedError,
)


def _keepalive_open(handler: Any, conn_cls: Any, req: urllib.request.Request, **conn_kwargs: Any) -> Any:
    """Keep-alive counterpart of ``urllib.request.AbstractHTTPHandler.do_open``."""
    host = req.host
    if not host:
        raise urllib.error.URLError("no host given")
    tunnel_host = getattr(req, "_tunnel_host", None)
    headers = dict(req.unredirected_hdrs)
    headers.update({k: v for k, v in req.headers.items() if k not in headers})
    headers["Connection"] = "keep-alive"
    headers = {name.title(): val for name, val in headers.items()}
    tunnel_headers: dict[str, str] = {}
    proxy_auth_key = ""
    if "Proxy-Authorization" in headers:
        proxy_auth_key = hashlib.sha256(headers["Proxy-Authorization"].encode("utf-8")).hexdigest()[:16]
        if tunnel_host:
            tunnel_headers["Proxy-Authorization"] = headers.pop("Proxy-Authorization")
    key = (conn_cls.__name__, host, tunnel_host, proxy_auth_key)

    can_retry_stale = _is_idempotent_request(req)
    max_attempts = 2 if can_retry_stale else 1

    for attempt in range(max_attempts):
        conn = handler._pool.acquire(key) if attempt == 0 else None
        reused = conn is not None
        if conn is None:
            conn = conn_cls(host, timeout=req.timeout, **conn_kwargs)
            conn.set_debuglevel(handler._debuglevel)
            if tunnel_host:
                conn.set_tunnel(tunnel_host, headers=tunnel_headers)
            handler._pool.track_checkout(conn)
        else:
            effective_timeout = (
                socket.getdefaulttimeout()
                if req.timeout is socket._GLOBAL_DEFAULT_TIMEOUT
                else req.timeout
            )
            conn.timeout = effective_timeout
            if conn.sock is not None:
                try:
                    conn.sock.settimeout(effective_timeout)
                except OSError:
                    pass
        try:
            try:
                conn.request(
                    req.get_method(), req.selector, req.data, headers,
                    encode_chunked=req.has_header("Transfer-encoding"),
                )
            except OSError as err:
                raise urllib.error.URLError(err)
            resp = conn.getresponse()
        except _STALE_SOCKET_ERRORS as err:
            handler._pool.discard(conn)
            if reused and can_retry_stale and attempt == 0:
                continue
            raise urllib.error.URLError(err)
        except urllib.error.URLError as err:
            handler._pool.discard(conn)
            if (
                reused
                and can_retry_stale
                and attempt == 0
                and isinstance(err.reason, _STALE_SOCKET_ERRORS)
            ):
                continue
            raise
        except BaseException:
            handler._pool.discard(conn)
            raise
        resp.url = req.get_full_url()
        resp.msg = resp.reason
        return _PooledHTTPResponse(resp, handler._pool, key, conn)
    raise urllib.error.URLError("connection closed by remote")


class _KeepAliveHTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, context: ssl.SSLContext | None = None) -> None:
        super().__init__(context=context)
        self._ssl_context = context
        self._pool = _KeepAlivePool()

    def https_open(self, req: urllib.request.Request) -> Any:
        return _keepalive_open(self, http.client.HTTPSConnection, req, context=self._ssl_context)


class _KeepAliveHTTPHandler(urllib.request.HTTPHandler):
    def __init__(self) -> None:
        super().__init__()
        self._pool = _KeepAlivePool()

    def http_open(self, req: urllib.request.Request) -> Any:
        return _keepalive_open(self, http.client.HTTPConnection, req)


def sanitize_inbox_filename(raw: str, fallback: str = "file.bin", max_len: int = 96) -> str:
    """Reduce an arbitrary Telegram file name to a safe basename under the inbox dir."""
    name = Path(str(raw or "")).name
    name = INBOX_SAFE_NAME_RE.sub("_", name).strip(" .")
    if not name or name in (".", ".."):
        name = fallback
    stem, dot, ext = name.rpartition(".")
    if dot and stem and len(ext) <= 12:
        keep = max(1, max_len - len(ext) - 1)
        name = f"{stem[:keep]}.{ext}"
    else:
        name = name[:max_len]
    return name or fallback


def encode_multipart(
    fields: dict[str, Any],
    files: dict[str, tuple[str, bytes, str]],
) -> tuple[bytes, str]:
    """Encode a ``multipart/form-data`` request body for Telegram media uploads."""
    boundary = f"----TMBBoundary{uuid.uuid4().hex}"
    chunks: list[bytes] = []
    for name, value in fields.items():
        if value is None:
            continue
        val_str = (
            json.dumps(value, ensure_ascii=False)
            if isinstance(value, (dict, list))
            else ("true" if value is True else "false" if value is False else str(value))
        )
        chunks.append(
            (
                f"--{boundary}\r\n"
                f'Content-Disposition: form-data; name="{name}"\r\n\r\n'
                f"{val_str}\r\n"
            ).encode("utf-8")
        )
    for field_name, (filename, content, content_type) in files.items():
        safe_name = sanitize_inbox_filename(filename, fallback="file.bin")
        safe_ct = re.sub(r"[\r\n\"']+", "", str(content_type or "application/octet-stream"))
        chunks.append(
            (
                f"--{boundary}\r\n"
                f'Content-Disposition: form-data; name="{field_name}"; filename="{safe_name}"\r\n'
                f"Content-Type: {safe_ct}\r\n\r\n"
            ).encode("utf-8")
        )
        chunks.append(bytes(content))
        chunks.append(b"\r\n")
    chunks.append(f"--{boundary}--\r\n".encode("utf-8"))
    return b"".join(chunks), f"multipart/form-data; boundary={boundary}"


def _ensure_dynamic_credentials_shim() -> None:
    """Provide a fail-loud lazy stub for Muse's sandbox-only `dynamic_credentials` module on VPS."""
    if "dynamic_credentials" in sys.modules:
        return
    try:
        importlib.import_module("dynamic_credentials")
        return
    except ImportError:
        pass
    stub = types.ModuleType("dynamic_credentials")

    def _forbidden(*_args, **_kwargs):
        raise RuntimeError(
            "dynamic_credentials is only available inside the Meta Muse sandbox; "
            "gadget-gateway uses bot_token from config.json."
        )

    def __getattr__(name: str):
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        return _forbidden

    stub.__getattr__ = __getattr__  # type: ignore[attr-defined]
    sys.modules["dynamic_credentials"] = stub


def _load_telegram_bot_helpers():
    """Import markdown_to_telegram_html & split_text from repo's telegram_bot.py if available."""
    repo_root = Path(__file__).resolve().parent.parent
    candidate = repo_root / "custom-connectors" / "custom.telegram-bot" / "bin" / "telegram_bot.py"
    if not candidate.is_file():
        return None, None, None
    try:
        _ensure_dynamic_credentials_shim()
        spec = importlib.util.spec_from_file_location("_tmb_telegram_bot", candidate)
        if spec is None or spec.loader is None:
            return None, None, None
        mod = importlib.util.module_from_spec(spec)
        sys.modules["_tmb_telegram_bot"] = mod
        spec.loader.exec_module(mod)
        return (
            getattr(mod, "markdown_to_telegram_html", None),
            getattr(mod, "split_text", None),
            getattr(mod, "_is_parse_error", None),
        )
    except Exception as exc:
        log.warning("Could not load telegram_bot.py helpers (using plain fallback): %s", exc)
        return None, None, None


_MD_TO_HTML, _FENCE_SPLIT_TEXT, _IS_PARSE_ERROR = _load_telegram_bot_helpers()


def split_telegram_text(text: str, limit: int = TG_MAX_CHARS) -> list[str]:
    """Split long replies into Telegram-safe chunks (code-fence-aware if telegram_bot.py is present)."""
    text = text.strip()
    if not text:
        return ["(Muse 已完成，但没有返回文字内容)"]
    if _FENCE_SPLIT_TEXT is not None:
        return list(_FENCE_SPLIT_TEXT(text, limit=limit))
    if len(text) <= limit:
        return [text]
    chunks: list[str] = []
    remaining = text
    while len(remaining) > limit:
        cut = remaining.rfind("\n\n", 0, limit)
        if cut < limit // 2:
            cut = remaining.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunks.append(remaining[:cut].rstrip())
        remaining = remaining[cut:].lstrip("\n")
    if remaining:
        chunks.append(remaining)
    return chunks


_HTML_LINK_RE = re.compile(r'<a\s+href="([^"]*)"\s*>(.*?)</a>', re.IGNORECASE | re.DOTALL)
_HTML_TAG_RE = re.compile(r"</?[A-Za-z][A-Za-z0-9-]*(?:\s[^<>]*)?>")


def html_to_plain_text(text: str) -> str:
    """Turn Telegram HTML back into readable plain text for the parse-error fallback.

    Without this, a rejected HTML message is resent verbatim as plain text and
    the user sees raw markup such as ``<b>`` and escaped entities like
    ``&#x27;`` / ``&lt;`` instead of the reply. Link targets are kept as
    ``label (url)`` so no information is lost.
    """

    def _link(m: re.Match[str]) -> str:
        url, label = m.group(1), m.group(2)
        plain_label = _HTML_TAG_RE.sub("", label)
        if html.unescape(plain_label).strip() == html.unescape(url).strip():
            return plain_label
        return f"{plain_label} ({url})"

    out = _HTML_LINK_RE.sub(_link, str(text or ""))
    return html.unescape(_HTML_TAG_RE.sub("", out))


def render_telegram_chunk(chunk: str, parse_mode: str) -> tuple[str, str | None]:
    """Convert Markdown chunk to Telegram HTML when parse_mode == 'HTML' and helper is loaded."""
    if parse_mode.upper() == "HTML" and _MD_TO_HTML is not None:
        return _MD_TO_HTML(chunk), "HTML"
    return chunk, None


class TelegramAPIError(RuntimeError):
    """RuntimeError subclass carrying HTTP status and optional Retry-After."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retry_after: float | None = None,
        method: str = "",
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after
        self.method = method


class TelegramClient:
    """Minimal async wrapper around Telegram Bot HTTP API with 429 backoff & HTML fallback."""

    def __init__(
        self,
        token: str,
        api_base: str = "https://api.telegram.org",
        *,
        allowed_hosts: Iterable[str] | None = None,
        allow_insecure_localhost: bool = False,
    ) -> None:
        self.token = token
        self.api_base = validate_telegram_api_base(
            api_base,
            allowed_hosts=allowed_hosts,
            allow_insecure_localhost=allow_insecure_localhost,
        )
        self.base_url = f"{self.api_base}/bot{token}"
        self.file_base_url = f"{self.api_base}/file/bot{token}"
        self._https_handler = _KeepAliveHTTPSHandler(context=ssl.create_default_context())
        self._http_handler = _KeepAliveHTTPHandler()
        handlers: list[Any] = [
            self._https_handler,
            self._http_handler,
            _NoRedirectHandler(),
        ]
        if _is_loopback_host(urllib.parse.urlsplit(self.api_base).hostname or ""):
            # A local Bot API server must never be sent through HTTP(S)_PROXY
            # from the environment: the proxy cannot reach our loopback.
            handlers.append(urllib.request.ProxyHandler({}))
        self._opener = urllib.request.build_opener(*handlers)
        self._draft_unsupported_bot: bool = False
        self._draft_unsupported_chats: set[int] = set()
        self._stream_backoff_until: dict[int, float] = {}

    def __repr__(self) -> str:
        return f"TelegramClient(api_base={self.api_base!r})"

    def close(self) -> None:
        """Close all pooled HTTP(S) keep-alive connections."""
        for handler_attr in ("_https_handler", "_http_handler"):
            handler = getattr(self, handler_attr, None)
            pool = getattr(handler, "_pool", None) if handler is not None else None
            if pool is not None:
                pool.close_all()

    def _redact(self, text: str) -> str:
        return redact_secrets(text, (self.token,))

    def _post_sync(
        self,
        method: str,
        payload: dict[str, Any],
        timeout: float,
        *,
        max_attempts: int = 3,
    ) -> Any:
        url = f"{self.base_url}/{method}"
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        attempts = max(1, int(max_attempts))
        # getUpdates is retried by the poll loop (which re-derives the offset);
        # everything else idempotent may be retried here after an ambiguous
        # network failure or a Telegram 5xx.
        retry_ambiguous = method in _IDEMPOTENT_TG_METHODS and method != "getUpdates"
        for attempt in range(attempts):
            more = attempt < attempts - 1
            req = urllib.request.Request(
                url,
                data=body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                with self._opener.open(req, timeout=timeout) as resp:
                    if 300 <= getattr(resp, "status", 200) < 400:
                        raise RuntimeError(
                            f"Telegram HTTP {resp.status} redirect rejected on {method}"
                        )
                    data = json.loads(resp.read().decode("utf-8"))
                if not data.get("ok"):
                    raise RuntimeError(self._redact(f"Telegram API {method} failed: {data}"))
                return data["result"]
            except urllib.error.HTTPError as exc:
                err_body = ""
                try:
                    try:
                        err_body = exc.read().decode("utf-8", "replace")
                    except Exception:
                        err_body = str(exc.reason or "")
                finally:
                    exc.close()
                retry_after: float | None = None
                if exc.code == 429:
                    try:
                        raw_ra = json.loads(err_body).get("parameters", {}).get("retry_after")
                        if raw_ra is not None:
                            retry_after = float(raw_ra)
                    except Exception:
                        pass
                    if retry_after is None and getattr(exc, "headers", None) is not None:
                        hdr_ra = exc.headers.get("Retry-After")
                        if hdr_ra:
                            try:
                                retry_after = float(hdr_ra)
                            except ValueError:
                                pass
                    wait = retry_after if retry_after is not None else 3.0
                    if more and wait <= MAX_INLINE_RETRY_AFTER_SEC:
                        # Sleep the full flood wait: retrying early only earns
                        # another 429 and can lengthen Telegram's penalty.
                        time.sleep(max(0.0, wait) + random.random() * 0.25)
                        continue
                elif exc.code in _RETRYABLE_HTTP_STATUSES and retry_ambiguous and more:
                    time.sleep(backoff_delay(attempt))
                    continue
                raise TelegramAPIError(
                    self._redact(f"Telegram HTTP {exc.code} on {method}: {err_body}"),
                    status_code=exc.code,
                    retry_after=retry_after,
                    method=method,
                ) from None
            except urllib.error.URLError as exc:
                if more and (retry_ambiguous or is_pre_send_network_error(exc.reason)):
                    log.debug(
                        "Telegram %s transient network error (attempt %d/%d): %s",
                        method, attempt + 1, attempts, self._redact(str(exc.reason)),
                    )
                    time.sleep(backoff_delay(attempt))
                    continue
                raise RuntimeError(
                    self._redact(f"Telegram network error on {method}: {exc.reason}")
                ) from None
            except RuntimeError:
                raise
            except (TimeoutError, http.client.IncompleteRead, ConnectionError) as exc:
                # Raised while reading the response: the request was delivered,
                # so only idempotent methods may be sent again.
                if more and retry_ambiguous:
                    time.sleep(backoff_delay(attempt))
                    continue
                raise RuntimeError(
                    self._redact(f"Telegram API {method} error: {exc}")
                ) from None
            except Exception as exc:
                raise RuntimeError(
                    self._redact(f"Telegram API {method} error: {exc}")
                ) from None
        raise RuntimeError(f"Telegram API {method} exhausted retries")

    @staticmethod
    def _extract_http_error_info(exc: BaseException) -> tuple[int | None, float | None]:
        status_code = getattr(exc, "status_code", None)
        retry_after = getattr(exc, "retry_after", None)
        text = str(exc)
        if status_code is None:
            m = re.search(r"Telegram HTTP (\d{3})\b", text)
            if m:
                status_code = int(m.group(1))
        if retry_after is None:
            m_ra = re.search(r'"?retry_after"?\s*[:=]\s*(\d+(?:\.\d+)?)', text, re.IGNORECASE)
            if m_ra:
                try:
                    retry_after = float(m_ra.group(1))
                except ValueError:
                    retry_after = None
        return status_code, retry_after

    async def _call_streaming(
        self, method: str, payload: dict[str, Any], timeout: float = 10.0
    ) -> Any:
        if getattr(self.call, "__func__", None) is TelegramClient.call:
            return await asyncio.to_thread(
                self._post_sync, method, payload, timeout, max_attempts=1
            )
        return await self.call(method, payload, timeout=timeout)

    async def send_message_draft(
        self,
        chat_id: int,
        text: str,
        *,
        draft_id: int = 1,
        thread_id: int | None = None,
        parse_mode: str | None = None,
        fallback_message_id: int | None = None,
        fallback_reply_markup: dict[str, Any] | None = None,
    ) -> str:
        """Stream incremental reply text via ``sendMessageDraft`` with automatic fallback.

        On HTTP 404 (per-bot) or HTTP 400 (per-chat), falls back automatically to
        throttled ``editMessageText`` on ``fallback_message_id`` (returning
        ``"fallback_needed"`` if no status/preview message exists yet). Honors
        HTTP 429 ``Retry-After`` per chat without blocking or raising.
        """
        now = time.monotonic()
        if now < self._stream_backoff_until.get(chat_id, 0.0):
            return "backoff"

        clipped = str(text or "")
        if len(clipped) > TG_MAX_CHARS:
            clipped = "…" + clipped[-(TG_MAX_CHARS - 1):]
        if not clipped.strip():
            return "noop"

        # Telegram sendMessageDraft is only supported in private chats (chat_id > 0);
        # avoid wasting a guaranteed HTTP 400 probe in group/supergroup chats.
        use_draft = (
            chat_id > 0
            and not self._draft_unsupported_bot
            and chat_id not in self._draft_unsupported_chats
        )
        if use_draft:
            clamped_draft_id = max(1, min(2_147_483_647, int(draft_id)))
            payload: dict[str, Any] = {
                "chat_id": chat_id,
                "draft_id": clamped_draft_id,
                "text": clipped,
            }
            if thread_id is not None:
                payload["message_thread_id"] = thread_id
            if parse_mode:
                payload["parse_mode"] = parse_mode
            try:
                await self._call_streaming("sendMessageDraft", payload, timeout=10.0)
                return "draft"
            except Exception as exc:
                status_code, retry_after = self._extract_http_error_info(exc)
                if status_code == 429:
                    delay = max(1.0, min(float(retry_after or 3.0), 60.0))
                    self._stream_backoff_until[chat_id] = time.monotonic() + delay
                    log.debug("sendMessageDraft 429 backoff %.1fs for chat %s", delay, chat_id)
                    return "backoff"
                if status_code == 404:
                    self._draft_unsupported_bot = True
                    log.info(
                        "sendMessageDraft returned HTTP 404; falling back to editMessageText for this bot"
                    )
                elif status_code == 400:
                    err_lower = str(exc).lower()
                    # Only permanently disable per-chat drafts when Telegram signals
                    # the feature/method is unsupported for this chat type; transient
                    # 400s (e.g. text/entity/length issues) fall back for this frame only.
                    if any(
                        hint in err_lower
                        for hint in (
                            "not supported",
                            "method not found",
                            "chat not found",
                            "can't be used",
                            "draft",
                            "topic",
                        )
                    ) and "too long" not in err_lower and "parse" not in err_lower:
                        self._draft_unsupported_chats.add(chat_id)
                    log.debug(
                        "sendMessageDraft returned HTTP 400 for chat %s; falling back to editMessageText",
                        chat_id,
                    )
                else:
                    log.debug(
                        "sendMessageDraft non-fatal error: %s", self._redact(str(exc))[:160]
                    )
                    return "error"

        if fallback_message_id is None:
            return "fallback_needed"

        edit_payload: dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": fallback_message_id,
            "text": clipped,
            "disable_web_page_preview": True,
        }
        if fallback_reply_markup is not None:
            edit_payload["reply_markup"] = fallback_reply_markup
        try:
            await self._call_streaming("editMessageText", edit_payload, timeout=10.0)
            return "edit"
        except Exception as exc:
            status_code, retry_after = self._extract_http_error_info(exc)
            if status_code == 429:
                delay = max(1.0, min(float(retry_after or 3.0), 60.0))
                self._stream_backoff_until[chat_id] = time.monotonic() + delay
                log.debug("editMessageText stream 429 backoff %.1fs for chat %s", delay, chat_id)
                return "backoff"
            if "message is not modified" in str(exc).lower():
                return "edit"
            log.debug(
                "editMessageText stream fallback error: %s", self._redact(str(exc))[:160]
            )
            return "error"

    async def call(self, method: str, payload: dict[str, Any] | None = None, timeout: float = 20.0) -> Any:
        return await asyncio.to_thread(self._post_sync, method, payload or {}, timeout)

    async def get_me(self) -> dict[str, Any]:
        return await self.call("getMe", timeout=15.0)

    async def delete_webhook(self, *, drop_pending_updates: bool = False) -> bool:
        """Remove an active webhook so getUpdates long polling can work (HTTP 409 otherwise)."""
        res = await self.call(
            "deleteWebhook", {"drop_pending_updates": bool(drop_pending_updates)}, timeout=15.0
        )
        return bool(res)

    async def set_my_commands(self, commands: list[dict[str, str]]) -> bool:
        """Register the bot's native Telegram '/' command menu."""
        res = await self.call("setMyCommands", {"commands": commands}, timeout=15.0)
        return bool(res)

    async def get_updates(self, offset: int | None, timeout_sec: int) -> list[dict[str, Any]]:
        payload: dict[str, Any] = {
            "timeout": timeout_sec,
            "allowed_updates": ["message", "callback_query"],
        }
        if offset is not None:
            payload["offset"] = offset
        return await self.call("getUpdates", payload, timeout=timeout_sec + 15.0)

    async def send_chat_action(
        self, chat_id: int, action: str = "typing", thread_id: int | None = None
    ) -> None:
        payload: dict[str, Any] = {"chat_id": chat_id, "action": action}
        if thread_id is not None:
            payload["message_thread_id"] = thread_id
        try:
            await self.call("sendChatAction", payload, timeout=10.0)
        except Exception:
            pass

    @staticmethod
    def _encode_multipart(
        fields: dict[str, Any],
        files: dict[str, tuple[str, bytes, str]],
    ) -> tuple[bytes, str]:
        return encode_multipart(fields, files)

    def _post_multipart_sync(
        self,
        method: str,
        fields: dict[str, Any],
        files: dict[str, tuple[str, bytes, str]],
        timeout: float,
    ) -> Any:
        url = f"{self.base_url}/{method}"
        body, content_type = self._encode_multipart(fields, files)
        for attempt in range(3):
            req = urllib.request.Request(
                url,
                data=body,
                headers={"Content-Type": content_type},
                method="POST",
            )
            try:
                with self._opener.open(req, timeout=timeout) as resp:
                    if 300 <= getattr(resp, "status", 200) < 400:
                        raise RuntimeError(
                            f"Telegram HTTP {resp.status} redirect rejected on {method}"
                        )
                    data = json.loads(resp.read().decode("utf-8"))
                if not data.get("ok"):
                    raise RuntimeError(self._redact(f"Telegram API {method} failed: {data}"))
                return data["result"]
            except urllib.error.HTTPError as exc:
                err_body = ""
                try:
                    try:
                        err_body = exc.read().decode("utf-8", "replace")
                    except Exception:
                        err_body = str(exc.reason or "")
                finally:
                    exc.close()
                retry_after: float | None = None
                if exc.code == 429:
                    try:
                        raw_ra = json.loads(err_body).get("parameters", {}).get("retry_after")
                        if raw_ra is not None:
                            retry_after = float(raw_ra)
                    except Exception:
                        pass
                    wait = retry_after if retry_after is not None else 3.0
                    if attempt < 2 and wait <= MAX_INLINE_RETRY_AFTER_SEC:
                        time.sleep(max(0.0, wait) + random.random() * 0.25)
                        continue
                raise TelegramAPIError(
                    self._redact(f"Telegram HTTP {exc.code} on {method}: {err_body}"),
                    status_code=exc.code,
                    retry_after=retry_after,
                    method=method,
                ) from None
            except urllib.error.URLError as exc:
                # Uploads are never idempotent: only retry when the connection
                # failed before Telegram could have received anything.
                if attempt < 2 and is_pre_send_network_error(exc.reason):
                    time.sleep(backoff_delay(attempt))
                    continue
                raise RuntimeError(
                    self._redact(f"Telegram network error on {method}: {exc.reason}")
                ) from None
            except RuntimeError:
                raise
            except Exception as exc:
                raise RuntimeError(
                    self._redact(f"Telegram API {method} error: {exc}")
                ) from None
        raise RuntimeError(f"Telegram API {method} exhausted retries")

    async def call_multipart(
        self,
        method: str,
        fields: dict[str, Any],
        files: dict[str, tuple[str, bytes, str]],
        timeout: float = 45.0,
    ) -> Any:
        return await asyncio.to_thread(self._post_multipart_sync, method, fields, files, timeout)

    async def send_message(
        self,
        chat_id: int,
        text: str,
        reply_to_message_id: int | None = None,
        thread_id: int | None = None,
        parse_mode: str | None = None,
        reply_markup: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "disable_web_page_preview": True,
        }
        if parse_mode:
            payload["parse_mode"] = parse_mode
        if reply_to_message_id is not None:
            payload["reply_to_message_id"] = reply_to_message_id
        if thread_id is not None:
            payload["message_thread_id"] = thread_id
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        try:
            return await self.call("sendMessage", payload, timeout=20.0)
        except Exception as exc:
            err_s = str(exc)
            is_parse = (
                _IS_PARSE_ERROR(err_s)
                if _IS_PARSE_ERROR is not None
                else ("can't parse entities" in err_s.lower() or "parse" in err_s.lower())
            )
            if parse_mode and is_parse:
                log.warning("Telegram HTML parse error; retrying as plain text: %s", err_s[:200])
                payload.pop("parse_mode", None)
                if str(parse_mode).upper() == "HTML":
                    payload["text"] = html_to_plain_text(payload["text"])
                return await self.call("sendMessage", payload, timeout=20.0)
            raise

    async def send_photo(
        self,
        chat_id: int,
        photo_bytes: bytes,
        *,
        filename: str = "image.png",
        content_type: str = "image/png",
        caption: str | None = None,
        reply_to_message_id: int | None = None,
        thread_id: int | None = None,
        parse_mode: str | None = None,
        reply_markup: dict[str, Any] | None = None,
        timeout: float = 45.0,
    ) -> dict[str, Any]:
        fields: dict[str, Any] = {"chat_id": chat_id}
        if caption:
            fields["caption"] = caption[:1024]
        if parse_mode:
            fields["parse_mode"] = parse_mode
        if reply_to_message_id is not None:
            fields["reply_to_message_id"] = reply_to_message_id
        if thread_id is not None:
            fields["message_thread_id"] = thread_id
        if reply_markup is not None:
            fields["reply_markup"] = reply_markup
        files = {"photo": (filename, photo_bytes, content_type)}
        try:
            return await self.call_multipart("sendPhoto", fields, files, timeout=timeout)
        except Exception as exc:
            err_s = str(exc)
            is_parse = (
                _IS_PARSE_ERROR(err_s)
                if _IS_PARSE_ERROR is not None
                else ("can't parse entities" in err_s.lower() or "parse" in err_s.lower())
            )
            if parse_mode and is_parse:
                log.warning("Telegram sendPhoto parse error; retrying as plain text: %s", err_s[:200])
                fields.pop("parse_mode", None)
                if str(parse_mode).upper() == "HTML" and fields.get("caption"):
                    fields["caption"] = html_to_plain_text(fields["caption"])
                return await self.call_multipart("sendPhoto", fields, files, timeout=timeout)
            raise

    async def send_document(
        self,
        chat_id: int,
        doc_bytes: bytes,
        *,
        filename: str = "file.bin",
        content_type: str = "application/octet-stream",
        caption: str | None = None,
        reply_to_message_id: int | None = None,
        thread_id: int | None = None,
        parse_mode: str | None = None,
        reply_markup: dict[str, Any] | None = None,
        timeout: float = 60.0,
    ) -> dict[str, Any]:
        fields: dict[str, Any] = {"chat_id": chat_id}
        if caption:
            fields["caption"] = caption[:1024]
        if parse_mode:
            fields["parse_mode"] = parse_mode
        if reply_to_message_id is not None:
            fields["reply_to_message_id"] = reply_to_message_id
        if thread_id is not None:
            fields["message_thread_id"] = thread_id
        if reply_markup is not None:
            fields["reply_markup"] = reply_markup
        files = {"document": (filename, doc_bytes, content_type)}
        try:
            return await self.call_multipart("sendDocument", fields, files, timeout=timeout)
        except Exception as exc:
            err_s = str(exc)
            is_parse = (
                _IS_PARSE_ERROR(err_s)
                if _IS_PARSE_ERROR is not None
                else ("can't parse entities" in err_s.lower() or "parse" in err_s.lower())
            )
            if parse_mode and is_parse:
                log.warning("Telegram sendDocument parse error; retrying as plain text: %s", err_s[:200])
                fields.pop("parse_mode", None)
                if str(parse_mode).upper() == "HTML" and fields.get("caption"):
                    fields["caption"] = html_to_plain_text(fields["caption"])
                return await self.call_multipart("sendDocument", fields, files, timeout=timeout)
            raise

    async def send_video(
        self,
        chat_id: int,
        video_bytes: bytes,
        *,
        filename: str = "video.mp4",
        content_type: str = "video/mp4",
        caption: str | None = None,
        reply_to_message_id: int | None = None,
        thread_id: int | None = None,
        parse_mode: str | None = None,
        reply_markup: dict[str, Any] | None = None,
        supports_streaming: bool = True,
        timeout: float = 120.0,
    ) -> dict[str, Any]:
        fields: dict[str, Any] = {
            "chat_id": chat_id,
            "supports_streaming": "true" if supports_streaming else "false",
        }
        if caption:
            fields["caption"] = caption[:1024]
        if parse_mode:
            fields["parse_mode"] = parse_mode
        if reply_to_message_id is not None:
            fields["reply_to_message_id"] = reply_to_message_id
        if thread_id is not None:
            fields["message_thread_id"] = thread_id
        if reply_markup is not None:
            fields["reply_markup"] = reply_markup
        files = {"video": (filename, video_bytes, content_type)}
        try:
            return await self.call_multipart("sendVideo", fields, files, timeout=timeout)
        except Exception as exc:
            err_s = str(exc)
            is_parse = (
                _IS_PARSE_ERROR(err_s)
                if _IS_PARSE_ERROR is not None
                else ("can't parse entities" in err_s.lower() or "parse" in err_s.lower())
            )
            if parse_mode and is_parse:
                log.warning("Telegram sendVideo parse error; retrying as plain text: %s", err_s[:200])
                fields.pop("parse_mode", None)
                if str(parse_mode).upper() == "HTML" and fields.get("caption"):
                    fields["caption"] = html_to_plain_text(fields["caption"])
                return await self.call_multipart("sendVideo", fields, files, timeout=timeout)
            raise

    async def edit_message_media(
        self,
        chat_id: int,
        message_id: int,
        photo_bytes: bytes,
        *,
        filename: str = "frame.jpg",
        content_type: str = "image/jpeg",
        caption: str | None = None,
        parse_mode: str | None = None,
        reply_markup: dict[str, Any] | None = None,
        timeout: float = 45.0,
    ) -> dict[str, Any]:
        media_obj: dict[str, Any] = {
            "type": "photo",
            "media": "attach://photo",
        }
        if caption:
            media_obj["caption"] = caption[:1024]
        if parse_mode:
            media_obj["parse_mode"] = parse_mode
        fields: dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "media": media_obj,
        }
        if reply_markup is not None:
            fields["reply_markup"] = reply_markup
        files = {"photo": (filename, photo_bytes, content_type)}
        return await self.call_multipart("editMessageMedia", fields, files, timeout=timeout)

    async def edit_message_caption(
        self,
        chat_id: int,
        message_id: int,
        caption: str,
        *,
        reply_markup: dict[str, Any] | None = None,
        timeout: float = 15.0,
    ) -> None:
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "caption": caption[:1024],
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        try:
            await self.call("editMessageCaption", payload, timeout=timeout)
        except Exception as exc:
            if "message is not modified" not in str(exc).lower():
                log.debug("editMessageCaption ignored: %s", str(exc)[:160])

    async def delete_message(self, chat_id: int, message_id: int) -> None:
        try:
            await self.call(
                "deleteMessage", {"chat_id": chat_id, "message_id": message_id}, timeout=10.0
            )
        except Exception:
            pass

    async def edit_message(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        *,
        reply_markup: dict[str, Any] | None = None,
    ) -> bool:
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
            "disable_web_page_preview": True,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        try:
            await self.call("editMessageText", payload, timeout=10.0)
            return True
        except Exception as exc:
            err = str(exc).lower()
            if any(
                marker in err
                for marker in (
                    "message is not modified",
                    "message to edit not found",
                    "message can't be edited",
                )
            ):
                return True
            log.debug("editMessageText failed: %s", str(exc)[:160])
            return False

    async def answer_callback_query(
        self, callback_query_id: str, text: str | None = None, show_alert: bool = False
    ) -> None:
        """Acknowledge a button tap so the Telegram client stops its spinner."""
        payload: dict[str, Any] = {"callback_query_id": callback_query_id}
        if text:
            payload["text"] = text
            payload["show_alert"] = show_alert
        try:
            await self.call("answerCallbackQuery", payload, timeout=10.0)
        except Exception as exc:
            log.debug("answerCallbackQuery failed: %s", exc)

    async def clear_inline_keyboard(self, chat_id: int, message_id: int) -> None:
        """Remove the inline buttons from an already-sent message."""
        try:
            await self.call(
                "editMessageReplyMarkup",
                {"chat_id": chat_id, "message_id": message_id, "reply_markup": {"inline_keyboard": []}},
                timeout=10.0,
            )
        except Exception as exc:
            log.debug("editMessageReplyMarkup failed: %s", exc)

    def _download_sync(self, file_path: str, timeout: float, limit: int = MAX_IMAGE_BYTES) -> bytes:
        url = f"{self.file_base_url}/{urllib.parse.quote(file_path)}"
        req = urllib.request.Request(url, method="GET")
        try:
            with self._opener.open(req, timeout=timeout) as resp:
                if 300 <= getattr(resp, "status", 200) < 400:
                    raise RuntimeError(f"Telegram HTTP {resp.status} redirect rejected on file download")
                return resp.read(limit + 1)
        except urllib.error.HTTPError as exc:
            try:
                raise RuntimeError(
                    self._redact(f"Telegram HTTP {exc.code} on file download")
                ) from None
            finally:
                exc.close()
        except urllib.error.URLError as exc:
            raise RuntimeError(
                self._redact(f"Telegram network error on file download: {exc.reason}")
            ) from None
        except RuntimeError:
            raise
        except Exception as exc:
            raise RuntimeError(
                self._redact(f"Telegram file download error: {exc}")
            ) from None

    async def download_file_by_id(
        self, file_id: str, max_bytes: int = MAX_IMAGE_BYTES
    ) -> tuple[str, bytes]:
        info = await self.call("getFile", {"file_id": file_id}, timeout=15.0)
        file_path = info["file_path"]
        data = await asyncio.to_thread(self._download_sync, file_path, 120.0, max_bytes)
        return Path(file_path).name, data


__all__ = [
    "DEFAULT_TELEGRAM_API_HOSTS",
    "INBOX_SAFE_NAME_RE",
    "JsonLogFormatter",
    "MAX_IMAGE_BYTES",
    "TG_MAX_CHARS",
    "TelegramAPIError",
    "TelegramClient",
    "TokenRedactingFilter",
    "_FENCE_SPLIT_TEXT",
    "_HOST_LABEL_RE",
    "_IS_PARSE_ERROR",
    "_MD_TO_HTML",
    "_KeepAliveHTTPHandler",
    "_KeepAliveHTTPSHandler",
    "_KeepAlivePool",
    "_NoRedirectHandler",
    "_PooledHTTPResponse",
    "_TG_BOT_TOKEN_RE",
    "_TG_BOT_URL_TOKEN_RE",
    "_ensure_dynamic_credentials_shim",
    "_load_telegram_bot_helpers",
    "configure_logging",
    "html_to_plain_text",
    "encode_multipart",
    "redact_secrets",
    "render_telegram_chunk",
    "sanitize_inbox_filename",
    "split_telegram_text",
    "validate_telegram_api_base",
]
