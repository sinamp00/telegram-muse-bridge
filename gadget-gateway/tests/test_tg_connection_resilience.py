#!/usr/bin/env python3
"""Offline tests for Telegram connection resilience.

Covers the retry policy in ``TelegramClient._post_sync`` / multipart uploads
(jittered backoff, retryable vs non-retryable errors, 429 ``retry_after``),
loopback Bot API servers bypassing environment proxies, and the gateway poll
loop's backoff, 409-webhook recovery and prompt shutdown.
"""

from __future__ import annotations

import asyncio
import errno
import http.server
import json
import os
import socket
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))

import tg_api  # noqa: E402
import tg_muse_ondemand_gateway as gw  # noqa: E402
from test_p1_telegram_ux import _make_gateway  # noqa: E402

TOKEN = "123456:RESILIENCE_TEST_TOKEN"


class _ScriptedServer:
    """Local Bot API stub answering POSTs from a scripted list of (status, body)."""

    def __init__(self, script: list[tuple[int, dict]]) -> None:
        self.script = list(script)
        self.requests: list[str] = []
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0") or 0)
                if length:
                    self.rfile.read(length)
                outer.requests.append(self.path.rsplit("/", 1)[-1])
                status, body = (
                    outer.script.pop(0) if outer.script else (200, {"ok": True, "result": True})
                )
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *_a) -> None:
                pass

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.httpd.daemon_threads = True
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.httpd.server_address[1]}"

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()


class BackoffHelperTests(unittest.TestCase):
    def test_backoff_delay_is_jittered_bounded_and_capped(self) -> None:
        for attempt in range(8):
            expected = min(4.0, 0.5 * 2**attempt)
            lo = tg_api.backoff_delay(attempt, base=0.5, cap=4.0, rng=lambda: 0.0)
            hi = tg_api.backoff_delay(attempt, base=0.5, cap=4.0, rng=lambda: 1.0)
            self.assertAlmostEqual(lo, expected / 2)
            self.assertAlmostEqual(hi, expected)
        self.assertLessEqual(tg_api.backoff_delay(50, base=1.0, cap=30.0), 30.0)

    def test_pre_send_error_classification(self) -> None:
        pre = [
            socket.gaierror(socket.EAI_AGAIN, "Temporary failure in name resolution"),
            ConnectionRefusedError(errno.ECONNREFUSED, "refused"),
            OSError(errno.ENETUNREACH, "Network is unreachable"),
            urllib.error.URLError(ConnectionRefusedError(errno.ECONNREFUSED, "refused")),
        ]
        for exc in pre:
            self.assertTrue(tg_api.is_pre_send_network_error(exc), exc)
        ambiguous = [
            TimeoutError("timed out"),
            ConnectionResetError(errno.ECONNRESET, "reset"),
            BrokenPipeError(errno.EPIPE, "pipe"),
            None,
            "timed out",
        ]
        for exc in ambiguous:
            self.assertFalse(tg_api.is_pre_send_network_error(exc), exc)


class PostSyncRetryPolicyTests(unittest.TestCase):
    def setUp(self) -> None:
        sleeper = mock.patch.object(tg_api.time, "sleep")
        self.sleep = sleeper.start()
        self.addCleanup(sleeper.stop)

    def _client(self, base: str) -> tg_api.TelegramClient:
        client = tg_api.TelegramClient(TOKEN, base, allow_insecure_localhost=True)
        self.addCleanup(client.close)
        return client

    def _server(self, script: list[tuple[int, dict]]) -> _ScriptedServer:
        server = _ScriptedServer(script)
        self.addCleanup(server.close)
        return server

    def test_idempotent_method_retries_5xx_with_backoff(self) -> None:
        server = self._server([(502, {"ok": False}), (503, {"ok": False})])
        result = self._client(server.base)._post_sync("getMe", {}, timeout=5.0)
        self.assertTrue(result)
        self.assertEqual(server.requests, ["getMe"] * 3)
        self.assertEqual(self.sleep.call_count, 2)

    def test_non_idempotent_send_never_retries_5xx(self) -> None:
        server = self._server([(502, {"ok": False})])
        with self.assertRaises(tg_api.TelegramAPIError) as ctx:
            self._client(server.base)._post_sync("sendMessage", {"chat_id": 1}, timeout=5.0)
        self.assertEqual(ctx.exception.status_code, 502)
        self.assertEqual(server.requests, ["sendMessage"])

    def test_get_updates_5xx_is_left_to_poll_loop(self) -> None:
        server = self._server([(502, {"ok": False})])
        with self.assertRaises(tg_api.TelegramAPIError):
            self._client(server.base)._post_sync("getUpdates", {"timeout": 0}, timeout=5.0)
        self.assertEqual(server.requests, ["getUpdates"])

    def test_429_sleeps_full_retry_after_then_succeeds(self) -> None:
        server = self._server([(429, {"ok": False, "parameters": {"retry_after": 20}})])
        result = self._client(server.base)._post_sync("sendMessage", {"chat_id": 1}, timeout=5.0)
        self.assertTrue(result)
        self.assertEqual(server.requests, ["sendMessage"] * 2)
        waited = self.sleep.call_args[0][0]
        self.assertGreaterEqual(waited, 20.0)  # old code capped at 15s and retried early

    def test_long_flood_wait_raises_immediately_with_retry_after(self) -> None:
        server = self._server([(429, {"ok": False, "parameters": {"retry_after": 120}})])
        with self.assertRaises(tg_api.TelegramAPIError) as ctx:
            self._client(server.base)._post_sync("sendMessage", {"chat_id": 1}, timeout=5.0)
        self.assertEqual(ctx.exception.status_code, 429)
        self.assertEqual(ctx.exception.retry_after, 120.0)
        self.assertEqual(server.requests, ["sendMessage"])
        self.sleep.assert_not_called()

    def _client_with_open(self, effects: list) -> tuple[tg_api.TelegramClient, list]:
        client = tg_api.TelegramClient(TOKEN)
        self.addCleanup(client.close)
        calls: list = []

        class _Resp:
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *_a):
                return None

            def read(self):
                return b'{"ok": true, "result": {"message_id": 9}}'

        def fake_open(req, timeout=None):
            calls.append(req.full_url.rsplit("/", 1)[-1])
            effect = effects.pop(0) if effects else None
            if effect is not None:
                raise effect
            return _Resp()

        client._opener.open = fake_open  # type: ignore[method-assign]
        return client, calls

    def test_send_retries_dns_and_refused_connects(self) -> None:
        client, calls = self._client_with_open(
            [
                urllib.error.URLError(socket.gaierror(socket.EAI_AGAIN, "dns")),
                urllib.error.URLError(ConnectionRefusedError(errno.ECONNREFUSED, "refused")),
            ]
        )
        result = client._post_sync("sendMessage", {"chat_id": 1}, timeout=5.0)
        self.assertEqual(result, {"message_id": 9})
        self.assertEqual(len(calls), 3)

    def test_send_does_not_retry_ambiguous_post_write_failures(self) -> None:
        for exc in (
            urllib.error.URLError(TimeoutError("timed out")),
            urllib.error.URLError(ConnectionResetError(errno.ECONNRESET, "reset")),
            TimeoutError("read timed out"),
        ):
            with self.subTest(exc=exc):
                client, calls = self._client_with_open([exc])
                with self.assertRaises(RuntimeError):
                    client._post_sync("sendMessage", {"chat_id": 1}, timeout=5.0)
                self.assertEqual(len(calls), 1, "a duplicate message could be sent")

    def test_idempotent_method_retries_ambiguous_failures(self) -> None:
        client, calls = self._client_with_open(
            [urllib.error.URLError(ConnectionResetError(errno.ECONNRESET, "reset")), TimeoutError()]
        )
        client._post_sync("editMessageText", {"chat_id": 1}, timeout=5.0)
        self.assertEqual(len(calls), 3)

    def test_max_attempts_one_never_retries(self) -> None:
        client, calls = self._client_with_open(
            [urllib.error.URLError(socket.gaierror(socket.EAI_AGAIN, "dns"))]
        )
        with self.assertRaises(RuntimeError):
            client._post_sync("sendMessage", {"chat_id": 1}, timeout=5.0, max_attempts=1)
        self.assertEqual(len(calls), 1)

    def test_multipart_429_raises_typed_error_and_dns_is_retried(self) -> None:
        server = self._server([(429, {"ok": False, "parameters": {"retry_after": 90}})])
        client = self._client(server.base)
        with self.assertRaises(tg_api.TelegramAPIError) as ctx:
            client._post_multipart_sync(
                "sendDocument", {"chat_id": 1}, {"document": ("a.txt", b"x", "text/plain")}, 5.0
            )
        self.assertEqual(ctx.exception.retry_after, 90.0)
        self.assertEqual(server.requests, ["sendDocument"])

        client2, calls = self._client_with_open(
            [urllib.error.URLError(socket.gaierror(socket.EAI_AGAIN, "dns"))]
        )
        client2._post_multipart_sync(
            "sendDocument", {"chat_id": 1}, {"document": ("a.txt", b"x", "text/plain")}, 5.0
        )
        self.assertEqual(len(calls), 2)

        client3, calls3 = self._client_with_open([urllib.error.URLError(TimeoutError())])
        with self.assertRaises(RuntimeError):
            client3._post_multipart_sync(
                "sendDocument", {"chat_id": 1}, {"document": ("a.txt", b"x", "text/plain")}, 5.0
            )
        self.assertEqual(len(calls3), 1, "an upload must not be re-sent after a timeout")


class LoopbackProxyBypassTests(unittest.TestCase):
    def test_local_bot_api_server_ignores_environment_proxy(self) -> None:
        server = _ScriptedServer([])
        self.addCleanup(server.close)
        bogus = "http://127.0.0.1:9"  # discard port: nothing listens there
        env = {"HTTP_PROXY": bogus, "HTTPS_PROXY": bogus, "http_proxy": bogus, "https_proxy": bogus}
        with mock.patch.dict(os.environ, env):
            client = tg_api.TelegramClient(TOKEN, server.base, allow_insecure_localhost=True)
            self.addCleanup(client.close)
            self.assertTrue(client._post_sync("getMe", {}, timeout=5.0))


class _PollTelegram:
    def __init__(self, me_errors: list[BaseException], update_errors: list[BaseException]) -> None:
        self.me_errors = list(me_errors)
        self.update_errors = list(update_errors)
        self.get_updates_calls = 0
        self.deleted: list[bool] = []

    async def get_me(self) -> dict:
        if self.me_errors:
            raise self.me_errors.pop(0)
        return {"id": 42, "username": "demo_bot"}

    async def get_updates(self, offset, timeout_sec) -> list:
        self.get_updates_calls += 1
        if self.update_errors:
            raise self.update_errors.pop(0)
        await asyncio.sleep(0.01)
        return []

    async def delete_webhook(self, *, drop_pending_updates: bool = False) -> bool:
        self.deleted.append(drop_pending_updates)
        return True


def _api_error(status: int, text: str, retry_after: float | None = None) -> tg_api.TelegramAPIError:
    return tg_api.TelegramAPIError(
        f"Telegram HTTP {status} on getUpdates: {text}",
        status_code=status,
        retry_after=retry_after,
        method="getUpdates",
    )


class PollLoopResilienceTests(unittest.IsolatedAsyncioTestCase):
    def test_poll_error_delay_policy(self) -> None:
        delay = gw.Gateway._poll_error_delay(RuntimeError("net"), 0, 30.0)
        self.assertGreaterEqual(delay, 0.5)
        self.assertLessEqual(delay, 1.0)
        self.assertLessEqual(gw.Gateway._poll_error_delay(RuntimeError("net"), 40, 30.0), 30.0)
        self.assertGreaterEqual(
            gw.Gateway._poll_error_delay(_api_error(429, "Too Many", 45), 0, 30.0), 45.0
        )
        self.assertGreaterEqual(
            gw.Gateway._poll_error_delay(_api_error(401, "Unauthorized"), 0, 30.0),
            gw.POLL_AUTH_FAILURE_DELAY_SEC,
        )

    def test_poll_timeout_is_clamped_to_positive(self) -> None:
        raw = json.loads((HERE.parent / "config.template.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory() as tmp:
            for value, expected in ((0, 1), (-5, 1), (25, 25)):
                raw["poll_timeout_sec"] = value
                path = Path(tmp) / "cfg.json"
                path.write_text(json.dumps(raw), encoding="utf-8")
                cfg = gw.load_config(path, check_permissions=False)
                self.assertEqual(cfg.poll_timeout_sec, expected)

    async def _run_poll(self, tg: _PollTelegram, *, settle: float) -> tuple[list[float], float]:
        with tempfile.TemporaryDirectory() as tmp:
            gateway, rt, _fake = _make_gateway(Path(tmp))
            rt.tg = tg
            gateway._sync_bot_commands = mock.AsyncMock()  # type: ignore[method-assign]
            waits: list[float] = []
            real_wait = gateway._wait_stop

            async def recording_wait(delay: float) -> None:
                waits.append(delay)
                await real_wait(min(delay, 0.01))

            gateway._wait_stop = recording_wait  # type: ignore[method-assign]
            task = asyncio.create_task(gateway._poll_account(rt))
            await asyncio.sleep(settle)
            gateway.stop_event.set()
            start = time.monotonic()
            await asyncio.wait_for(task, timeout=5.0)
            return waits, time.monotonic() - start

    async def test_get_me_failures_back_off_exponentially(self) -> None:
        tg = _PollTelegram([RuntimeError("dns")] * 4, [])
        waits, _ = await self._run_poll(tg, settle=0.3)
        self.assertGreaterEqual(len(waits), 4)
        self.assertLess(waits[0], waits[3])
        self.assertGreater(tg.get_updates_calls, 0)

    async def test_webhook_conflict_deletes_webhook_and_keeps_polling(self) -> None:
        tg = _PollTelegram(
            [],
            [_api_error(409, "Conflict: can't use getUpdates method while webhook is active")],
        )
        waits, _ = await self._run_poll(tg, settle=0.2)
        self.assertEqual(tg.deleted, [False])  # never drops pending updates
        self.assertEqual(waits, [])
        self.assertGreaterEqual(tg.get_updates_calls, 2)

    async def test_persistent_webhook_conflict_does_not_spin(self) -> None:
        tg = _PollTelegram(
            [], [_api_error(409, "Conflict: webhook is active")] * 10
        )
        waits, _ = await self._run_poll(tg, settle=0.3)
        self.assertLessEqual(len(tg.deleted), 3)
        self.assertGreater(len(waits), 0)

    async def test_429_on_get_updates_honors_retry_after(self) -> None:
        tg = _PollTelegram([], [_api_error(429, "Too Many Requests", 7)])
        waits, _ = await self._run_poll(tg, settle=0.2)
        self.assertGreaterEqual(waits[0], 7.0)

    async def test_shutdown_interrupts_get_me_backoff_promptly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gateway, rt, _fake = _make_gateway(Path(tmp))
            rt.tg = _PollTelegram([RuntimeError("down")] * 100, [])
            task = asyncio.create_task(gateway._poll_account(rt))
            await asyncio.sleep(0.05)
            start = time.monotonic()
            gateway.stop_event.set()
            await asyncio.wait_for(task, timeout=2.0)
            self.assertLess(time.monotonic() - start, 1.0)


class WebWakeTransientErrorTests(unittest.IsolatedAsyncioTestCase):
    async def test_dns_failure_is_retried_not_fatal(self) -> None:
        import muse_web_wake

        replies: list = [
            socket.gaierror(socket.EAI_AGAIN, "Temporary failure in name resolution"),
            {"vm_state": "RUNNING", "vm_id": "vm-1"},
        ]

        async def request(*_args):
            item = replies.pop(0)
            if isinstance(item, BaseException):
                raise item
            return item

        with mock.patch.object(muse_web_wake.asyncio, "sleep", mock.AsyncMock()):
            await muse_web_wake.wake_loop("demo", request)
        self.assertEqual(replies, [])


if __name__ == "__main__":
    unittest.main()
