"""Offline tests for the keep-alive Telegram HTTP connection pool (tg_api).

Uses a local HTTP/1.1 server to verify that:
1. Sequential Bot API calls reuse one TCP connection.
2. A server-closed idle connection is retried once transparently.
3. A response that was not read to the end is never put back into rotation.
4. Concurrent calls each get their own connection and all succeed.
"""

from __future__ import annotations

import http.server
import json
import sys
import threading
import unittest
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

GATEWAY_DIR = Path(__file__).resolve().parent.parent
if str(GATEWAY_DIR) not in sys.path:
    sys.path.insert(0, str(GATEWAY_DIR))

import tg_api  # noqa: E402

TOKEN = "123456:KEEPALIVE_TEST_TOKEN_ABCDEFG"


class _Server:
    def __init__(self, *, close_after_each: bool = False) -> None:
        self.connections: list[tuple[str, int]] = []
        self.requests: list[str] = []
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self) -> None:
                super().setup()
                outer.connections.append(self.client_address)

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0") or 0)
                self.rfile.read(length)
                outer.requests.append(self.path)
                if self.path.endswith("/bigBody"):
                    body = b'{"ok": true, "result": "' + b"x" * 65536 + b'"}'
                else:
                    body = json.dumps({"ok": True, "result": {"path": self.path}}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                if close_after_each:
                    # Simulate an idle-timeout close without advertising it.
                    self.close_connection = True

            def log_message(self, format, *args):  # noqa: A002
                pass

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.httpd.daemon_threads = True
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.httpd.server_port}"

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()


class KeepAlivePoolTests(unittest.TestCase):
    def _client(self, server: _Server) -> tg_api.TelegramClient:
        return tg_api.TelegramClient(TOKEN, server.base, allow_insecure_localhost=True)

    def test_sequential_calls_reuse_one_connection(self) -> None:
        server = _Server()
        self.addCleanup(server.close)
        client = self._client(server)
        for i in range(5):
            result = client._post_sync("getMe", {"i": i}, timeout=5.0)
            self.assertTrue(result["path"].endswith("/getMe"))
        self.assertEqual(len(server.requests), 5)
        self.assertEqual(len(server.connections), 1)

    def test_server_closed_idle_connection_is_retried(self) -> None:
        server = _Server(close_after_each=True)
        self.addCleanup(server.close)
        client = self._client(server)
        for i in range(3):
            result = client._post_sync("sendMessage", {"i": i}, timeout=5.0, max_attempts=1)
            self.assertTrue(result["path"].endswith("/sendMessage"))
        # Every request reached the server exactly once (no duplicates).
        self.assertEqual(len(server.requests), 3)

    def test_partially_read_response_is_not_reused(self) -> None:
        server = _Server()
        self.addCleanup(server.close)
        client = self._client(server)
        req = urllib.request.Request(
            f"{server.base}/bot{TOKEN}/bigBody", data=b"{}", method="POST",
            headers={"Content-Type": "application/json"},
        )
        with client._opener.open(req, timeout=5.0) as resp:
            resp.read(10)  # deliberately leave most of the body unread
        result = client._post_sync("getMe", {}, timeout=5.0)
        self.assertTrue(result["path"].endswith("/getMe"))
        self.assertEqual(len(server.connections), 2)

    def test_concurrent_calls_succeed(self) -> None:
        server = _Server()
        self.addCleanup(server.close)
        client = self._client(server)
        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(
                lambda i: client._post_sync("getMe", {"i": i}, timeout=5.0), range(24)
            ))
        self.assertEqual(len(results), 24)
        self.assertEqual(len(server.requests), 24)
        self.assertLessEqual(len(server.connections), 24)


if __name__ == "__main__":
    unittest.main()
