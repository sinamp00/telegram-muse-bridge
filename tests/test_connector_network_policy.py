"""Network retry policy of the custom.telegram-bot connector helper (offline)."""

import errno
import importlib.util
import json
import socket
import sys
import tempfile
import types
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parent.parent


def load_tb():
    mock_dc = types.ModuleType("dynamic_credentials")
    mock_dc.dynamic_credential_entry = lambda name: {"surrogate": "hsurr:TEST"}
    mock_dc.read_json_response = lambda resp: json.loads(resp.read().decode("utf-8"))
    sys.modules["dynamic_credentials"] = mock_dc
    spec = importlib.util.spec_from_file_location(
        "telegram_bot_netpolicy",
        str(REPO / "custom-connectors/custom.telegram-bot/bin/telegram_bot.py"),
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Resp:
    def __init__(self, body):
        self._raw = json.dumps(body).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *_a):
        return None

    def read(self):
        return self._raw


class ConnectorNetworkPolicyTest(unittest.TestCase):
    def setUp(self):
        self.tb = load_tb()
        self.calls = []
        self.effects = []
        sleeper = mock.patch.object(self.tb.time, "sleep")
        self.sleep = sleeper.start()
        self.addCleanup(sleeper.stop)
        tb = self.tb
        outer = self

        class _Opener:
            def open(self, request, timeout=None):
                outer.calls.append((request.full_url.rsplit("/", 1)[-1], timeout))
                effect = outer.effects.pop(0) if outer.effects else None
                if effect is not None:
                    raise effect
                return _Resp({"ok": True, "result": {"message_id": 5}})

        builder = mock.patch.object(tb.urllib.request, "build_opener", lambda *a: _Opener())
        builder.start()
        self.addCleanup(builder.stop)

    def test_send_message_is_not_resent_after_read_timeout(self):
        self.effects = [TimeoutError("read timed out")]
        with self.assertRaises(TimeoutError):
            self.tb.call("sendMessage", {"chat_id": 1, "text": "hi"})
        self.assertEqual(len(self.calls), 1, "a retry here could double-send")

    def test_send_message_is_not_resent_after_reset(self):
        self.effects = [urllib.error.URLError(ConnectionResetError(errno.ECONNRESET, "reset"))]
        with self.assertRaises(urllib.error.URLError):
            self.tb.call("sendMessage", {"chat_id": 1, "text": "hi"})
        self.assertEqual(len(self.calls), 1)

    def test_send_message_retries_pre_send_failures(self):
        self.effects = [
            urllib.error.URLError(socket.gaierror(socket.EAI_AGAIN, "dns")),
            urllib.error.URLError(ConnectionRefusedError(errno.ECONNREFUSED, "refused")),
        ]
        result = self.tb.call("sendMessage", {"chat_id": 1, "text": "hi"})
        self.assertTrue(result["ok"])
        self.assertEqual(len(self.calls), 3)

    def test_idempotent_method_retries_timeouts_with_jittered_backoff(self):
        self.effects = [TimeoutError(), TimeoutError()]
        self.assertTrue(self.tb.call("getMe")["ok"])
        self.assertEqual(len(self.calls), 3)
        delays = [c.args[0] for c in self.sleep.call_args_list]
        self.assertTrue(0.5 <= delays[0] <= 1.0, delays)
        self.assertTrue(1.0 <= delays[1] <= 2.0, delays)

    def test_get_updates_socket_timeout_outlasts_long_poll(self):
        self.tb.call("getUpdates", {"timeout": 50}, retries=0)
        self.assertEqual(self.calls[-1][1], 60)
        self.tb.call("getUpdates", {"timeout": 0}, retries=0)
        self.assertEqual(self.calls[-1][1], 35)
        self.tb.call("sendChatAction", {"chat_id": 1, "action": "typing"})
        self.assertEqual(self.calls[-1][1], 35)

    def test_upload_not_resent_after_timeout_but_retried_after_dns(self):
        with tempfile.NamedTemporaryFile(suffix=".txt") as fh:
            fh.write(b"x")
            fh.flush()
            self.effects = [TimeoutError("timed out")]
            with self.assertRaises(TimeoutError):
                self.tb.call_multipart("sendDocument", {"chat_id": 1}, "document", fh.name)
            self.assertEqual(len(self.calls), 1)

            self.calls.clear()
            self.effects = [urllib.error.URLError(socket.gaierror(socket.EAI_AGAIN, "dns"))]
            self.assertTrue(
                self.tb.call_multipart("sendDocument", {"chat_id": 1}, "document", fh.name)["ok"]
            )
            self.assertEqual(len(self.calls), 2)


if __name__ == "__main__":
    unittest.main()
