"""Offline tests for always-on (keep_awake) mode.

Covers:
1. Config parsing: ``keep_awake`` from ``defaults`` and per-account override.
2. The cross-channel ``keep_awake`` lease blocks idle sleep for every process
   sharing the ledger, and is released when the mode is turned off.
3. ``/keepawake on|off|default`` runtime toggle, allowlist enforcement, and
   ``/sleep`` refusal while always-on.
4. Prewarm failure backoff so a suspended VM is not hammered.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

GATEWAY_DIR = Path(__file__).resolve().parent.parent
TESTS_DIR = Path(__file__).resolve().parent
for _p in (GATEWAY_DIR, TESTS_DIR):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import runtime_lease  # noqa: E402
import tg_muse_ondemand_gateway as gw  # noqa: E402
from test_p1_telegram_ux import _make_gateway  # noqa: E402


class KeepAwakeConfigTests(unittest.TestCase):
    def test_template_default_is_off(self) -> None:
        cfg = gw.load_config(GATEWAY_DIR / "config.template.json", check_permissions=False)
        for acc in cfg.accounts:
            self.assertFalse(acc.keep_awake)

    def test_defaults_and_per_account_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = Path(tmp) / "config.json"
            raw = {
                "allowed_user_ids": [1001],
                "defaults": {"keep_awake": True},
                "accounts": [
                    {
                        "name": "acc1",
                        "bot_token": "111:TOKEN_A_ABCDEFGHIJKLMNOPQRST",
                        "socket_path": "/tmp/a.sock",
                        "systemd_unit": "musegadget@a.service",
                    },
                    {
                        "name": "acc2",
                        "bot_token": "222:TOKEN_B_ABCDEFGHIJKLMNOPQRST",
                        "socket_path": "/tmp/b.sock",
                        "systemd_unit": "musegadget@b.service",
                        "keep_awake": False,
                    },
                ],
            }
            cfg_path.write_text(json.dumps(raw), encoding="utf-8")
            os.chmod(cfg_path, 0o600)
            loaded = gw.load_config(cfg_path)
            self.assertTrue(loaded.accounts[0].keep_awake)
            self.assertFalse(loaded.accounts[1].keep_awake)

    def test_keep_awake_lease_is_sleep_blocking(self) -> None:
        self.assertIn(runtime_lease.LEASE_KEEP_AWAKE, runtime_lease.SLEEP_BLOCKING_KINDS)

    def test_strict_boolean_validation_rejects_string_false(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = Path(tmp) / "config.json"
            raw = {
                "allowed_user_ids": [1001],
                "accounts": [
                    {
                        "name": "acc1",
                        "bot_token": "111:TOKEN_A_ABCDEFGHIJKLMNOPQRST",
                        "socket_path": "/tmp/a.sock",
                        "systemd_unit": "musegadget@a.service",
                        "keep_awake": "false",
                    }
                ],
            }
            cfg_path.write_text(json.dumps(raw), encoding="utf-8")
            os.chmod(cfg_path, 0o600)
            with self.assertRaises(ValueError):
                gw.load_config(cfg_path)


class KeepAwakeRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_lease_blocks_sleep_and_is_released(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gateway, rt, _tg = _make_gateway(Path(tmp))
            calls: list[int] = []

            async def fake_ensure_awake() -> tuple[bool, bool]:
                calls.append(1)
                return True, True

            rt.ensure_awake = fake_ensure_awake  # type: ignore[method-assign]
            try:
                rt.keep_awake_override = True
                await gateway._maintain_keep_awake(rt)
                self.assertIsNotNone(rt.keep_awake_holder)
                await rt.keep_awake_task
                self.assertEqual(calls, [1])

                blockers = gateway.lease_store.sleep_blockers(
                    rt.cfg.name, open_turns_checker=lambda _a: 0
                )
                self.assertTrue(any("keep_awake" in b for b in blockers), blockers)

                # A second tick keeps the same holder (heartbeat, not re-acquire).
                holder = rt.keep_awake_holder
                await gateway._maintain_keep_awake(rt)
                self.assertEqual(rt.keep_awake_holder, holder)
                await rt.keep_awake_task

                rt.keep_awake_override = False
                await gateway._maintain_keep_awake(rt)
                self.assertIsNone(rt.keep_awake_holder)
                blockers = gateway.lease_store.sleep_blockers(
                    rt.cfg.name, open_turns_checker=lambda _a: 0
                )
                self.assertFalse(any("keep_awake" in b for b in blockers), blockers)
            finally:
                await gateway._release_keep_awake(rt)
                gateway.store.close()
                gateway.lease_store.close()

    async def test_release_awaits_cancelled_prewarm_before_releasing_lease(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gateway, rt, _tg = _make_gateway(Path(tmp))
            started = asyncio.Event()
            cleanup_done = False

            async def blocking_ensure_awake() -> tuple[bool, bool]:
                nonlocal cleanup_done
                started.set()
                try:
                    await asyncio.sleep(60)
                    return True, True
                finally:
                    await asyncio.sleep(0.02)
                    cleanup_done = True

            rt.ensure_awake = blocking_ensure_awake  # type: ignore[method-assign]
            try:
                rt.keep_awake_override = True
                await gateway._maintain_keep_awake(rt)
                await asyncio.wait_for(started.wait(), timeout=2.0)
                await gateway._release_keep_awake(rt)
                self.assertTrue(cleanup_done)
                self.assertIsNone(rt.keep_awake_task)
                self.assertIsNone(rt.keep_awake_holder)
            finally:
                gateway.store.close()
                gateway.lease_store.close()

    async def test_dynamic_ttl_scales_with_watchdog_interval(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gateway, _rt, _tg = _make_gateway(Path(tmp))
            try:
                gateway.cfg.watchdog_interval_sec = 10
                self.assertEqual(gateway._keep_awake_lease_ttl_sec(), runtime_lease.DEFAULT_KEEP_AWAKE_LEASE_TTL_SEC)
                gateway.cfg.watchdog_interval_sec = 60
                self.assertEqual(gateway._keep_awake_lease_ttl_sec(), 180.0)
            finally:
                gateway.store.close()
                gateway.lease_store.close()

    async def test_prewarm_failure_backs_off(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gateway, rt, _tg = _make_gateway(Path(tmp))
            calls: list[int] = []

            async def failing_ensure_awake() -> tuple[bool, bool]:
                calls.append(1)
                raise TimeoutError("vm suspended")

            rt.ensure_awake = failing_ensure_awake  # type: ignore[method-assign]
            try:
                rt.keep_awake_override = True
                await gateway._maintain_keep_awake(rt)
                await rt.keep_awake_task
                self.assertEqual(rt.keep_awake_failures, 1)
                self.assertGreater(rt.keep_awake_retry_at, time.monotonic() + 20)

                # Within the backoff window no new prewarm is scheduled.
                await gateway._maintain_keep_awake(rt)
                await asyncio.sleep(0)
                self.assertEqual(len(calls), 1)
            finally:
                await gateway._release_keep_awake(rt)
                gateway.store.close()
                gateway.lease_store.close()

    async def test_keepawake_command_toggle_and_sleep_refusal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gateway, rt, tg = _make_gateway(Path(tmp))

            async def fake_ensure_awake() -> tuple[bool, bool]:
                return True, False

            rt.ensure_awake = fake_ensure_awake  # type: ignore[method-assign]
            try:
                self.assertFalse(rt.keep_awake)
                handled = await gateway._handle_command(
                    rt, "/keepawake on", 1001, None, 1, sender_user_id=1001
                )
                self.assertTrue(handled)
                self.assertTrue(rt.keep_awake)
                self.assertIn("开启", tg.sent_messages[-1]["text"])

                # With web_wake_profile configured, reply warns about Chromium/VM cost
                rt.cfg.web_wake_profile = "muse-wake-demo"
                await gateway._handle_command(rt, "/keepawake on", 1001, None, 10, sender_user_id=1001)
                self.assertIn("Web Wake", tg.sent_messages[-1]["text"])

                handled = await gateway._handle_command(rt, "/sleep", 1001, None, 2, sender_user_id=1001)
                self.assertTrue(handled)
                self.assertIn("/keepawake off", tg.sent_messages[-1]["text"])

                await gateway._handle_command(rt, "/keepawake off", 1001, None, 3, sender_user_id=1001)
                self.assertFalse(rt.keep_awake)
                self.assertIsNone(rt.keep_awake_holder)

                await gateway._handle_command(rt, "/keepawake default", 1001, None, 4, sender_user_id=1001)
                self.assertIsNone(rt.keep_awake_override)

                await gateway._handle_command(rt, "/keepawake bogus", 1001, None, 5, sender_user_id=1001)
                self.assertIn("用法", tg.sent_messages[-1]["text"])
            finally:
                await gateway._release_keep_awake(rt)
                gateway.store.close()
                gateway.lease_store.close()

    async def test_keepawake_requires_allowlisted_user(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gateway, rt, tg = _make_gateway(Path(tmp))
            try:
                handled = await gateway._handle_command(
                    rt, "/keepawake on", -100123, None, 1, sender_user_id=999999
                )
                self.assertTrue(handled)
                self.assertIsNone(rt.keep_awake_override)
                self.assertIn("⛔", tg.sent_messages[-1]["text"])
            finally:
                gateway.store.close()
                gateway.lease_store.close()


class PingCommandTests(unittest.IsolatedAsyncioTestCase):
    async def test_ping_reports_latency_without_waking(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gateway, rt, tg = _make_gateway(Path(tmp))
            woke: list[int] = []

            async def get_me() -> dict:
                return {"id": 1, "username": "demo_bot"}

            async def inactive() -> bool:
                return False

            async def ensure_awake() -> tuple[bool, bool]:
                woke.append(1)
                return True, True

            tg.get_me = get_me  # type: ignore[attr-defined]
            rt.is_service_active = inactive  # type: ignore[method-assign]
            rt.ensure_awake = ensure_awake  # type: ignore[method-assign]
            try:
                handled = await gateway._handle_command(rt, "/ping", 1001, None, 1, sender_user_id=1001)
                self.assertTrue(handled)
                text = tg.sent_messages[-1]["text"]
                self.assertIn("Pong", text)
                self.assertIn("ms", text)
                self.assertIn("已休眠", text)
                self.assertEqual(woke, [])
            finally:
                gateway.store.close()
                gateway.lease_store.close()


if __name__ == "__main__":
    unittest.main()
