#!/usr/bin/env python3
"""Offset-confirmation and inbound-dedup tests for the gateway (no sockets).

The contract under test:
  * reading an update must NOT advance the persisted offset;
  * the offset only moves once every earlier update is durably handled;
  * a redelivered update whose turn already exists must not be resubmitted.
"""
from __future__ import annotations

import json
import sys
import tempfile
import time
import unittest
from pathlib import Path

GW_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(GW_DIR))

import importlib.util

def _load_gateway():
    """Load the gateway module under either name (repo copy vs working copy)."""
    for name in ("tg_muse_ondemand_gateway.py", "gw.py"):
        path = GW_DIR / name
        if path.exists():
            spec = importlib.util.spec_from_file_location("gateway_mod", path)
            mod = importlib.util.module_from_spec(spec)
            sys.modules["gateway_mod"] = mod
            spec.loader.exec_module(mod)
            return mod
    raise SystemExit("gateway module not found next to tests/")

gateway_mod = _load_gateway()
Gateway = gateway_mod.Gateway
GatewayConfig = gateway_mod.GatewayConfig


def make_gateway(tmp: str) -> Gateway:
    cfg = GatewayConfig(
        allowed_user_ids={1},
        allowed_chat_ids={1},
        accounts=[],
        state_file=str(Path(tmp) / "state.json"),
        turn_db=str(Path(tmp) / "turns.sqlite3"),
    )
    return Gateway(cfg)


class OffsetConfirmationTest(unittest.TestCase):
    def test_reading_update_does_not_persist_offset(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            g = make_gateway(tmp)
            g.offsets["baba"] = 101  # what _poll_account does after a read
            g._save_state()
            data = json.loads((Path(tmp) / "state.json").read_text())
            self.assertNotIn("baba", data["offsets"])

    def test_offset_advances_after_confirmation(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            g = make_gateway(tmp)
            g.offsets["baba"] = 101
            g._inflight_updates["baba"] = {100}
            g._confirm_update("baba", 100)
            data = json.loads((Path(tmp) / "state.json").read_text())
            self.assertEqual(data["offsets"]["baba"], 101)

    def test_out_of_order_completion_waits_for_gap(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            g = make_gateway(tmp)
            g.offsets["baba"] = 102
            g._inflight_updates["baba"] = {100, 101}
            g._confirm_update("baba", 101)
            # 101 finished but 100 is still in flight: only 100 is a live gap,
            # everything below it is settled.
            self.assertEqual(g._confirmed.get("baba", 0), 99)
            g._confirm_update("baba", 100)
            self.assertEqual(g._confirmed["baba"], 101)

    def test_restart_reloads_confirmation_watermark(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            g = make_gateway(tmp)
            g.offsets["baba"] = 51
            g._inflight_updates["baba"] = {50}
            g._confirm_update("baba", 50)
            g2 = make_gateway(tmp)
            self.assertEqual(g2.offsets["baba"], 51)
            self.assertEqual(g2._confirmed["baba"], 50)

    def test_no_watermark_without_any_update(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            g = make_gateway(tmp)
            g._save_state()
            data = json.loads((Path(tmp) / "state.json").read_text())
            self.assertEqual(data["offsets"], {})


class InboundDedupTest(unittest.TestCase):
    def test_duplicate_message_finds_existing_turn(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            g = make_gateway(tmp)
            turn_id = g.store.create_turn(
                account="baba", session_id=None, session_key="1",
                chat_id=1, thread_id=None, user_tg_msg_id=4242,
            )
            row = g.store.turn_by_user_msg("baba", 4242)
            self.assertIsNotNone(row)
            self.assertEqual(row["turn_id"], turn_id)

    def test_duplicate_lookup_is_scoped(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            g = make_gateway(tmp)
            g.store.create_turn(
                account="baba", session_id=None, session_key="1",
                chat_id=1, thread_id=None, user_tg_msg_id=4242,
            )
            self.assertIsNone(g.store.turn_by_user_msg("other", 4242))
            self.assertIsNone(g.store.turn_by_user_msg("baba", 9999))

    def test_duplicate_lookup_respects_window(self) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            g = make_gateway(tmp)
            turn_id = g.store.create_turn(
                account="baba", session_id=None, session_key="1",
                chat_id=1, thread_id=None, user_tg_msg_id=777,
            )
            g.store.update(turn_id, created_at=time.time() - 7200)
            self.assertIsNone(g.store.turn_by_user_msg("baba", 777, since_sec=3600))


if __name__ == "__main__":
    unittest.main(verbosity=2)

