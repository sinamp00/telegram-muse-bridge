"""Mode 1 (in-VM Telegram) latency path: one-step reply, warm wait, poller."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
BIN = REPO / "telegram-bridge/bin"
BASH = shutil.which("bash") or "bash"
sys.path.insert(0, str(BIN))

import batch_context  # noqa: E402
import queue_store  # noqa: E402

FAKE_HELPER = '''
import json, os
def send_text(chat_id, text, **kw):
    with open(os.environ["SENT_LOG"], "a", encoding="utf-8") as fh:
        fh.write(json.dumps({"chat_id": chat_id, "text": text, **kw}) + "\\n")
    mode = os.environ.get("SEND_MODE", "ok")
    if mode == "unknown":
        return {"ok": False, "ambiguous": True, "status": "UNKNOWN", "error": "timed out"}
    if mode == "raise":
        raise RuntimeError("chunk failed")
    return {"ok": True, "result": {"message_id": 900}}
'''


def message(mid, text="hi", chat_id=42, **extra):
    return {"message_id": mid, "chat_id": chat_id, "from_id": 7, "from_first_name": "A", "text": text,
            "tg_date": int(time.time()) - 3, "event_id": f"e{chat_id}:{mid}", **extra}


def batch(bid, *messages, chat_id=42, **extra):
    now = int(time.time())
    return {"batch_id": bid, "chat_id": chat_id, "message_thread_id": None, "status": "PROCESSING",
            "landed_at": now - 2, "woken_at": now - 1, "messages": list(messages), "callbacks": [], **extra}


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.base = Path(self._tmp.name)
        self.queue = self.base / "queue"
        self.queue.mkdir()
        self.pending = self.queue / "pending.json"

    def seed(self, *batches):
        self.pending.write_text(json.dumps(batches), encoding="utf-8")

    def items(self):
        return json.loads(self.pending.read_text(encoding="utf-8"))


class ReplyTests(Base):
    def setUp(self):
        super().setUp()
        self.helper = self.base / "helper.py"
        self.helper.write_text(FAKE_HELPER, encoding="utf-8")
        self.log = self.base / "sent.jsonl"
        (self.base / "config.json").write_text('{"response_prefix": "[M] "}', encoding="utf-8")

    def reply(self, *args, text="answer", mode="ok"):
        env = dict(os.environ, SENT_LOG=str(self.log), SEND_MODE=mode)
        p = subprocess.run(
            [sys.executable, str(BIN / "reply.py"), "--base-dir", str(self.base), "--helper", str(self.helper), *args],
            input=text.encode("utf-8"), capture_output=True, env=env, timeout=60)
        self.assertTrue(p.stdout, p.stderr.decode("utf-8", "replace"))
        return p.returncode, json.loads(p.stdout.decode("utf-8"))

    def sent(self):
        return [json.loads(x) for x in self.log.read_text(encoding="utf-8").splitlines()] if self.log.exists() else []

    def state(self, name="42"):
        return json.loads((self.base / f"state/{name}.json").read_text(encoding="utf-8"))

    def test_one_call_sends_records_acks_and_times(self):
        self.seed(batch("b1", message(1, "سلام")))
        code, out = self.reply("--batch-id", "b1", "--message-id", "1", text="**درود** $HOME `x`\n")
        self.assertEqual((code, out["ok"], out["acked"]), (0, True, True))
        [sent] = self.sent()
        self.assertEqual((sent["chat_id"], sent["text"], sent["prefix"]), ("42", "**درود** $HOME `x`", "[M] "))
        self.assertEqual(sent["idempotency_key"], "reply:42:1")
        self.assertIsNone(sent["reply_to_message_id"])
        turns = self.state()["recent_turns"]
        self.assertEqual([(t["role"], t["text"]) for t in turns], [("user", "سلام"), ("assistant", "**درود** $HOME `x`")])
        self.assertEqual(turns[1]["message_id"], 900)
        self.assertEqual(self.items(), [])
        row = json.loads((self.queue / "metrics.jsonl").read_text(encoding="utf-8"))
        self.assertGreaterEqual(row["e2e_s"], 3)

    def test_partial_batch_is_not_acked_and_repeat_never_resends(self):
        self.seed(batch("b1", message(1), message(2), message(3)))
        _, out = self.reply("--batch-id", "b1", "--message-id", "1")
        self.assertEqual((out["acked"], out["remaining_message_ids"]), (False, [2, 3]))
        _, out = self.reply("--batch-id", "b1", "--message-id", "1")
        self.assertTrue(out["already_handled"])
        self.assertEqual(len(self.sent()), 1)
        _, out = self.reply("--batch-id", "b1", "--message-id", "2", "--skip", "3")
        self.assertTrue(out["acked"])

    def test_final_reply_clears_the_marker(self):
        self.seed(batch("b1", message(1)))
        (self.queue / "warm.json").write_text("{}")
        self.reply("--batch-id", "b1", "--message-id", "1")
        self.assertFalse((self.queue / "warm.json").exists())

    def test_two_workers_with_the_same_message_send_once(self):
        self.seed(batch("b1", message(1), message(2)))
        threads = [threading.Thread(target=self.reply, args=("--batch-id", "b1", "--message-id", "1")) for _ in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(self.sent()), 1)

    def test_unconfirmed_send_is_neither_recorded_nor_acked(self):
        for mode in ("unknown", "raise"):
            self.seed(batch("b1", message(1)))
            code, out = self.reply("--batch-id", "b1", "--message-id", "1", mode=mode)
            self.assertEqual((code, out["ok"]), (1, False))
            self.assertEqual(len(self.items()), 1)
            self.assertFalse((self.base / "state/42.json").exists())

    def test_group_topic_and_foreign_or_callback_batches(self):
        self.seed(batch("g", message(5, chat_id=-100), chat_id=-100, message_thread_id=9, callbacks=[{"callback_id": "c"}]))
        code, _ = self.reply("--batch-id", "g", "--message-id", "77")
        self.assertEqual((code, self.sent()), (2, []))
        _, out = self.reply("--batch-id", "g", "--message-id", "5")
        self.assertFalse(out["acked"], "callbacks belong to the main session")
        [sent] = self.sent()
        self.assertEqual((sent["reply_to_message_id"], sent["message_thread_id"]), (5, 9))
        self.assertIn("m:-100:5", self.state("-100-t9")["handled_message_ids"])

    def test_then_wait_returns_the_follow_up_with_context(self):
        self.seed(batch("b1", message(1, "first")), batch("b2", message(2, "second"), status="PENDING", woken_at=None))
        _, out = self.reply("--batch-id", "b1", "--message-id", "1", "--then-wait", "w1", "--idle-secs", "5")
        [nxt] = out["next_batches"]
        self.assertEqual((nxt["batch_id"], out["wait"]), ("b2", "claimed"))
        self.assertEqual([t["text"] for t in nxt["context"]["recent_turns"]], ["first", "answer"])
        self.assertNotIn("context", self.items()[0])


class WarmWaitTests(Base):
    def test_long_running_job_is_not_requeued_by_a_warm_worker(self):
        now = int(time.time())
        self.seed(batch("long", message(1), woken_at=now - 300))
        claimed, reason = queue_store.wait_pending(str(self.queue), "w", 1, 10)
        self.assertEqual((claimed, reason), ([], "idle"))
        self.assertEqual((self.items()[0]["status"], self.items()[0].get("retry_count", 0)), ("PROCESSING", 0))

    def test_idle_wait_does_not_rewrite_the_queue(self):
        self.seed()
        before = os.stat(self.pending).st_mtime_ns
        queue_store.wait_pending(str(self.queue), "w", 1, 10)
        self.assertEqual(os.stat(self.pending).st_mtime_ns, before)
        self.assertFalse((self.queue / "warm.json").exists())

    def test_new_batch_is_picked_up_quickly(self):
        self.seed()
        landed = []

        def land():
            time.sleep(0.5)
            queue_store._atomic_write_json(str(self.pending), [batch("n", message(1), status="PENDING")])
            landed.append(time.time())

        t = threading.Thread(target=land)
        t.start()
        claimed, _ = queue_store.wait_pending(str(self.queue), "w", 10, 20)
        picked = time.time()
        t.join()
        self.assertEqual(claimed[0]["claimed_by"], "warm")
        self.assertLess(picked - landed[0], 0.9)

    def test_batch_landing_at_the_timeout_edge_is_claimed(self):
        self.seed()
        real, calls = queue_store.claim_pending, []

        def racing(*a, **kw):
            calls.append(1)
            got = real(*a, **kw)
            if len(calls) == 1:  # lands right after the last regular look
                self.seed(batch("edge", message(1), status="PENDING"))
            return got

        queue_store.claim_pending = racing
        self.addCleanup(setattr, queue_store, "claim_pending", real)
        claimed, reason = queue_store.wait_pending(str(self.queue), "w", 0, 10)
        self.assertEqual((claimed[0]["batch_id"], reason), ("edge", "claimed"))


    def test_marker_stays_while_the_worker_answers(self):
        self.seed(batch("n", message(1), status="PENDING"))
        queue_store.wait_pending(str(self.queue), "w", 5, 10)
        marker = json.loads((self.queue / "warm.json").read_text(encoding="utf-8"))
        self.assertEqual(marker["worker_id"], "w")
        self.assertLess(time.time() - marker["last_heartbeat"], 5)


class ContextTests(Base):
    def test_context_is_bounded_and_marks_handled(self):
        (self.base / "state").mkdir()
        (self.base / "state/-5.json").write_text(json.dumps({
            "summary": "s" * 9000, "handled_message_ids": ["m:-5:1"],
            "recent_turns": [{"role": "user", "text": "t" * 5000}] * 40}), encoding="utf-8")
        (self.base / "config.json").write_text(
            '{"response_prefix": "x", "groups": {"-5": {"require_mention": false}}}', encoding="utf-8")
        [b] = batch_context.attach([batch("g", message(1), message(2), chat_id=-5)], str(self.base))
        ctx = b["context"]
        self.assertEqual(ctx["already_handled_message_ids"], [1])
        self.assertEqual(ctx["group_policy"], {"require_mention": False})
        self.assertLess(len(json.dumps(ctx, ensure_ascii=False)), 12000)

    def test_damaged_state_is_ignored(self):
        (self.base / "state").mkdir()
        (self.base / "state/42.json").write_text("{broken", encoding="utf-8")
        [b] = batch_context.attach([batch("b", message(1))], str(self.base))
        self.assertEqual(b["context"]["recent_turns"], [])


POLL_HELPER = '''#!/usr/bin/env python3
import json, os, sys, time
d = os.environ["MOCK_DIR"]
def log(x):
    with open(os.path.join(d, "calls.log"), "a") as fh: fh.write(x + "\\n")
if "get-updates" in sys.argv:
    log(" ".join(sys.argv[1:]))
    n = sum(1 for x in open(os.path.join(d, "calls.log")) if x.startswith("get-updates"))
    p = os.path.join(d, f"u{n}.json")
    print(open(p, encoding="utf-8").read() if os.path.exists(p) else '{"ok": true, "result": []}')
elif "react" in sys.argv:
    end = time.time() + 20
    while time.time() < end and not os.path.exists(os.path.join(d, "wake.json")): time.sleep(0.05)
    log("react-after-wake" if os.path.exists(os.path.join(d, "wake.json")) else "react-blocked-wake")
else:
    print('{"ok": true}')
'''


class PollerTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)
        self.home = self.dir / "home"
        self.bridge = self.home / "workspace/telegram-bridge"
        shutil.copytree(BIN, self.bridge / "bin", ignore=shutil.ignore_patterns("__pycache__"))
        (self.bridge / "queue").mkdir()
        hdir = self.home / "workspace/custom-connectors/custom.telegram-bot/bin"
        hdir.mkdir(parents=True)
        (hdir / "telegram_bot.py").write_text(POLL_HELPER, encoding="utf-8")
        (self.dir / "state.json").write_text('{"offset": 1, "allowlist": [7]}')

    def config(self, ack=True):
        (self.bridge / "config.json").write_text(json.dumps({
            "bot_username": "b", "features": {"ack_reactions": ack},
            "companions": {"typing_keeper_enabled": False, "stuck_watchdog_enabled": False}}))

    def update(self, n, uid, mid, text="hello"):
        (self.dir / f"u{n}.json").write_text(json.dumps({"ok": True, "result": [{"update_id": uid, "message": {
            "message_id": mid, "date": int(time.time()), "chat": {"id": 7}, "from": {"id": 7, "first_name": "A"},
            "text": text}}]}))

    def runtime(self, body):
        (self.dir / "rt.sh").write_text(body, newline="\n")

    def execute(self):
        env = dict(os.environ, HOME=str(self.home), HATCH_HOOK_RUNTIME=(self.dir / "rt.sh").as_posix(), MOCK_DIR=str(self.dir))
        p = subprocess.run([BASH, (REPO / "hooks/telegram-bridge.template.sh").as_posix()], env=env,
                           capture_output=True, text=True, timeout=120)
        self.assertEqual(p.returncode, 0, p.stderr)
        return p

    def run_poller(self):
        d = self.dir.as_posix()
        self.runtime(
            f'hook_state_get() {{ cat "{d}/state.json"; }}\nhook_state_set() {{ printf "%s" "$1" > "{d}/state.json"; }}\nlog() {{ :; }}\n'
            f'silent() {{ printf "%s" "$1" > "{d}/silent.txt"; exit 0; }}\n'
            f'wake() {{ printf "%s" "$2" > "{d}/wake.json"; exit 0; }}\n')
        self.execute()
        return (self.dir / "calls.log").read_text().splitlines()

    def test_wake_does_not_wait_for_reaction_and_carries_context(self):
        self.config()
        self.update(1, 10, 100)
        self.run_poller()
        payload = json.loads((self.dir / "wake.json").read_text(encoding="utf-8"))
        self.assertIn("recent_turns", payload["batches"][0]["context"])
        deadline = time.time() + 25
        while time.time() < deadline and "react-" not in (self.dir / "calls.log").read_text():
            time.sleep(0.1)
        self.assertIn("react-after-wake", (self.dir / "calls.log").read_text())

    def payload_ids(self):
        return json.loads((self.dir / "wake.json").read_text(encoding="utf-8"))["batch_ids"]

    def test_follow_up_is_left_for_the_worker_that_is_starting(self):
        self.config(ack=False)
        self.update(1, 10, 100)
        self.run_poller()
        first = self.payload_ids()
        self.update(2, 11, 101)
        self.run_poller()
        self.assertEqual(self.payload_ids(), first, "no second worker")
        self.assertEqual((self.dir / "silent.txt").read_text(), "warm worker active")
        claimed, _ = queue_store.wait_pending(str(self.bridge / "queue"), "w", 5, 10)
        self.assertEqual([b["messages"][0]["message_id"] for b in claimed], [101])

    def test_expired_marker_wakes_a_new_worker(self):
        self.config(ack=False)
        (self.bridge / "queue/warm.json").write_text(json.dumps(
            {"worker_id": "dead", "started_at": 1, "last_heartbeat": int(time.time()) - 61}))
        self.update(1, 10, 100)
        self.run_poller()
        self.assertEqual(len(self.payload_ids()), 1)

    def test_escalating_message_does_not_hold_back_the_next_one(self):
        self.config(ack=False)
        self.update(1, 10, 100, text="/status")
        self.run_poller()
        self.assertFalse((self.bridge / "queue/warm.json").exists())

    def test_waiting_work_skips_the_long_poll(self):
        self.config()
        (self.bridge / "queue/pending.json").write_text(json.dumps([batch("r", message(1, chat_id=7), chat_id=7, status="PENDING")]))
        [poll] = self.run_poller()
        self.assertIn("--timeout 0", poll)
        self.assertTrue((self.dir / "wake.json").exists())


class PromptTests(unittest.TestCase):
    def test_prompt_uses_one_step_reply_in_the_users_language(self):
        prompt = json.loads((REPO / "hooks/telegram-bridge.template.json").read_text(encoding="utf-8"))["prompt"]
        self.assertIn("reply.py --batch-id", prompt)
        self.assertNotIn("Reply in Chinese", prompt)
        self.assertIn("same language the user wrote in", prompt)


if __name__ == "__main__":
    unittest.main()
