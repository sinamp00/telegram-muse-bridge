"""Offline checks for the turn state machine.

These run without Muse: they exercise acknowledgement binding, the SDK
settling rules, post-terminal tails, delivery de-duplication and the
"ack unknown, never resend" path against a temporary SQLite ledger.
"""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import muse_turn_driver as drv
from muse_delivery import SubscriptionHub, TaskStore, TurnView


def ev(name: str, payload: dict, seq: int | None = None) -> dict:
    event = {"type": "event", "event": name, "payload": payload}
    if seq is not None:
        event["seq"] = seq
    return event


class FakeSub:
    def __init__(self, store: TaskStore | None = None) -> None:
        self.views: dict[str, TurnView] = {}
        self.store = store
        self.last_seq = 0
        self.held: dict[str, list[dict]] = {}
        self.connected = True

    def attach(self, turn_id: str, view: TurnView) -> None:
        self.views[turn_id] = view
        last = next(reversed(self.views), None)
        for key, item in self.views.items():
            item.only_turn_on_session = key == last

    def detach(self, turn_id: str) -> None:
        self.views.pop(turn_id, None)

    def hold(self, turn_id: str) -> None:
        self.held.setdefault(turn_id, [])

    def release(self, turn_id: str) -> None:
        events = self.held.pop(turn_id, [])
        view = self.views.get(turn_id)
        if view is None:
            return
        for event in events:
            view.feed(event)
        view.changed.set()

    async def wait_ready(self, timeout: float = 10.0) -> bool:
        return self.connected

    def feed(self, event: dict) -> None:
        for turn_id, view in list(self.views.items()):
            if turn_id in self.held:
                self.held[turn_id].append(event)
                continue
            if self.store is not None:
                for item in view.feed(event):
                    if item[0] == "task" and len(item) >= 3 and isinstance(item[2], str):
                        self.store.update(turn_id, task_id=item[2])
                    self.store.event(turn_id, item[0], item[1:])
            else:
                view.feed(event)
            view.changed.set()


class FakeHub:
    def __init__(self, store: TaskStore | None = None) -> None:
        self.sub = FakeSub(store)

    async def ensure_ready(self, session_id, timeout):
        return self.sub

    def get(self, session_id):
        return self.sub


class FakeNotifier:
    def __init__(self) -> None:
        self.statuses: list[str] = []
        self.published: list[str] = []
        self.status_id: int | None = None

    @property
    def has_status(self) -> bool:
        return self.status_id is not None

    @property
    def status_id(self) -> int | None:
        return self._status_id

    @status_id.setter
    def status_id(self, value: int | None) -> None:
        self._status_id = value

    async def ensure_status(self, text: str) -> None:
        if self.status_id is None:
            self.status_id = 1
        self.statuses.append(text)

    async def set_status(self, text: str) -> None:
        self.statuses.append(text)

    async def publish(self, text: str, *, first: bool) -> None:
        self.published.append(text)


class FlakyNotifier(FakeNotifier):
    def __init__(self) -> None:
        super().__init__()
        self.fail_next = 0

    async def publish(self, text: str, *, first: bool) -> None:
        if self.fail_next:
            self.fail_next -= 1
            raise ConnectionResetError("telegram unavailable")
        await super().publish(text, first=first)


def make_store() -> tuple[TaskStore, str]:
    path = os.path.join(tempfile.mkdtemp(prefix="gwtest-"), "turns.sqlite3")
    return TaskStore(path), path


def new_turn(store: TaskStore, session_id=None, chat_id=1):
    return store.create_turn(
        account="t", session_id=session_id, session_key="1:0",
        chat_id=chat_id, thread_id=None, user_tg_msg_id=10,
    )


def build(store, hub, view, notifier, turn_id, session_id=None, linger=0.5, quiet=0.2, tail=0.0):
    return drv.TurnDriver(
        account="t", turn_id=turn_id, session_id=session_id,
        socket_path="/nonexistent", store=store, hub=hub, view=view,
        notifier=notifier, no_event_stale_sec=60, turn_max_sec=60, linger_sec=linger,
        post_terminal_quiet_sec=quiet, tail_sec=tail,
    )


async def fake_send_ok(*args, **kwargs):
    return {"ok": True, "status": 200, "response": {"message_id": "u-1"}}


async def fake_send_boom(*args, **kwargs):
    raise ConnectionResetError("socket closed mid-write")


async def case_long_task() -> None:
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id)
    drv.send_without_wait = fake_send_ok

    ok, err = await driver.submit("你好")
    assert ok, err
    assert view.user_ids == {"u-1"}, view.user_ids

    runner = asyncio.create_task(driver.run())
    hub.sub.feed(ev("agent.status", {"activity_code": "working", "activity_text": "正在起草大纲"}))
    hub.sub.feed(ev("delta.message_start", {"message_id": "m-1"}))
    hub.sub.feed(ev("delta.text_append", {"message_id": "m-1", "text": "第一段"}))
    await asyncio.sleep(0.6)
    assert not notifier.published, notifier.published
    assert any("正在起草大纲" in s for s in notifier.statuses), notifier.statuses
    assert any("已收到 3 字" in s for s in notifier.statuses), notifier.statuses

    hub.sub.feed(ev("task.status", {"status": "running", "task_id": "t-1"}))
    hub.sub.feed(ev("delta.text_append", {"message_id": "m-1", "text": "，第二段"}))
    hub.sub.feed(ev("delta.message_done", {"message_id": "m-1", "display_text": "第一段，第二段"}))
    await asyncio.sleep(0.4)
    assert notifier.published == ["第一段，第二段"], notifier.published
    assert runner.done() is False, "a running task must not end on message_done"

    hub.sub.feed(ev("task.status", {"status": "completed", "task_id": "t-1"}))
    status = await asyncio.wait_for(runner, timeout=8)
    assert status == "finished", status
    row = store.get(turn_id)
    assert row["status"] == "finished" and row["task_result"] == "completed", row
    assert notifier.statuses[-1].startswith("✅"), notifier.statuses[-1]
    assert "任务终态 completed" in notifier.statuses[-1], notifier.statuses[-1]
    kinds = [e["kind"] for e in store.timeline(turn_id)]
    for expected in ("subscribed", "acked", "task", "delivered", "settled"):
        assert expected in kinds, (expected, kinds)
    store.close()
    print("  long task, mid-run text, terminal then settle ....... OK")


async def case_terminal_then_tail() -> None:
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id, linger=0.5, quiet=3.0)
    drv.send_without_wait = fake_send_ok

    ok, err = await driver.submit("写个长文")
    assert ok, err
    runner = asyncio.create_task(driver.run())

    hub.sub.feed(ev("delta.message_done", {"message_id": "m-1", "display_text": "主体"}))
    hub.sub.feed(ev("task.status", {"status": "completed", "task_id": "t-1"}))
    await asyncio.sleep(2.0)
    assert notifier.published == ["主体"], notifier.published
    hub.sub.feed(ev("delta.message_done", {"message_id": "m-2", "display_text": "尾部补充"}))

    status = await asyncio.wait_for(runner, timeout=10)
    assert status == "finished", status
    assert notifier.published == ["主体", "尾部补充"], notifier.published
    store.close()
    print("  terminal first, tail afterwards .................... OK")


async def case_restart_no_double_send() -> None:
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    turn_id = new_turn(store)
    store.update(turn_id, status="submitted", submit_state="acked", muse_user_msg_ids="u-1")
    assert store.note_delivered("t", "m-1", turn_id) is True

    view = TurnView(None)
    driver = build(store, hub, view, notifier, turn_id, linger=0.5)
    await driver.resume()
    runner = asyncio.create_task(driver.run())

    hub.sub.feed(ev("delta.message_done", {"message_id": "m-1", "display_text": "重启前已发过"}))
    hub.sub.feed(ev("delta.message_done", {"message_id": "m-2", "display_text": "重启后新增"}))
    hub.sub.feed(ev("task.status", {"status": "completed", "task_id": "t-1"}))

    status = await asyncio.wait_for(runner, timeout=10)
    assert status == "finished", status
    assert notifier.published == ["重启后新增"], notifier.published
    assert store.count_open("t") == 0, store.count_open("t")
    store.close()
    print("  restart: no duplicate delivery, gap recorded ...... OK")


async def case_ack_unknown() -> None:
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id)
    drv.send_without_wait = fake_send_boom

    ok, err = await driver.submit("会失败的发送")
    assert ok is False and "提交结果未知" in err, (ok, err)
    row = store.get(turn_id)
    assert row["status"] == "unknown" and row["submit_state"] == "unknown", row
    kinds = [e["kind"] for e in store.timeline(turn_id)]
    assert "ack_unknown" in kinds, kinds
    store.close()
    print("  ack unknown: marked, never resent ................. OK")


async def case_stale_but_running() -> None:
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id, linger=0.2)
    driver.no_event_stale_sec = 1
    drv.send_without_wait = fake_send_ok

    ok, err = await driver.submit("跑一小时")
    assert ok, err
    runner = asyncio.create_task(driver.run())
    hub.sub.feed(ev("agent.status", {"activity_code": "working", "activity_text": "正在检索"}))
    await asyncio.sleep(1.8)
    assert runner.done() is False, "silence must not end a running turn"
    assert any("没有新事件" in s for s in notifier.statuses), notifier.statuses
    assert any("正在检索" in s for s in notifier.statuses[-2:]), notifier.statuses

    hub.sub.feed(ev("delta.message_done", {"message_id": "m-1", "display_text": "完成"}))
    hub.sub.feed(ev("task.status", {"status": "completed", "task_id": "t-1"}))
    status = await asyncio.wait_for(runner, timeout=10)
    assert status == "finished", status
    store.close()
    print("  silence surfaces a note, does not cut the turn ... OK")


async def case_quick_answer() -> None:
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id, linger=0.2)
    drv.send_without_wait = fake_send_ok

    ok, err = await driver.submit("几点了")
    assert ok, err
    runner = asyncio.create_task(driver.run())
    hub.sub.feed(ev("delta.message_done", {"message_id": "m-1", "display_text": "三点"}))
    status = await asyncio.wait_for(runner, timeout=10)
    assert status == "finished", status
    assert notifier.published == ["三点"], notifier.published
    assert notifier.statuses == [], notifier.statuses
    store.close()
    print("  quick answer adds no status chatter ............... OK")


async def case_seq_floor() -> None:
    """The opening state snapshot belongs to earlier turns and must be dropped."""
    view = TurnView(None)
    view.acknowledge({"message_id": "u-1"})
    view.seq_floor = 100
    view.floor_until = time.monotonic() + 60

    stale = ev("task.status", {"status": "completed", "task_id": "old"})
    stale["seq"] = 99
    assert view.feed(stale) == [], "stale snapshot event was accepted"
    assert view.task_finished is False

    fresh = ev("task.status", {"status": "completed", "task_id": "new"})
    fresh["seq"] = 101
    out = view.feed(fresh)
    assert out and out[0][0] == "task", out
    assert view.task_result == "completed"
    print("  stale opening snapshot is filtered by seq .......... OK")


async def case_premature_terminal() -> None:
    """Muse reported completed at 8.8s while the real answer arrived at 660s."""
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id, linger=0.2, quiet=2.0)
    drv.send_without_wait = fake_send_ok

    ok, err = await driver.submit("sleep 660 再回话")
    assert ok, err
    runner = asyncio.create_task(driver.run())

    hub.sub.feed(ev("delta.message_done", {"message_id": "m-1", "display_text": "已开始执行"}))
    hub.sub.feed(ev("task.status", {"status": "completed", "task_id": "root"}))
    hub.sub.feed(ev("agent.status", {"activity_code": "online", "activity_text": "online"}))
    await asyncio.sleep(1.2)
    assert runner.done() is False, "turn closed on a premature terminal"
    assert notifier.published == ["已开始执行"], notifier.published

    hub.sub.feed(ev("delta.message_done", {"message_id": "m-2", "display_text": "11 分钟后才来的正文"}))
    status = await asyncio.wait_for(runner, timeout=12)
    assert status == "finished", status
    assert notifier.published == ["已开始执行", "11 分钟后才来的正文"], notifier.published
    store.close()
    print("  premature terminal does not close the turn ....... OK")


async def case_late_tail() -> None:
    """A body that lands after the turn closed is still delivered."""
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id, linger=0.2, quiet=0.2, tail=3.0)
    drv.send_without_wait = fake_send_ok

    ok, err = await driver.submit("异步任务")
    assert ok, err
    runner = asyncio.create_task(driver.run())
    hub.sub.feed(ev("delta.message_done", {"message_id": "m-1", "display_text": "已开始"}))
    hub.sub.feed(ev("task.status", {"status": "completed", "task_id": "root"}))
    status = await asyncio.wait_for(runner, timeout=10)
    assert status == "finished", status
    assert notifier.published == ["已开始"], notifier.published
    assert driver._tail_task is not None, "no tail window after close"

    hub.sub.feed(ev("delta.message_done", {"message_id": "m-2", "display_text": "迟到 11 分钟的正文"}))
    await asyncio.sleep(1.0)
    assert notifier.published == ["已开始", "迟到 11 分钟的正文"], notifier.published
    driver._tail_task.cancel()
    store.close()
    print("  late body is delivered after the turn closed ....... OK")


async def case_unbound_not_replayed() -> None:
    """An unbound delta that predates the turn belongs to the previous one."""
    view = TurnView(None)
    view.acknowledged = True
    view.seq_start = 100
    view.seq_start_until = time.monotonic() + 60

    assert view.feed(ev("delta.text_append", {"message_id": "old", "text": "上一轮的尾巴"}, seq=90)) == []
    assert view.feed(ev("delta.message_done", {"message_id": "old", "display_text": "上一轮"}, seq=95)) == []
    assert not view.replies, view.replies

    out = view.feed(ev("delta.text_append", {"message_id": "new", "text": "本轮的正文"}, seq=101))
    assert out and out[0][1].text == "本轮的正文", out
    print("  unbound reply from the previous turn is dropped ... OK")


async def case_delivery_retried_after_failure() -> None:
    """A send that fails at closing time must be retried, not dropped."""
    store, _ = make_store()
    hub, notifier = FakeHub(store), FlakyNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id, linger=0.2, quiet=0.2, tail=9.0)
    drv.send_without_wait = fake_send_ok

    ok, err = await driver.submit("你好")
    assert ok, err
    runner = asyncio.create_task(driver.run())
    notifier.fail_next = 99  # Telegram is down for a while
    hub.sub.feed(ev("delta.message_done", {"message_id": "m-1", "display_text": "已经收到的正文"}))
    hub.sub.feed(ev("task.status", {"status": "completed", "task_id": "root"}))
    status = await asyncio.wait_for(runner, timeout=10)
    assert status == "finished", status
    assert notifier.published == [], notifier.published

    notifier.fail_next = 0     # Telegram is back
    await asyncio.sleep(6.5)
    assert notifier.published == ["已经收到的正文"], notifier.published
    driver._tail_task.cancel()
    store.close()
    print("  failed send is retried until it lands ............ OK")


async def case_resume_without_subscription() -> None:
    """A resume that starts before the socket is up still receives events."""
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    store.update(turn_id, status="submitted", muse_user_msg_ids="u-1", submit_state="acked")
    driver = build(store, hub, view, notifier, turn_id)
    hub.sub.connected = False

    await driver.resume()
    assert turn_id in hub.sub.views, "resume did not attach without a ready socket"

    # An event arrives while the socket is still down: it must be buffered,
    # not lost.
    hub.sub.feed(ev("delta.text_append", {"message_id": "m-1", "text": "断线期间进来的"}, seq=500))
    assert not view.replies, "held events must not reach the view yet"

    hub.sub.connected = True
    await asyncio.sleep(1.2)   # wait_ready -> 0.4s baseline -> release
    assert view.replies.get("m-1") is not None, view.replies
    store.close()
    print("  resume survives a late subscription .............. OK")


async def case_undelivered_query() -> None:
    """The startup sweep can find text that never reached Telegram."""
    store, _ = make_store()
    turn_id = new_turn(store)
    store.update(turn_id, status="finished", reply_text="没能发出去的正文")
    rows = store.undelivered_finished()
    assert [r["turn_id"] for r in rows] == [turn_id], rows
    store.note_delivered("t", f"turn:{turn_id}", turn_id)
    assert store.undelivered_finished() == []
    store.close()
    print("  undelivered text is discoverable at startup ...... OK")


async def case_parentless_status_owner_only() -> None:
    """P0-7: a parentless status must not flip both a tail view and the new turn."""
    store, _ = make_store()
    sub = FakeSub(store)
    old = TurnView(None)
    old.acknowledge({"message_id": "u-old"})
    new = TurnView(None)
    new.acknowledge({"message_id": "u-new"})
    sub.attach("old", old)
    sub.attach("new", new)  # newest becomes the unbound owner
    assert old.only_turn_on_session is False and new.only_turn_on_session is True

    sub.feed(ev("task.status", {"status": "completed", "task_id": "t-x"}))
    assert new.task_finished is True, "owner must consume the parentless terminal"
    assert old.task_finished is False, "tail view must not be terminated by it"
    store.close()
    print("  parentless status goes only to the owner .......... OK")


async def case_resume_floor_keeps_held_bound() -> None:
    """P0-8: a bound reply held while arming the baseline must survive the floor."""
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    store.update(turn_id, status="submitted", muse_user_msg_ids="u-1", submit_state="acked")
    driver = build(store, hub, view, notifier, turn_id)
    hub.sub.connected = False
    hub.sub.last_seq = 100

    await driver.resume()           # captures baseline (100, 0) before hold
    # A live bound reply arrives while the subscription is still down: held.
    hub.sub.feed(ev("delta.message_done",
                    {"message_id": "m-1", "display_text": "恢复期间到达的正文",
                     "reply_to_message_id": "u-1"}, seq=101))
    assert not view.replies, "held events must not reach the view yet"

    hub.sub.connected = True
    await asyncio.sleep(0.8)        # wait_ready -> arm floor from baseline -> release
    assert view.replies.get("m-1") is not None, "floor dropped a held bound reply"
    assert view.replies["m-1"].text == "恢复期间到达的正文"
    store.close()
    print("  resume floor never drops a held bound reply ....... OK")


async def case_disconnected_hard_gate() -> None:
    """P0-5: a turn cannot settle while its subscription is down, however quiet."""
    store, _ = make_store()
    hub, notifier = FakeHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id, linger=0.2, quiet=0.2)
    driver._sub = hub.sub
    view.acknowledge({"message_id": "u-1"})
    view.task_finished = True
    view.busy = False
    view.last_activity = time.monotonic() - 120.0  # long quiet
    hub.sub.connected = False
    assert driver._is_settled(time.monotonic()) is False, "settled while disconnected"
    hub.sub.connected = True
    assert driver._is_settled(time.monotonic()) is True, "should settle once connected+quiet"
    store.close()
    print("  disconnect is a hard gate against settling ........ OK")


async def case_bound_reply_exempt_from_floor() -> None:
    """P0-3: a reply bound to our own user message survives even a high/unknown
    seq floor, while an unbound stale status is still filtered."""
    store, _ = make_store()
    view = TurnView(None)
    view.acknowledge({"message_id": "u-1"})
    view.seq_floor = 100
    view.row_floor = 100
    view.floor_until = time.monotonic() + 120.0
    view.seq_start_until = time.monotonic() + 120.0
    # bound reply at a low seq must NOT be dropped by the floor
    view.feed(ev("delta.message_done",
                 {"message_id": "m-1", "display_text": "本轮正文",
                  "reply_to_message_id": "u-1"}, seq=5))
    assert view.replies.get("m-1") is not None, "bound reply wrongly filtered by floor"
    # unbound stale terminal at a low seq is still filtered
    before = view.task_finished
    view.feed(ev("task.status", {"status": "completed", "task_id": "t-old"}, seq=6))
    assert view.task_finished == before, "unbound stale status leaked through floor"
    store.close()
    print("  bound reply exempt from seq floor ................. OK")


async def case_running_task_id_persisted() -> None:
    """P0-4: a running task id is emitted/persisted, so resume can reject a stale
    snapshot terminal belonging to another task."""
    store, _ = make_store()
    sub = FakeSub(store)
    view = TurnView(None)
    view.acknowledge({"message_id": "u-1"})
    turn_id = new_turn(store)
    sub.attach(turn_id, view)
    sub.feed(ev("task.status", {"status": "running", "task_id": "t-run"}))
    assert view.task_id == "t-run", "running task id not captured"
    row = store.get(turn_id) or {}
    assert row.get("task_id") == "t-run", "running task id not persisted"
    # a neighbouring task's terminal must now be rejected
    sub.feed(ev("task.status", {"status": "completed", "task_id": "t-other"}))
    assert view.task_finished is False, "foreign terminal accepted after running id known"
    store.close()
    print("  running task id persisted, foreign terminal rejected OK")


class NotReadyHub:
    """ensure_ready returns None (brand-new side chat), get returns the sub."""
    def __init__(self, store: TaskStore | None = None) -> None:
        self.sub = FakeSub(store)

    async def ensure_ready(self, session_id, timeout):
        return None

    def get(self, session_id):
        return self.sub


async def case_submit_not_ready_then_ready() -> None:
    """P0-3: submit while not ready keeps the hold, then arms the floor on
    reconnect and releases — a held bound reply survives, no fail-open."""
    store, _ = make_store()
    hub, notifier = NotReadyHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id)
    driver.resume_ready_max_sec = 3.0
    drv.send_without_wait = fake_send_ok
    hub.sub.connected = False

    ok, err = await driver.submit("你好")   # not ready -> hold kept, background waiter
    assert ok, err
    assert driver._resume_pending is True, "not-ready submit must keep _resume_pending"
    hub.sub.feed(ev("delta.message_done",
                    {"message_id": "m-1", "display_text": "重连后补发正文",
                     "reply_to_message_id": "u-1"}, seq=5))
    assert not view.replies, "held events reached the view before the floor was armed"

    hub.sub.connected = True
    await asyncio.sleep(0.8)        # waiter -> arm floor (0.4s) -> release
    assert view.replies.get("m-1") is not None, "floor dropped a held bound reply"
    assert driver._resume_pending is False
    store.close()
    print("  submit not-ready -> ready arms floor then releases .. OK")


async def case_submit_waiter_timeout_keeps_hold() -> None:
    """P0-2: a waiter timeout must NOT release the un-armed hold (no fail-open
    delayed by resume_ready_max_sec). The hold and hard gate stay in place."""
    store, _ = make_store()
    hub, notifier = NotReadyHub(store), FakeNotifier()
    view = TurnView(None)
    turn_id = new_turn(store)
    driver = build(store, hub, view, notifier, turn_id)
    driver.resume_ready_max_sec = 0.3
    drv.send_without_wait = fake_send_ok
    hub.sub.connected = False

    ok, err = await driver.submit("你好")
    assert ok, err
    await asyncio.sleep(0.6)        # waiter times out (0.3s) without arming
    assert driver._resume_pending is True, "timeout cleared _resume_pending"
    assert turn_id in hub.sub.held, "timeout released the un-armed hold (fail-open)"
    hub.sub.feed(ev("task.status", {"status": "completed", "task_id": "t-stale"}, seq=1))
    assert view.task_finished is False, "un-armed snapshot leaked into the view"
    store.close()
    print("  waiter timeout keeps hold, no fail-open ........... OK")


async def main() -> int:
    print("turn driver checks")
    await case_quick_answer()
    await case_late_tail()
    await case_premature_terminal()
    await case_seq_floor()
    await case_unbound_not_replayed()
    await case_delivery_retried_after_failure()
    await case_resume_without_subscription()
    await case_undelivered_query()
    await case_long_task()
    await case_terminal_then_tail()
    await case_restart_no_double_send()
    await case_ack_unknown()
    await case_stale_but_running()
    await case_parentless_status_owner_only()
    await case_resume_floor_keeps_held_bound()
    await case_disconnected_hard_gate()
    await case_bound_reply_exempt_from_floor()
    await case_running_task_id_persisted()
    await case_submit_not_ready_then_ready()
    await case_submit_waiter_timeout_keeps_hold()
    print("all checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

