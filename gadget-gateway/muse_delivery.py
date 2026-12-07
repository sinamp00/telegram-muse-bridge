#!/usr/bin/env python3
"""Event-driven delivery layer for the Telegram <-> Muse gateway.

Why this module exists
---------------------
The gateway used to call musegadget's ``send_and_wait`` (i.e. ``{"wait": N}``),
which is a *bounded* RPC: at the deadline the SDK cancels its reply subscription
and returns whatever text it had. Anything Muse produced afterwards was lost,
and no task could run longer than ``MAX_WAIT_S`` (600s) at all.

This module keeps the transport on the SDK's own contract but splits it in two:

  * send   -> ``{"message": ..., "session_id": ...}`` with **no** ``wait``
              (the service returns the acknowledgement immediately)
  * reply  -> a long-lived ``{"op": "subscribe_chat", "session_id": ...}``
              NDJSON stream, whose lifetime has nothing to do with the request

It deliberately does **not** import ``musegadget``: the gateway is stdlib-only
and runs on the system interpreter while the SDK lives in its own Python 3.14
venv. What is reused here is the SDK's *semantics*, mirrored 1:1 from
``musegadget/muse_turn.py`` and ``musegadget/service.py``:

  * record shapes of the local socket (``ready`` / ``chat_event`` / ``error``)
  * event names: ``agent.status``, ``task.status``,
    ``delta.message_start``, ``delta.text_append``, ``delta.message_done``,
    ``message.assistant``
  * text merge rules in ``_update_reply`` (deltas accumulate; a completed
    message's ``display_text`` replaces them)
  * completion rules in ``MuseTurn.complete()`` / ``MuseTurn.settled()``
  * acknowledgement shape (``result.message_id`` / ``result.reply_to_message_id``)

Persistence (the part the SDK has no opinion about)
---------------------------------------------------
``TaskStore`` is a SQLite ledger. It records, per turn: the request key, the
acknowledgement, the assistant message ids already delivered, the last activity,
and the terminal result. On restart the gateway re-subscribes and rehydrates
open turns from it, so a turn survives a gateway restart and a broken
subscription. The SDK's ``subscribe_chat`` has no resume cursor and
``ReplayScope`` is in-memory only, so a gap is recorded explicitly instead of
being silently papered over.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable

log = logging.getLogger("tg_muse_gateway.delivery")

# --- constants mirrored from musegadget/muse_turn.py -------------------------
REPLY_QUIET_S = 3.0
EMPTY_REPLY_GRACE_S = 1.0
DETAIL_REPLY_QUIET_S = 30.0
ACTIVITY_CODES = frozenset(
    ("working", "responding", "idle", "online", "thinking", "researching",
     "planning", "listening", "speaking", "processing", "generating", "executing")
)
TERMINAL_TASK_STATUSES = frozenset(("completed", "failed", "errored", "cancelled", "canceled"))
STATUS_EVENTS = ("agent.status", "task.status")
MESSAGE_EVENTS = (
    "delta.message_start",
    "delta.text_append",
    "delta.message_done",
    "message.assistant",
)

# --- gateway policy (configurable) -------------------------------------------
DEFAULT_NO_EVENT_STALE_SEC = 900      # 15 min of silence -> surface, keep waiting
DEFAULT_TURN_MAX_SEC = 6 * 3600       # absolute ceiling per turn
DEFAULT_RECONNECT_MAX_SEC = 60.0
MAX_REPLY_BYTES = 64 * 1024           # same cap the SDK enforces
MAX_REPLIES_PER_TURN = 32
# The subscription stream must tolerate the same line size as the send side;
# asyncio's default 64 KiB readline limit would drop a large NDJSON event and
# tear down the subscription (recorded as an unrecoverable gap).
MAX_SOCKET_LINE = 4 * 1024 * 1024
# message.user / message.assistant rows are numbered in the chat's own sequence,
# separate from live status/delta events (mirrors musegadget _ReplyReader).
ROW_EVENTS = ("message.user", "message.assistant")

_CONTROL_CHARACTERS = re.compile("[\x00-\x08\x0b-\x1f\x7f-\x9f\ud800-\udfff]")


def strip_controls(text: str) -> str:
    return _CONTROL_CHARACTERS.sub("", text)


# ---------------------------------------------------------------------------
# Turn state: the part that mirrors MuseTurn
# ---------------------------------------------------------------------------

@dataclass
class Reply:
    """One assistant message answering the request, as it stands now."""

    message_id: str
    text: str = ""
    streamed: str = ""
    done: bool = False
    bound: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "text": self.text,
            "streamed": self.streamed,
            "done": self.done,
            "bound": self.bound,
        }


class TurnView:
    """Tracks one request's slice of a chat subscription.

    Feed it raw ``chat_event`` payloads; it returns semantic events the caller
    can act on. Events belonging to other requests on a shared chat are dropped
    by parent binding, exactly like ``MuseTurn._message`` does.
    """

    def __init__(self, session_id: str | None) -> None:
        self.session_id = session_id
        self.user_ids: set[str] = set()
        self.acknowledged = False
        self.pending: list[dict[str, Any]] = []
        self.replies: dict[str, Reply] = {}
        self.task_finished = False
        self.task_result: str | None = None
        self.task_id: str | None = None
        self.busy = False
        self.activity_code: str | None = None
        self.activity_text: str | None = None
        self.last_activity = time.monotonic()
        self.running_tasks: set[str] = set()
        self.only_turn_on_session = True
        self.seen_message_ids: set[str] = set()
        self.changed = asyncio.Event()
        # Opening a subscription first replays the chat's current state (the last
        # agent.status and a stale task.status). Anything at or below the seq we
        # saw when the turn started belongs to earlier turns, so it is dropped.
        self.seq_floor: int = 0
        self.floor_until: float = 0.0
        # Permanent (bounded) cut-off for messages that carry no parent id: a
        # late reply from the previous turn must never be claimed by this one.
        self.seq_start: int = 0
        self.seq_start_until: float = 0.0
        # Message rows live in a separate sequence space; keep their own floors
        # so a live-event baseline never drops a completed row (and vice versa).
        self.row_floor: int = 0
        self.row_start: int = 0

    # -- acknowledgement ----------------------------------------------------
    def acknowledge(self, response: dict) -> list[tuple]:
        """Bind the turn to the user message in the acknowledgement.

        Accepts the flat, ``result``-wrapped and ``response``-wrapped shapes with
        the same parser the ledger uses (``ack_ids``), so the view and the DB can
        never disagree about which message ids belong to this turn.
        """
        result = None
        user_ids: set[str] = set()
        # Same selection rule as ack_ids: the first wrapper that actually carries
        # message ids. Picking the first dict blindly would choose an id-less
        # ``response`` over an id-bearing ``result`` and detach a submitted turn.
        for candidate in (response.get("response"), response.get("result"), response):
            if not isinstance(candidate, dict):
                continue
            ids = {
                candidate[key]
                for key in ("message_id", "reply_to_message_id")
                if isinstance(candidate.get(key), str) and candidate[key]
            }
            if ids:
                result, user_ids = candidate, ids
                break
        if result is None:
            raise ValueError("Muse returned an invalid chat acknowledgement")
        if not user_ids:
            raise ValueError("Muse chat acknowledgement omitted the user message ID")
        self.user_ids = user_ids
        acked_session = result.get("session_id")
        if self.session_id is None and isinstance(acked_session, str):
            self.session_id = acked_session
        self.acknowledged = True
        out: list[tuple] = []
        pending, self.pending = self.pending, []
        for event in pending:
            out.extend(self.feed(event))
        return out

    # -- event intake -------------------------------------------------------
    def feed(self, event: dict) -> list[tuple]:
        if event.get("type") != "event":
            return []
        name = event.get("event")
        seq = event.get("seq")
        payload = event.get("payload")
        if not isinstance(payload, dict):
            return []
        parent = payload.get("reply_to_message_id") or payload.get("parent_message_id")
        bound_to_us = bool(parent and parent in self.user_ids)
        is_row = name in ROW_EVENTS
        floor = self.row_floor if is_row else self.seq_floor
        start = self.row_start if is_row else self.seq_start
        # The floor drops events from earlier turns. A reply bound to our own
        # user message is provably ours and must survive even when the baseline
        # is unknown (0) after a restart, otherwise a reconnect snapshot would
        # be filtered fail-open and old bodies claimed as this turn's reply.
        if (
            floor
            and isinstance(seq, int)
            and seq <= floor
            and time.monotonic() < self.floor_until
            and not bound_to_us
        ):
            return []
        # An unbound event (no parent id) that predates this turn belongs to an
        # earlier one. Without this, a late delta from turn N is attributed to
        # turn N+1 whenever the older turn is still in its tail window.
        if (
            start
            and isinstance(seq, int)
            and seq <= start
            and not parent
            and time.monotonic() < self.seq_start_until
        ):
            return []
        ev_session = payload.get("session_id") or event.get("session_id")
        if self.session_id and ev_session and ev_session != self.session_id:
            return []
        if not self.acknowledged:
            if len(self.pending) >= 64:
                raise ValueError("too many chat events before Muse acknowledged the turn")
            self.pending.append(event)
            return []
        if name in STATUS_EVENTS:
            return self._status(name, payload)
        if name in MESSAGE_EVENTS:
            return self._message(name, event, payload)
        return []

    def _linked(self, parent: str | None) -> bool:
        if not parent:
            return self.only_turn_on_session
        return parent in self.user_ids or parent in self.replies

    def _status(self, name: str, payload: dict) -> list[tuple]:
        activity = payload.get("activity_code")
        status = payload.get("status")
        parent = payload.get("reply_to_message_id") or payload.get("parent_message_id")
        task_id = payload.get("task_id")
        if not isinstance(task_id, str):
            task_id = None
        # A status with no parent belongs to the session at large. Only the
        # newest (owner) view may consume it; otherwise a closing tail view and
        # the next turn would both flip busy/task_finished on the same event.
        if not parent and not self.only_turn_on_session:
            return []
        if parent and not self._linked(parent):
            return []
        bound_to_us = bool(parent and parent in self.user_ids)
        out: list[tuple] = []
        terminal = isinstance(status, str) and status in TERMINAL_TASK_STATUSES
        if name == "task.status":
            # Ignore task traffic for a task that is demonstrably not ours: once
            # we know our task id, a stale snapshot or a neighbouring turn must
            # neither pin us nor terminate us. Before any task is known, the
            # first terminal/running we see (above the seq floor) is ours.
            if (
                task_id is not None
                and self.task_id is not None
                and task_id != self.task_id
                and task_id not in self.running_tasks
                and not bound_to_us
            ):
                return []
            if terminal:
                self.task_result = status
                self.task_id = task_id or self.task_id
                self.running_tasks.discard(task_id)
                if not self.running_tasks:
                    self.task_finished = True
                out.append(("task", status, task_id))
            elif status == "running":
                if task_id:
                    self.running_tasks.add(task_id)
                    self.task_id = task_id
                    # Persist the running task id too, so a crash mid-task lets
                    # resume reject a stale snapshot terminal for another task.
                    out.append(("task", "running", task_id))
                self.task_finished = False
        if isinstance(activity, str):
            self.busy = activity not in ("", "online", "idle") and activity not in TERMINAL_TASK_STATUSES
            if name == "agent.status":
                self.activity_code = activity if activity in ACTIVITY_CODES else "other"
                text = payload.get("activity_text")
                if isinstance(text, str) and text.strip():
                    self.activity_text = strip_controls(text)[:400]
                    out.append(("activity", self.activity_text))
        elif isinstance(status, str):
            self.busy = status not in ("", "idle") and not terminal
        self.last_activity = time.monotonic()
        self.changed.set()
        return out

    def _message(self, name: str, event: dict, payload: dict) -> list[tuple]:
        message_id = payload.get("message_id") or event.get("message_id") or payload.get("id")
        if not isinstance(message_id, str) or not message_id:
            return []
        if payload.get("role") == "user":
            return []
        parent = payload.get("reply_to_message_id") or payload.get("parent_message_id")
        reply = self.replies.get(message_id)
        if parent and not self._linked(parent):
            return []
        if reply is None:
            if parent is None and not self.only_turn_on_session:
                return []
            if len(self.replies) >= MAX_REPLIES_PER_TURN:
                raise ValueError("Muse returned too many messages for one request")
            reply = Reply(message_id)
        bound = reply.bound or (parent in self.user_ids) if parent else True
        if parent and parent in self.replies:
            bound = True

        text, streamed, done = reply.text, reply.streamed, reply.done
        if name == "delta.text_append" and payload.get("text") and not done:
            if isinstance(payload["text"], str):
                delta = strip_controls(payload["text"])
                text += delta
                streamed += delta
        if name in ("delta.message_done", "message.assistant"):
            completed = payload.get("display_text")
            if not isinstance(completed, str):
                completed = payload.get("transcript")
                if not isinstance(completed, str):
                    completed = payload.get("content")
            if isinstance(completed, str):
                text = strip_controls(completed)
            if name == "delta.message_done" or payload.get("display_text_ready") is not False:
                done = True
        if len(text.encode("utf-8")) > MAX_REPLY_BYTES or len(streamed.encode("utf-8")) > MAX_REPLY_BYTES:
            raise ValueError("Muse returned more than 64 KiB of reply text")

        reply = Reply(message_id, text, streamed, done, bound)
        self.replies[message_id] = reply
        self.seen_message_ids.add(message_id)
        self.last_activity = time.monotonic()
        self.changed.set()
        return [("reply", reply)]

    # -- completion rules (MuseTurn.complete / settled) ----------------------
    def complete(self, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        return (
            self.acknowledged
            and not self.busy
            and all(reply.done for reply in self.replies.values())
            and (self.task_finished or now - self.last_activity >= REPLY_QUIET_S)
        )

    def settled(self, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        return (
            self.acknowledged
            and self.task_finished
            and not self.busy
            and all(reply.done for reply in self.replies.values())
            and now - self.last_activity
            >= (EMPTY_REPLY_GRACE_S if self.replies else REPLY_QUIET_S)
        )

    def joined_text(self) -> str:
        parts = [r.text.strip() for r in self.replies.values() if r.text.strip()]
        return "\n\n".join(parts)


# ---------------------------------------------------------------------------
# Durable ledger
# ---------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS turns (
    turn_id           TEXT PRIMARY KEY,
    account           TEXT NOT NULL,
    session_id        TEXT,
    session_key       TEXT NOT NULL,
    chat_id           INTEGER NOT NULL,
    thread_id         INTEGER,
    user_tg_msg_id    INTEGER,
    muse_user_msg_ids TEXT NOT NULL DEFAULT '',
    submit_state      TEXT NOT NULL DEFAULT 'pending',
    status            TEXT NOT NULL DEFAULT 'submitting',
    task_id           TEXT,
    task_result       TEXT,
    activity_text     TEXT,
    reply_text        TEXT NOT NULL DEFAULT '',
    delivered_msgs    TEXT NOT NULL DEFAULT '',
    delivered_tg_ids  TEXT NOT NULL DEFAULT '',
    meta              TEXT NOT NULL DEFAULT '{}',
    created_at        REAL NOT NULL,
    updated_at        REAL NOT NULL,
    last_event_at     REAL
);
CREATE INDEX IF NOT EXISTS idx_turns_open ON turns(account, status);
CREATE TABLE IF NOT EXISTS turn_events (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    turn_id TEXT NOT NULL,
    ts      REAL NOT NULL,
    kind    TEXT NOT NULL,
    detail  TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_turn_events ON turn_events(turn_id, id);
CREATE TABLE IF NOT EXISTS delivered_messages (
    account      TEXT NOT NULL,
    muse_msg_id  TEXT NOT NULL,
    turn_id      TEXT NOT NULL,
    ts           REAL NOT NULL,
    PRIMARY KEY (account, muse_msg_id)
);
CREATE TABLE IF NOT EXISTS subscription_gaps (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    account    TEXT NOT NULL,
    session_id TEXT,
    started_at REAL NOT NULL,
    ended_at   REAL,
    reason     TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS turn_replies (
    account     TEXT NOT NULL,
    turn_id     TEXT NOT NULL,
    muse_msg_id TEXT NOT NULL,
    text        TEXT NOT NULL DEFAULT '',
    done        INTEGER NOT NULL DEFAULT 0,
    updated_at  REAL NOT NULL,
    PRIMARY KEY (account, muse_msg_id)
);
CREATE INDEX IF NOT EXISTS idx_turn_replies_turn ON turn_replies(turn_id);
CREATE TABLE IF NOT EXISTS processed_updates (
    account TEXT NOT NULL,
    upd_id  INTEGER NOT NULL,
    ts      REAL NOT NULL,
    PRIMARY KEY (account, upd_id)
);
CREATE TABLE IF NOT EXISTS callbacks (
    account           TEXT NOT NULL,
    callback_query_id TEXT NOT NULL,
    approval_id       TEXT NOT NULL DEFAULT '',
    verdict           TEXT NOT NULL DEFAULT '',
    ts                REAL NOT NULL,
    PRIMARY KEY (account, callback_query_id)
);
"""

OPEN_STATUSES = ("submitting", "submitted", "resumed", "unknown", "running")
ACTIVE_STATUSES = ("submitting", "submitted", "resumed", "running")

CALLBACK_MAX_ATTEMPTS = 4  # initial dispatch plus at most three retries
CALLBACK_RETRY_BASE = 300
CALLBACK_CLAIM_LEASE = 1800  # spans a normal cold wake; stale writers are fenced
CALLBACK_NOTICE_LEASE = 300
# A held turn is waiting for its seq floor. Bound both dimensions: one 4 MiB
# NDJSON event must not allow an unbounded snapshot/flood to exhaust the host.
MAX_HELD_EVENTS_PER_TURN = 2048
MAX_HELD_BYTES_PER_TURN = 16 * 1024 * 1024


def approval_dedup_id(callback_query_id: str, attempt: int) -> int:
    """Keep the v3.1.7 negative turn key; real Telegram message ids are positive."""
    h = uuid.uuid5(uuid.NAMESPACE_URL, f"approval:{callback_query_id}:{attempt}").int
    return -((h % 2_000_000_000) + 1)


class StaleCallbackClaim(Exception):
    """An expired dispatcher was superseded before it could create a turn."""


def submit_outcome(state: str | None, status: str | None) -> str:
    """Require positive evidence for retry; contradictions never justify replay."""
    delivered = status in ("submitted", "running", "resumed", "finished", "empty")
    if state == "unknown" or status == "unknown" or (state == "rejected" and delivered):
        return "unknown"
    if state == "acked" or delivered:
        return "acked"
    if state == "rejected":
        return "rejected"
    return "unknown" if status == "failed" else "pending"


class TaskStore:
    """SQLite ledger for turns, the events seen for them, and subscription gaps."""

    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._db = sqlite3.connect(self.path, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        with self._lock:
            self._db.executescript(SCHEMA)
            self._db.execute("BEGIN IMMEDIATE")  # serialize column inspection/ALTERs across upgraders
            self._migrate()
            try:
                os.chmod(self.path, 0o600)
            except OSError:
                pass
            self._db.commit()

    def _migrate(self) -> None:
        """Add columns introduced after a ledger was first created."""
        cols = {row[1] for row in self._db.execute("PRAGMA table_info(turns)")}
        if "task_id" not in cols:
            self._db.execute("ALTER TABLE turns ADD COLUMN task_id TEXT")
        self._db.execute(
            "CREATE INDEX IF NOT EXISTS idx_turns_dedup"
            " ON turns(account, chat_id, user_tg_msg_id)"
        )
        rcols = {row[1] for row in self._db.execute("PRAGMA table_info(turn_replies)")}
        if "sent_chars" not in rcols:
            self._db.execute(
                "ALTER TABLE turn_replies ADD COLUMN sent_chars INTEGER NOT NULL DEFAULT 0"
            )
        if "sent_prefix" not in rcols:
            self._db.execute(
                "ALTER TABLE turn_replies ADD COLUMN sent_prefix TEXT NOT NULL DEFAULT ''"
            )
        ccols = {row[1] for row in self._db.execute("PRAGMA table_info(callbacks)")}
        for col, decl in (
            ("submitted", "INTEGER NOT NULL DEFAULT 0"),
            ("chat_id", "INTEGER"),
            ("thread_id", "INTEGER"),
            ("msg_id", "INTEGER"),
            ("actor", "TEXT NOT NULL DEFAULT ''"),
            ("attempt", "INTEGER NOT NULL DEFAULT 0"),
            ("next_check", "REAL NOT NULL DEFAULT 0"),
            ("claim", "TEXT"),
            ("notice_due", "REAL"),
            ("notice_attempt", "INTEGER NOT NULL DEFAULT 0"),
        ):
            if col not in ccols:
                self._db.execute(f"ALTER TABLE callbacks ADD COLUMN {col} {decl}")
        if "next_check" not in ccols:
            self._db.execute("UPDATE callbacks SET next_check = ts WHERE submitted = 0")
        self._db.execute("CREATE INDEX IF NOT EXISTS idx_callbacks_due"
                         " ON callbacks(submitted, next_check, ts)")
        self._db.execute("CREATE INDEX IF NOT EXISTS idx_callback_notices"
                         " ON callbacks(notice_due) WHERE notice_due IS NOT NULL")

    # -- writes -------------------------------------------------------------
    def create_turn(
        self,
        *,
        account: str,
        session_id: str | None,
        session_key: str,
        chat_id: int,
        thread_id: int | None,
        user_tg_msg_id: int | None,
        callback_claim: tuple[str, str] | None = None,
    ) -> str:
        turn_id = uuid.uuid4().hex
        now = time.time()
        with self._lock, self._db:
            if callback_claim is not None:
                # Fence check and turn insertion must be one write transaction,
                # even when another process recovers an expired pre-turn lease.
                self._db.execute("BEGIN IMMEDIATE")
                live = self._db.execute(
                    "SELECT 1 FROM callbacks WHERE account=? AND callback_query_id=?"
                    " AND submitted=0 AND claim=?", (account, *callback_claim),
                ).fetchone()
                if not live:
                    raise StaleCallbackClaim()
            self._db.execute(
                "INSERT INTO turns (turn_id, account, session_id, session_key, chat_id,"
                " thread_id, user_tg_msg_id, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,?)",
                (turn_id, account, session_id, session_key, chat_id, thread_id,
                 user_tg_msg_id, now, now),
            )
        return turn_id

    def update(self, turn_id: str, **fields: Any) -> None:
        if not fields:
            return
        fields["updated_at"] = time.time()
        cols = ", ".join(f"{key} = ?" for key in fields)
        with self._lock:
            self._db.execute(
                f"UPDATE turns SET {cols} WHERE turn_id = ?", (*fields.values(), turn_id)
            )
            self._db.commit()

    def event(self, turn_id: str, kind: str, detail: Any = "") -> None:
        if not isinstance(detail, str):
            detail = json.dumps(detail, ensure_ascii=False, default=str)[:2000]
        now = time.time()
        with self._lock:
            self._db.execute(
                "INSERT INTO turn_events (turn_id, ts, kind, detail) VALUES (?,?,?,?)",
                (turn_id, now, kind, detail[:2000]),
            )
            self._db.execute(
                "UPDATE turns SET last_event_at = ?, updated_at = ? WHERE turn_id = ?",
                (now, now, turn_id),
            )
            self._db.commit()

    def was_delivered(self, account: str, muse_msg_id: str) -> bool:
        with self._lock:
            row = self._db.execute(
                "SELECT 1 FROM delivered_messages WHERE account = ? AND muse_msg_id = ?",
                (account, muse_msg_id),
            ).fetchone()
        return row is not None

    def note_delivered(self, account: str, muse_msg_id: str, turn_id: str) -> bool:
        """Record a message as delivered, after the send actually returned."""
        with self._lock:
            try:
                self._db.execute(
                    "INSERT INTO delivered_messages (account, muse_msg_id, turn_id, ts)"
                    " VALUES (?,?,?,?)",
                    (account, muse_msg_id, turn_id, time.time()),
                )
                self._db.commit()
                return True
            except sqlite3.IntegrityError:
                # A duplicate insert leaves the connection inside an implicit
                # transaction. Roll it back before any later BEGIN IMMEDIATE
                # (callback advance / claimed create_turn) on this connection.
                self._db.rollback()
                return False

    def forget_delivery(self, account: str, muse_msg_id: str) -> None:
        with self._lock:
            self._db.execute(
                "DELETE FROM delivered_messages WHERE account = ? AND muse_msg_id = ?",
                (account, muse_msg_id),
            )
            self._db.commit()

    def gap_open(self, account: str, session_id: str | None, reason: str) -> int:
        with self._lock:
            cur = self._db.execute(
                "INSERT INTO subscription_gaps (account, session_id, started_at, reason)"
                " VALUES (?,?,?,?)",
                (account, session_id, time.time(), reason[:400]),
            )
            self._db.commit()
            return int(cur.lastrowid)

    def gap_close(self, gap_id: int) -> None:
        with self._lock:
            self._db.execute(
                "UPDATE subscription_gaps SET ended_at = ? WHERE id = ?", (time.time(), gap_id)
            )
            self._db.commit()

    def close(self) -> None:
        with self._lock:
            try:
                self._db.commit()
                self._db.close()
            except Exception:
                pass

    # -- reads --------------------------------------------------------------
    def get(self, turn_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._db.execute("SELECT * FROM turns WHERE turn_id = ?", (turn_id,)).fetchone()
        return dict(row) if row else None

    def recover_turn_status(self, snapshot: dict[str, Any], status: str) -> bool:
        """Never overwrite a newer ACK/terminal transition using a startup snapshot."""
        with self._lock, self._db:
            return bool(self._db.execute(
                "UPDATE turns SET status=?, updated_at=? WHERE turn_id=?"
                " AND status IS ? AND submit_state IS ? AND updated_at=?",
                (status, time.time(), snapshot["turn_id"], snapshot["status"],
                 snapshot["submit_state"], snapshot["updated_at"]),
            ).rowcount)

    def turn_by_user_msg(
        self, account: str, chat_id: int, user_tg_msg_id: int
    ) -> dict[str, Any] | None:
        """Find a turn already created for this exact Telegram message.

        Telegram redelivers an update whose offset was never confirmed, which
        happens when the gateway dies between create_turn() and the offset
        watermark write. Without this lookup the same user message would be
        submitted to Muse twice and the user would get two answers.

        The key is (account, chat_id, message_id): message ids are only unique
        within a chat, and there is no time window — a redelivery after a long
        outage must still be recognised.
        """
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM turns WHERE account = ? AND chat_id = ?"
                " AND user_tg_msg_id = ? ORDER BY created_at DESC LIMIT 1",
                (account, chat_id, user_tg_msg_id),
            ).fetchone()
        return dict(row) if row else None

    # -- durable inbound dedup ----------------------------------------------
    def was_processed(self, account: str, upd_id: int) -> bool:
        with self._lock:
            row = self._db.execute(
                "SELECT 1 FROM processed_updates WHERE account = ? AND upd_id = ?",
                (account, upd_id),
            ).fetchone()
        return row is not None

    def note_processed(self, account: str, upd_id: int) -> None:
        with self._lock:
            self._db.execute(
                "INSERT OR IGNORE INTO processed_updates (account, upd_id, ts)"
                " VALUES (?,?,?)",
                (account, upd_id, time.time()),
            )
            self._db.commit()

    def note_callback(
        self, account: str, callback_query_id: str, approval_id: str, verdict: str,
        *, chat_id: int | None = None, thread_id: int | None = None,
        msg_id: int | None = None, actor: str = "",
    ) -> bool:
        """Record before side effects. Duplicate taps may inspect, not reset, the outbox."""
        now = time.time()
        with self._lock, self._db:
            self._db.execute(
                "INSERT OR IGNORE INTO callbacks (account, callback_query_id, approval_id,"
                " verdict, ts, chat_id, thread_id, msg_id, actor, next_check)"
                " VALUES (?,?,?,?,?,?,?,?,?,?)",
                (account, callback_query_id, approval_id, verdict, now,
                 chat_id, thread_id, msg_id, actor, now),
            )
            row = self._db.execute(
                "SELECT submitted FROM callbacks WHERE account=? AND callback_query_id=?",
                (account, callback_query_id),
            ).fetchone()
            return row[0] == 0

    def mark_callback_submitted(self, account: str, callback_query_id: str) -> None:
        with self._lock, self._db:
            self._db.execute(
                "UPDATE callbacks SET submitted=1, claim=NULL"
                " WHERE account=? AND callback_query_id=? AND submitted=0",
                (account, callback_query_id),
            )

    def mark_callback_unknown(self, account: str, callback_query_id: str) -> None:
        """Terminalize AND enqueue the chat notice in the same transaction."""
        with self._lock, self._db:
            self._db.execute(
                "UPDATE callbacks SET submitted=2, claim=NULL, notice_due=?"
                " WHERE account=? AND callback_query_id=? AND submitted=0",
                (time.time(), account, callback_query_id),
            )

    def _callback_queue(self, notices: bool, limit: int,
                        accounts: Iterable[str] | None) -> list[dict[str, Any]]:
        where = ("notice_due <= ?" if notices else "submitted=0 AND next_check <= ?")
        order = "notice_due" if notices else "next_check"
        args: list[Any] = [time.time()]
        if accounts is not None:
            names = tuple(accounts)
            if not names:
                return []
            where += " AND account IN (" + ",".join("?" for _ in names) + ")"
            args.extend(names)
        with self._lock:
            rows = self._db.execute(
                f"SELECT * FROM callbacks WHERE {where} ORDER BY {order}, ts, rowid LIMIT ?",
                (*args, limit),
            ).fetchall()
        return [dict(row) for row in rows]

    def pending_callbacks(self, limit: int = 100, *,
                          accounts: Iterable[str] | None = None) -> list[dict[str, Any]]:
        """Only due work: a rejected or in-flight old row cannot pin page one."""
        return self._callback_queue(False, limit, accounts)

    def pending_callback_notices(self, limit: int = 100, *,
                                 accounts: Iterable[str] | None = None) -> list[dict[str, Any]]:
        return self._callback_queue(True, limit, accounts)

    def advance_callback(self, account: str, cq: str, *,
                         finished_claim: str | None = None) -> dict[str, Any] | None:
        """Reconcile the durable turn before deciding whether a dispatch is safe.

        A non-None result owns one dispatch. A caller finishing its work may
        reconcile early but must never claim more work here. submitted codes:
        0 pending, 1 handed off, 2 ambiguous (never replay), 3 manual review.
        """
        now = time.time()
        ident = (account, cq)
        with self._lock, self._db:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._db.execute(
                "SELECT * FROM callbacks WHERE account=? AND callback_query_id=?", ident,
            ).fetchone()
            if not row or row["submitted"] != 0:
                return None
            if finished_claim is not None:
                if row["claim"] != finished_claim:
                    return None
            elif row["next_check"] > now:
                return None

            def update(fields: str, *args: Any) -> None:
                self._db.execute("UPDATE callbacks SET " + fields +
                                 " WHERE account=? AND callback_query_id=?", (*args, *ident))

            if row["chat_id"] is None:
                update("submitted=3, claim=NULL")
                log.warning("[%s] approval %s has no chat route; manual review required",
                            account, row["approval_id"])
                return None
            attempt = row["attempt"]
            key = approval_dedup_id(cq, attempt)

            def lookup(msg_id: int):
                return self._db.execute(
                    "SELECT turn_id, submit_state, status FROM turns WHERE account=?"
                    " AND chat_id=? AND user_tg_msg_id=? ORDER BY created_at DESC LIMIT 1",
                    (account, row["chat_id"], msg_id),
                ).fetchone()

            turn = lookup(key)
            if not turn and attempt == 0 and row["msg_id"]:
                turn = lookup(row["msg_id"])  # pre-v3.1.7 card key
            if turn:
                outcome = submit_outcome(turn["submit_state"], turn["status"])
                if outcome == "unknown":
                    terminal = 2
                elif outcome == "acked":
                    terminal = 1
                elif outcome == "rejected":
                    terminal = 0  # positive evidence Muse did NOT execute
                elif finished_claim is not None or row["claim"]:
                    # Handler exited, or its unrenewed lease expired with a
                    # recorded but unacknowledged turn. Never replay it.
                    terminal = 2
                    self._db.execute(
                        "UPDATE turns SET submit_state='unknown', status='unknown', updated_at=?"
                        " WHERE turn_id=?", (now, turn["turn_id"]),
                    )
                else:
                    update("next_check=?", now + CALLBACK_RETRY_BASE)
                    return None
                if terminal:
                    update("submitted=?, claim=NULL, notice_due=?",
                           terminal, now if terminal == 2 else None)
                    if terminal == 2:
                        self._db.execute(
                            "INSERT INTO turn_events (turn_id, ts, kind, detail) VALUES (?,?,?,?)",
                            (turn["turn_id"], now, "callback_unknown_terminal", row["approval_id"]),
                        )
                    return None

            if turn or row["claim"]:
                # Rejected turn, or an attempt that finished/expired before
                # creating a turn. Rotate its fence even if wake failed early.
                if attempt + 1 >= CALLBACK_MAX_ATTEMPTS:
                    update("submitted=3, claim=NULL, notice_due=?", now)
                    log.warning("[%s] approval %s exhausted its attempt budget; manual review required",
                                account, row["approval_id"])
                else:
                    update("attempt=attempt+1, claim=NULL, next_check=?",
                           now + CALLBACK_RETRY_BASE * (2 ** attempt))
                return None

            if attempt >= CALLBACK_MAX_ATTEMPTS:  # migrated unbounded v3.1.7 attempt
                update("submitted=3, notice_due=?", now)
                return None
            token = uuid.uuid4().hex
            update("claim=?, next_check=?", token, now + CALLBACK_CLAIM_LEASE)
            return dict(row, claim=token, dedup_id=key)

    def is_approval_turn(self, account: str, chat_id: int, msg_id: int | None) -> bool:
        if not msg_id:
            return False
        if msg_id < 0:
            return True
        with self._lock:
            return self._db.execute(
                "SELECT 1 FROM callbacks WHERE account=? AND chat_id=? AND msg_id=? LIMIT 1",
                (account, chat_id, msg_id),
            ).fetchone() is not None

    def renew_callback_claims(self, claims: dict[tuple[str, str], str]) -> None:
        """Do not charge a live dispatch a retry merely for waiting on a busy chat."""
        if claims:
            now = time.time()
            with self._lock, self._db:
                self._db.executemany(
                    "UPDATE callbacks SET next_check=? WHERE account=? AND callback_query_id=?"
                    " AND claim=? AND submitted=0",
                    [(now + CALLBACK_CLAIM_LEASE, *key, token) for key, token in claims.items()],
                )

    def claim_callback_notice(self, account: str, cq: str) -> dict[str, Any] | None:
        """Lease Telegram delivery only; this state never enables a Muse submit."""
        now = time.time()
        with self._lock, self._db:
            changed = self._db.execute(
                "UPDATE callbacks SET notice_due=?, notice_attempt=notice_attempt+1"
                " WHERE account=? AND callback_query_id=? AND submitted IN (2,3) AND notice_due<=?",
                (now + CALLBACK_NOTICE_LEASE, account, cq, now),
            ).rowcount
            if changed:
                return dict(self._db.execute(
                    "SELECT * FROM callbacks WHERE account=? AND callback_query_id=?",
                    (account, cq),
                ).fetchone())
            return None

    def finish_callback_notice(self, account: str, cq: str, number: int, sent: bool) -> None:
        # At-least-once: a crash after sendMessage but before COMMIT can repeat
        # a warning, never a verdict. Telegram offers no sendMessage idempotency key.
        due = None if sent else time.time() + min(3600, CALLBACK_RETRY_BASE * 2 ** min(number - 1, 4))
        with self._lock, self._db:
            self._db.execute(
                "UPDATE callbacks SET notice_due=? WHERE account=? AND callback_query_id=?"
                " AND notice_attempt=? AND notice_due IS NOT NULL",
                (due, account, cq, number),
            )

    # -- per-reply persistence ----------------------------------------------
    def save_reply(self, account: str, turn_id: str, reply: "Reply") -> None:
        """Persist one assistant message the moment it changes, so a crash
        between receipt and delivery cannot lose the body. ``sent_chars`` (how
        much of the body already reached Telegram) is preserved across updates."""
        with self._lock:
            self._db.execute(
                "INSERT INTO turn_replies (account, turn_id, muse_msg_id, text, done, updated_at)"
                " VALUES (?,?,?,?,?,?)"
                " ON CONFLICT(account, muse_msg_id) DO UPDATE SET"
                " text=excluded.text, done=excluded.done, updated_at=excluded.updated_at,"
                " turn_id=excluded.turn_id,"
                # If the body no longer starts with what we already sent, the old
                # prefix is meaningless: reset it so the sweep republishes cleanly
                # instead of slicing at a stale coordinate.
                " sent_prefix=CASE WHEN instr(excluded.text, turn_replies.sent_prefix)=1"
                "   THEN turn_replies.sent_prefix ELSE '' END,"
                " sent_chars=CASE WHEN instr(excluded.text, turn_replies.sent_prefix)=1"
                "   THEN turn_replies.sent_chars ELSE 0 END",
                (account, turn_id, reply.message_id, reply.text,
                 1 if reply.done else 0, time.time()),
            )
            self._db.commit()

    def note_partial_sent(self, account: str, muse_msg_id: str, prefix: str) -> None:
        """Record the exact text already published for a body. Storing the prefix
        (not a char count) keeps the coordinate system consistent with the raw
        body: the suffix is only sliced when the body still starts with it."""
        with self._lock:
            self._db.execute(
                "UPDATE turn_replies SET sent_prefix = ?, sent_chars = ?"
                " WHERE account = ? AND muse_msg_id = ?",
                (prefix, len(prefix), account, muse_msg_id),
            )
            self._db.commit()

    def load_replies(self, turn_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM turn_replies WHERE turn_id = ? ORDER BY updated_at",
                (turn_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def has_replies(self, turn_id: str) -> bool:
        with self._lock:
            row = self._db.execute(
                "SELECT 1 FROM turn_replies WHERE turn_id = ? LIMIT 1", (turn_id,)
            ).fetchone()
        return row is not None

    def undelivered_replies(self, limit: int = 200) -> list[dict[str, Any]]:
        """Per-message sweep: bodies with an unsent suffix, oldest first.

        Covers both a completed reply that never reached Telegram (sent_chars=0)
        and a partial whose leading chars were sent but whose remainder was not
        (sent_chars>0). Message granularity matters: a turn whose first reply
        landed but whose second failed must still redeliver the second one.
        """
        marks = ",".join("?" for _ in ("finished", "empty", "abandoned"))
        with self._lock:
            rows = self._db.execute(
                "SELECT r.account, r.turn_id, r.muse_msg_id, r.text, r.done,"
                " r.sent_chars, r.sent_prefix,"
                " t.chat_id, t.thread_id, t.meta, t.session_id"
                " FROM turn_replies r JOIN turns t ON t.turn_id = r.turn_id"
                f" WHERE r.text <> '' AND t.status IN ({marks})"
                " AND NOT EXISTS (SELECT 1 FROM delivered_messages d"
                "  WHERE d.account = r.account AND d.muse_msg_id = r.muse_msg_id)"
                " ORDER BY r.updated_at ASC LIMIT ?",
                (*("finished", "empty", "abandoned"), limit),
            ).fetchall()
        # Keep only rows with a genuine unsent suffix, judged in the raw-text
        # coordinate system: a stale prefix that no longer matches resets to ''.
        out: list[dict[str, Any]] = []
        for row in rows:
            d = dict(row)
            full = d.get("text") or ""
            prefix = d.get("sent_prefix") or ""
            if prefix and not full.startswith(prefix):
                prefix = ""
            if full[len(prefix):].strip():
                d["sent_prefix"] = prefix
                out.append(d)
            elif d.get("done"):
                d["sent_prefix"] = prefix
                d["_empty_done"] = True
                out.append(d)
        return out

    def open_turns(self, account: str | None = None) -> list[dict[str, Any]]:
        marks = ",".join("?" for _ in OPEN_STATUSES)
        sql = f"SELECT * FROM turns WHERE status IN ({marks})"
        args: list[Any] = list(OPEN_STATUSES)
        if account:
            sql += " AND account = ?"
            args.append(account)
        sql += " ORDER BY created_at"
        with self._lock:
            rows = self._db.execute(sql, args).fetchall()
        return [dict(row) for row in rows]

    def count_open(self, account: str) -> int:
        """Turns a driver is actually tracking, for the idle watchdog.

        ``unknown`` is deliberately excluded: a request whose acknowledgement
        was lost is history, not activity, and must not pin the VM awake.
        """
        marks = ",".join("?" for _ in ACTIVE_STATUSES)
        with self._lock:
            row = self._db.execute(
                f"SELECT COUNT(*) FROM turns WHERE account = ? AND status IN ({marks})",
                (account, *ACTIVE_STATUSES),
            ).fetchone()
        return int(row[0]) if row else 0

    def timeline(self, turn_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT ts, kind, detail FROM turn_events WHERE turn_id = ? ORDER BY id",
                (turn_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def undelivered_finished(self, since_sec: float = 86400, limit: int = 20) -> list[dict]:
        """Finished turns whose text never reached Telegram.

        A crash between ``_finalize`` and the send leaves the reply in the
        ledger with no delivery record; without this sweep the text would stay
        there forever.
        """
        cutoff = time.time() - since_sec
        marks = ",".join("?" for _ in ("finished", "empty"))
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM turns WHERE status IN ({m}) AND reply_text <> ''"
                " AND updated_at >= ? AND turn_id NOT IN"
                " (SELECT turn_id FROM delivered_messages) ORDER BY updated_at DESC LIMIT ?".format(m=marks),
                (*("finished", "empty"), cutoff, limit),
            ).fetchall()
        return [dict(row) for row in rows]


# ---------------------------------------------------------------------------
# Subscription: one long-lived subscribe_chat stream per (account, session)
# ---------------------------------------------------------------------------

class ChatSubscription:
    """A persistent NDJSON ``subscribe_chat`` connection to one muse chat.

    The stream outlives any single request: that is the whole point. When the
    upstream drops (Muse VM suspended, service restarted) it reconnects with
    exponential backoff and records the gap, because the SDK offers no cursor
    to replay it from.
    """

    def __init__(
        self,
        *,
        account: str,
        socket_path: str,
        session_id: str | None,
        store: TaskStore,
        on_event: Callable[[dict], None] | None = None,
    ) -> None:
        self.account = account
        self.socket_path = socket_path
        self.session_id = session_id
        self.store = store
        self.on_event = on_event
        self.views: dict[str, TurnView] = {}
        self.ready = asyncio.Event()
        self.connected = False
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._gap_id: int | None = None
        self._backoff = 2.0
        self.last_seq = 0
        self.last_row_seq = 0
        self._held: dict[str, list[dict]] = {}
        self._held_bytes: dict[str, int] = {}
        self.held_overflow: set[str] = set()

    # -- lifecycle ----------------------------------------------------------
    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop.clear()
            self._task = asyncio.create_task(self._run(), name=f"sub:{self.account}")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    def attach(self, turn_id: str, view: TurnView) -> None:
        self.views[turn_id] = view
        self._assign_unbound_owner()

    def detach(self, turn_id: str) -> None:
        self.views.pop(turn_id, None)
        self._held.pop(turn_id, None)
        self._held_bytes.pop(turn_id, None)
        self.held_overflow.discard(turn_id)
        self._assign_unbound_owner()

    def _assign_unbound_owner(self) -> None:
        """Only the newest view claims messages that carry no parent id.

        Two views can be attached at once (a closing turn keeping its tail
        window open while the next request starts); the newest one owns the
        unbound traffic, so nothing is silently dropped by both.
        """
        last = next(reversed(self.views), None) if self.views else None
        for key, view in self.views.items():
            view.only_turn_on_session = key == last

    # -- transport ----------------------------------------------------------
    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                await self._connect_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.connected = False
                self.ready.clear()
                log.warning(
                    "[%s] chat subscription (%s) dropped: %s",
                    self.account,
                    (self.session_id or "main")[:8],
                    exc,
                )
                if self._gap_id is None:
                    self._gap_id = self.store.gap_open(
                        self.account, self.session_id, f"subscription dropped: {exc}"
                    )
            finally:
                self.connected = False
                self.ready.clear()
            if self._stop.is_set():
                break
            await asyncio.sleep(self._backoff)
            self._backoff = min(self._backoff * 2, DEFAULT_RECONNECT_MAX_SEC)

    async def _connect_once(self) -> None:
        path = self.socket_path
        if os.path.isdir(path):
            path = os.path.join(path, "musegadget.sock")
        reader, writer = await asyncio.wait_for(
            asyncio.open_unix_connection(path, limit=MAX_SOCKET_LINE), timeout=10.0
        )
        try:
            request: dict[str, Any] = {"op": "subscribe_chat"}
            if self.session_id:
                request["session_id"] = self.session_id
            writer.write(json.dumps(request).encode() + b"\n")
            await asyncio.wait_for(writer.drain(), timeout=10.0)
            while not self._stop.is_set():
                # No read deadline: an idle chat is not a dead socket, and a
                # spurious reconnect would open a gap we cannot backfill.
                line = await reader.readline()
                if not line:
                    raise ConnectionError("subscription stream closed")
                record = json.loads(line.decode("utf-8"))
                kind = record.get("type")
                if kind == "ready":
                    self.connected = True
                    self.ready.set()
                    self._backoff = 2.0
                    if self._gap_id is not None:
                        self.store.gap_close(self._gap_id)
                        self.store.event(
                            "gap", "subscription_recovered",
                            {"session": self.session_id, "gap_id": self._gap_id},
                        )
                        log.info(
                            "[%s] chat subscription (%s) recovered after gap #%d",
                            self.account, (self.session_id or "main")[:8], self._gap_id,
                        )
                        self._gap_id = None
                    else:
                        log.info(
                            "[%s] chat subscription (%s) ready",
                            self.account, (self.session_id or "main")[:8],
                        )
                elif kind == "chat_event":
                    event = record.get("event")
                    if isinstance(event, dict):
                        seq = event.get("seq")
                        if isinstance(seq, int):
                            if event.get("event") in ROW_EVENTS:
                                if seq > self.last_row_seq:
                                    self.last_row_seq = seq
                            elif seq > self.last_seq:
                                self.last_seq = seq
                        self._dispatch(event)
                elif kind == "error":
                    raise ConnectionError(str(record.get("error") or "subscription error"))
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    def _dispatch(self, event: dict) -> None:
        for turn_id, view in list(self.views.items()):
            if turn_id in self.held_overflow:
                # The driver has not reached its next poll yet. Stop buffering
                # and avoid an unbounded log flood while fail-closed runs.
                continue
            if turn_id in self._held:
                # The turn is still arming its seq baseline; replay after that
                # so the opening state snapshot cannot be mistaken for news.
                held = self._held[turn_id]
                size = len(json.dumps(event, ensure_ascii=False).encode("utf-8"))
                if (len(held) >= MAX_HELD_EVENTS_PER_TURN or
                        self._held_bytes.get(turn_id, 0) + size > MAX_HELD_BYTES_PER_TURN):
                    # Never silently drop a bound reply: mark overflow, discard
                    # the buffer to cap memory, and let the driver fail closed.
                    self.held_overflow.add(turn_id)
                    held.clear()
                    self._held_bytes[turn_id] = 0
                    log.error("[%s] held event buffer overflow for turn %s; "
                              "tracking will fail closed", self.account, turn_id)
                else:
                    held.append(event)
                    self._held_bytes[turn_id] = self._held_bytes.get(turn_id, 0) + size
                continue
            self._feed_view(turn_id, view, event)
        if self.on_event is not None:
            self.on_event(event)

    def _feed_view(self, turn_id: str, view: TurnView, event: dict) -> None:
        try:
            emitted = view.feed(event)
        except Exception as exc:
            log.warning("[%s] turn %s could not read an event: %s", self.account, turn_id, exc)
            return
        for item in emitted:
            kind, rest = item[0], item[1:]
            if kind == "reply" and rest and hasattr(rest[0], "as_dict"):
                # Persist the body the moment it changes: a crash before
                # delivery must not lose text that was already received.
                try:
                    self.store.save_reply(self.account, turn_id, rest[0])
                except Exception:
                    log.warning("[%s] could not persist reply for %s",
                                self.account, turn_id, exc_info=True)
                rest = (rest[0].as_dict(),)
            elif kind == "task" and len(rest) >= 2 and isinstance(rest[1], str):
                try:
                    self.store.update(turn_id, task_id=rest[1])
                except Exception:
                    pass
            # A ledger write failure must not tear down the whole subscription
            # (which would drop every other turn's live events too); log and go on.
            try:
                self.store.event(turn_id, kind, rest)
            except Exception:
                log.warning("[%s] could not record %s event for %s",
                            self.account, kind, turn_id, exc_info=True)
        view.changed.set()

    def hold(self, turn_id: str) -> None:
        """Buffer events for a turn until its seq baseline is armed."""
        self._held.setdefault(turn_id, [])
        self._held_bytes[turn_id] = 0
        self.held_overflow.discard(turn_id)

    def release(self, turn_id: str) -> None:
        events = self._held.pop(turn_id, [])
        self._held_bytes.pop(turn_id, None)
        view = self.views.get(turn_id)
        if view is None:
            return
        for event in events:
            self._feed_view(turn_id, view, event)

    async def wait_ready(self, timeout: float) -> bool:
        if self.connected:
            return True
        try:
            await asyncio.wait_for(self.ready.wait(), timeout)
            return True
        except asyncio.TimeoutError:
            return False


class SubscriptionHub:
    """Owns every chat subscription of one account, keyed by session."""

    def __init__(
        self,
        *,
        account: str,
        socket_path: str,
        store: TaskStore,
        on_event: Callable[[dict], None] | None = None,
    ) -> None:
        self.account = account
        self.socket_path = socket_path
        self.store = store
        self.on_event = on_event
        self._subs: dict[str, ChatSubscription] = {}

    @staticmethod
    def key(session_id: str | None) -> str:
        return session_id or "__main__"

    def get(self, session_id: str | None) -> ChatSubscription:
        key = self.key(session_id)
        sub = self._subs.get(key)
        if sub is None:
            sub = ChatSubscription(
                account=self.account,
                socket_path=self.socket_path,
                session_id=session_id,
                store=self.store,
                on_event=self.on_event,
            )
            self._subs[key] = sub
        sub.start()
        return sub

    async def ensure_ready(self, session_id: str | None, timeout: float) -> ChatSubscription | None:
        sub = self.get(session_id)
        return sub if await sub.wait_ready(timeout) else None

    async def shutdown(self) -> None:
        for sub in list(self._subs.values()):
            await sub.stop()
        self._subs.clear()


# ---------------------------------------------------------------------------
# Sending without waiting
# ---------------------------------------------------------------------------

async def send_without_wait(
    socket_path: str,
    *,
    message: str,
    session_id: str | None,
    image: dict[str, str] | None = None,
    timeout: float = 120.0,
    max_line: int = 4 * 1024 * 1024,
) -> dict[str, Any]:
    """Post a user message and return the acknowledgement.

    No ``wait`` key is sent, so musegadget forwards and answers at once instead
    of holding the connection until a deadline it would then enforce.
    """
    path = socket_path
    if os.path.isdir(path):
        path = os.path.join(path, "musegadget.sock")
    reader, writer = await asyncio.wait_for(
        asyncio.open_unix_connection(path, limit=max_line), timeout=min(10.0, timeout)
    )
    try:
        payload: dict[str, Any] = {"message": message}
        if session_id:
            payload["session_id"] = session_id
        if image:
            payload["image"] = image
        writer.write(json.dumps(payload, ensure_ascii=False).encode("utf-8") + b"\n")
        await asyncio.wait_for(writer.drain(), timeout=10.0)
        line = await asyncio.wait_for(reader.readline(), timeout=timeout)
        if not line:
            raise ConnectionError("musegadget socket closed without a response")
        return json.loads(line.decode("utf-8"))
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


def ack_ids(ack: dict[str, Any]) -> set[str]:
    """Message ids Muse acknowledged, whether the reply is wrapped or not."""
    for candidate in (ack.get("response"), ack.get("result"), ack):
        result = candidate if isinstance(candidate, dict) else None
        if result is None:
            continue
        ids = {
            result[key]
            for key in ("message_id", "reply_to_message_id")
            if isinstance(result.get(key), str) and result[key]
        }
        if ids:
            return ids
    return set()
