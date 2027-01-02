"""Durable attempt registry (SQLite).

One row per execution of one task by one agent. An attempt owns a native
harness session (Claude session id / Codex thread id), a workspace lease and,
while it runs, the Mesh checkout. It survives runner restarts: the harness
process writes its event stream to a file, so a restarted runner re-attaches
by pid and log path instead of starting a second writer.

States (the changes between them are one table: ``lifecycle.TRANSITIONS``):
    starting   process spawned, native session id not yet confirmed
    running    a turn is in progress
    waiting    turn ended with a WAIT; slot free, session and workspace kept
    ready      wake condition met (or NEXT); needs a slot to resume
    completed  task left the agent's active statuses
    failed     gave up (no outcome, repeated crashes); workspace kept for a human
    unknown    process outcome cannot be established; counts as occupied
    aborted    never started (checkout refused, no workspace); nothing to clean up
    archived-lane  lane absent from this host; history kept, no remote effects
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import sqlite3
import uuid
from dataclasses import dataclass, field, fields
from pathlib import Path

from . import lifecycle
from .selection import parse_time

log = logging.getLogger("mesh_runner")

ACTIVE = ("starting", "running", "unknown")          # occupy a slot
OPEN = ACTIVE + ("waiting", "ready")                  # hold the task for this agent
# events of an attempt whose turn the runner read to its end (an outcome, or none): it held a round
REVIEW_ROUND_EVENTS = ("readable_outcome", "no_outcome", "late_outcome_refused")
assert set(OPEN) == set(lifecycle.LIVE)

# Use the same literal predicate when a query needs the partial index.
OPEN_FILTER = "state IN ('starting','running','unknown','waiting','ready')"
SCHEMA = f"""
CREATE TABLE IF NOT EXISTS attempts (
    id TEXT PRIMARY KEY,
    agent TEXT NOT NULL,
    task_id TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    harness TEXT NOT NULL,
    state TEXT NOT NULL,
    session_id TEXT NOT NULL DEFAULT '',
    pid INTEGER NOT NULL DEFAULT 0,
    log_path TEXT NOT NULL DEFAULT '',
    workspaces TEXT NOT NULL DEFAULT '[]',
    checkout TEXT NOT NULL DEFAULT '{{}}',
    wait TEXT NOT NULL DEFAULT '{{}}',
    wake_text TEXT NOT NULL DEFAULT '',
    turns INTEGER NOT NULL DEFAULT 0,
    no_outcome INTEGER NOT NULL DEFAULT 0,
    turn_started_at TEXT NOT NULL DEFAULT '',
    source_read_at TEXT NOT NULL DEFAULT '',
    stamp TEXT NOT NULL DEFAULT '',
    leader_done_at TEXT NOT NULL DEFAULT '',
    mode TEXT NOT NULL DEFAULT 'work',
    work_class TEXT NOT NULL DEFAULT 'standard',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    queue_order TEXT
);
CREATE INDEX IF NOT EXISTS attempts_agent_state ON attempts(agent, state);
CREATE INDEX IF NOT EXISTS attempts_task ON attempts(task_id);
CREATE INDEX IF NOT EXISTS attempts_agent_task_state ON attempts(agent, task_id, state);
CREATE INDEX IF NOT EXISTS attempts_agent_intent
    ON attempts(agent) WHERE instr(wait, 'interactive_prompt_intent') > 0;
CREATE UNIQUE INDEX IF NOT EXISTS attempts_one_open_per_task
    ON attempts(agent, task_id) WHERE {OPEN_FILTER};
CREATE TABLE IF NOT EXISTS marks (
    agent TEXT NOT NULL, task_id TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, at TEXT NOT NULL,
    PRIMARY KEY (agent, task_id, key)
);
CREATE INDEX IF NOT EXISTS marks_agent_key_nonempty ON marks(agent, key) WHERE value != '';
CREATE INDEX IF NOT EXISTS marks_task_key_nonempty ON marks(task_id, key) WHERE value != '';
CREATE TABLE IF NOT EXISTS isolated_operation_grants (
    grant_id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL,
    lane TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    attempt TEXT NOT NULL,
    turn INTEGER NOT NULL,
    checkout_generation INTEGER NOT NULL,
    expires_at_unix REAL NOT NULL,
    operation TEXT NOT NULL,
    consumed_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    at TEXT NOT NULL, attempt TEXT NOT NULL, kind TEXT NOT NULL, detail TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS events_attempt_kind_at ON events(attempt, kind, at);
CREATE INDEX IF NOT EXISTS events_kind_at ON events(kind, at);
"""


def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso(t: dt.datetime | None = None) -> str:
    return (t or now()).isoformat(timespec="milliseconds")


def fence_record(store: Store, lane: str) -> dict | None:
    """Read without creating or migrating transfer state on ordinary startup."""
    if not store.db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='lane_transfers'").fetchone():
        return None
    row = store.db.execute("SELECT * FROM lane_transfers WHERE lane=?", (lane,)).fetchone()
    return dict(row) if row else None


@dataclass
class Attempt:
    id: str
    agent: str
    task_id: str
    harness: str
    state: str
    title: str = ""
    session_id: str = ""
    pid: int = 0
    log_path: str = ""
    workspaces: list = field(default_factory=list)
    checkout: dict = field(default_factory=dict)
    wait: dict = field(default_factory=dict)
    wake_text: str = ""
    turns: int = 0
    no_outcome: int = 0
    turn_started_at: str = ""
    source_read_at: str = ""            # when the spawned turn could first read the task body (spawn evidence)
    stamp: str = ""
    leader_done_at: str = ""
    mode: str = "work"                  # work: todo/in_progress task; review: a task in review
    created_at: str = ""
    updated_at: str = ""
    note: str = ""
    queue_order: dict = field(default_factory=dict)
    work_class: str = "standard"

    @property
    def task8(self) -> str:
        return self.task_id[:8]


_JSON = {"workspaces", "checkout", "wait", "queue_order"}


class Store:
    def __init__(self, path: str | Path, *, initialize: bool = True, readonly: bool = False):
        """Open a registry; offline tooling may opt out of all schema changes.

        With initialize=False the file must already exist. The caller owns the
        supervisor lock and is responsible for validating the schema before use.
        """
        if readonly and initialize:
            raise ValueError("read-only stores cannot initialize the registry")
        if initialize:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.path = Path(path)
        # created on the main thread, then used by exactly one thread (Runner.run_forever): a lane's
        # store by its agent thread, the runner's store by the status loop. Never iterate one
        # connection from two threads: rows come back reset (empty or garbage) under concurrency,
        # and while the other thread's statement is open this connection holds a read snapshot, so
        # its next write fails at once with "database is locked": SQLite does not call the busy
        # handler for a connection that already reads. Another thread opens its own Store.
        mode = "ro" if readonly else "rw"
        location = str(path) if initialize else Path(path).absolute().as_uri() + f"?mode={mode}"
        self.db = sqlite3.connect(location, uri=not initialize,
                                  isolation_level=None, timeout=30, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        if not initialize:
            return
        # SQLite needs the pointer map before the first table. An existing registry
        # without it can reuse freed pages, but enabling it there requires a full VACUUM.
        if not self.db.execute("PRAGMA page_count").fetchone()[0]:
            self.db.execute("PRAGMA auto_vacuum=INCREMENTAL")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA cache_size=-32768")
        self.db.executescript(SCHEMA)
        from .maintenance import SCHEMA as MAINTENANCE_SCHEMA
        self.db.executescript(MAINTENANCE_SCHEMA)
        cols = {r[1] for r in self.db.execute("PRAGMA table_info(attempts)")}
        for col, default in (("stamp", ""), ("leader_done_at", ""), ("mode", "work"), ("source_read_at", ""),
                             ("work_class", "standard")):
            if col not in cols:
                self.db.execute(f"ALTER TABLE attempts ADD COLUMN {col} TEXT NOT NULL DEFAULT '{default}'")
        if "queue_order" not in cols:
            # NULL identifies attempts written before the runner recorded dispatch evidence.
            self.db.execute("ALTER TABLE attempts ADD COLUMN queue_order TEXT")

    def close(self) -> None:
        self.db.close()

    def _row(self, row: sqlite3.Row) -> Attempt:
        # columns this version does not know come from a newer runner sharing the
        # file (a plan run, or a rollback after an upgrade): ignore them
        known = {f.name for f in fields(Attempt)}
        data = {k: v for k, v in dict(row).items() if k in known}
        for k in _JSON:
            data[k] = json.loads(data[k] or ("[]" if k == "workspaces" else "{}"))
        return Attempt(**data)

    def mark(self, agent: str, task_id: str, key: str, value: str | None = None) -> tuple[str, str] | None:
        """Small per-task memory (review feeds, parent fingerprints). With a value:
        write it and return None; without: return (value, at) or None."""
        if value is not None:
            self.db.execute("INSERT INTO marks VALUES (?,?,?,?,?) ON CONFLICT(agent,task_id,key) "
                            "DO UPDATE SET value=excluded.value, at=excluded.at", (agent, task_id, key, value, iso()))
            return None
        row = self.db.execute("SELECT value, at FROM marks WHERE agent=? AND task_id=? AND key=?",
                              (agent, task_id, key)).fetchone()
        return (row[0], row[1]) if row else None

    def claim(self, agent: str, task_id: str, key: str, value: str) -> bool:
        """Set the mark to ``value`` unless it already holds it, in one statement: True for
        the one caller that set it. Concurrent agent threads cannot both claim the same value."""
        cur = self.db.execute(
            "INSERT INTO marks VALUES (?,?,?,?,?) ON CONFLICT(agent,task_id,key) "
            "DO UPDATE SET value=excluded.value, at=excluded.at WHERE marks.value != excluded.value",
            (agent, task_id, key, value, iso()))
        return cur.rowcount == 1

    def add_mark(self, agent: str, task_id: str, key: str, value: str) -> bool:
        """Create the mark only if it does not exist yet: True for the one caller that created it."""
        return self.db.execute(
            "INSERT INTO marks VALUES (?,?,?,?,?) ON CONFLICT(agent,task_id,key) DO NOTHING",
            (agent, task_id, key, value, iso())).rowcount == 1

    def compare_mark(self, agent: str, task_id: str, key: str, expected: str, value: str) -> bool:
        """Fenced single-statement update; an old event cannot clear a newer hold."""
        return self.db.execute(
            "UPDATE marks SET value=?, at=? WHERE agent=? AND task_id=? AND key=? AND value=?",
            (value, iso(), agent, task_id, key, expected)).rowcount == 1

    def clear_marks(self, agent: str, key: str) -> None:
        """Empty ``key`` on every task of ``agent`` (a streak that a hold of the whole runner broke)."""
        self.db.execute("UPDATE marks SET value='' WHERE agent=? AND key=? AND value!=''", (agent, key))

    def marked(self, agent: str, key: str) -> dict[str, str]:
        """Every task with a non-empty ``key`` mark: task id -> value."""
        rows = self.db.execute("SELECT task_id, value FROM marks WHERE agent=? AND key=? AND value!=''", (agent, key))
        return {r[0]: r[1] for r in rows}

    def task_marks(self, agent: str, task_id: str, prefix: str) -> dict[str, str]:
        """Every non-empty mark of this lane on the task whose key starts with ``prefix``: key -> value."""
        rows = self.db.execute("SELECT key, value FROM marks WHERE agent=? AND task_id=? AND value!='' "
                               "AND substr(key, 1, ?)=?", (agent, task_id, len(prefix), prefix))
        return {r[0]: r[1] for r in rows}

    def mark_holders(self, task_id: str, key: str) -> dict[str, str]:
        """Every lane of this store with a non-empty ``key`` mark on the task: agent -> value."""
        rows = self.db.execute("SELECT agent, value FROM marks WHERE task_id=? AND key=? AND value!=''",
                               (task_id, key))
        return {r[0]: r[1] for r in rows}

    def tasks_seen(self, agent: str, since: dt.datetime) -> set[str]:
        """Tasks this agent had an attempt on, or kept a mark for, since ``since``."""
        cutoff = iso(since)
        rows = self.db.execute("SELECT task_id FROM attempts WHERE agent=? AND updated_at>=? UNION "
                               "SELECT task_id FROM marks WHERE agent=? AND at>=? AND task_id NOT LIKE '\\_%' "
                               "ESCAPE '\\'", (agent, cutoff, agent, cutoff))
        return {r[0] for r in rows}

    def create(self, agent: str, task_id: str, harness: str, title: str = "", mode: str = "work",
               cap_rearm: str | None = None, queue_order: dict | None = None, *, work_class: str = "standard") -> Attempt:
        """Reserve a new attempt. Raises sqlite3.IntegrityError when the agent
        already holds an open attempt on this task (one writer per task)."""
        a = Attempt(id=str(uuid.uuid4()), agent=agent, task_id=task_id, harness=harness,
                    state="starting", title=title, created_at=iso(), updated_at=iso(), mode=mode,
                    queue_order=queue_order or {}, work_class=work_class)
        cols = [f.name for f in fields(Attempt)]
        vals = [json.dumps(getattr(a, c)) if c in _JSON else getattr(a, c) for c in cols]
        if cap_rearm is not None:
            self.db.execute("BEGIN IMMEDIATE")
        try:
            if cap_rearm is not None:
                from . import cap_rearm as rearm
                grant = rearm.pending(self, agent, task_id)
                if not grant or grant["id"] != cap_rearm:
                    raise sqlite3.IntegrityError("cap rearm no longer available")
                if self.db.execute("SELECT 1 FROM attempts WHERE task_id=? AND state IN (" +
                                   ",".join("?" for _ in OPEN) + ") LIMIT 1",
                                   (task_id, *OPEN)).fetchone():
                    raise sqlite3.IntegrityError("task has an open attempt")
            self.db.execute(f"INSERT INTO attempts ({','.join(cols)}) VALUES ({','.join('?' * len(cols))})", vals)
            self.event(a.id, "created", task_id)
            if cap_rearm is not None:
                self.mark(agent, task_id, "cap_rearm", "")
                self.mark(agent, task_id, "cap_rearm_audit:" + cap_rearm,
                          json.dumps({**grant, "consumed_at": iso(), "attempt": a.id}))
                self.event(a.id, "cap_rearm_consumed", cap_rearm)
                self.db.execute("COMMIT")
        except BaseException:
            if cap_rearm is not None:
                self.db.execute("ROLLBACK")
            raise
        return a

    def update(self, a: Attempt, expect: str | tuple[str, ...] | None = None, **changes) -> bool:
        """Write ``changes``. With ``expect``, only if the stored state is one of
        those; returns False (and leaves ``a`` untouched) when it is not."""
        if "state" in changes:
            verdict = lifecycle.check(a.state, changes["state"])
            if verdict == lifecycle.REFUSED:
                # an ended attempt never runs again: a new execution of the task is a new attempt
                self.event(a.id, "refused_transition", f"{a.state}->{changes['state']}")
                log.error("attempt %s: refused state change %s -> %s (the attempt has ended)",
                          a.id[:8], a.state, changes["state"])
                return False
            if verdict == lifecycle.UNLISTED and lifecycle.STRICT and lifecycle.seed(a):
                verdict = lifecycle.OK
            if verdict == lifecycle.UNLISTED:
                if lifecycle.STRICT:
                    raise lifecycle.UnlistedTransition(f"{a.state} -> {changes['state']} is not in lifecycle.TRANSITIONS")
                self.event(a.id, "unlisted_transition", f"{a.state}->{changes['state']}")
                log.warning("attempt %s: state change %s -> %s is not in the lifecycle table; applied",
                            a.id[:8], a.state, changes["state"])
        keys = list(changes) + ["updated_at"]
        stamp = iso()
        vals = [json.dumps(changes[k]) if k in _JSON else changes[k] for k in changes] + [stamp]
        q = f"UPDATE attempts SET {','.join(k + '=?' for k in keys)} WHERE id=?"
        args = vals + [a.id]
        if expect:
            expect = (expect,) if isinstance(expect, str) else expect
            q += f" AND state IN ({','.join('?' * len(expect))})"
            args += list(expect)
        owned = not getattr(self.db, "in_transaction", False) and "state" in changes
        if owned:
            self.db.execute("BEGIN IMMEDIATE")
        try:
            if self.db.execute(q, args).rowcount != 1:
                if owned and getattr(self.db, "in_transaction", False):
                    self.db.execute("ROLLBACK")
                return False
            if "state" in changes:
                self.event(a.id, "state", changes["state"])
        except BaseException:
            if owned and getattr(self.db, "in_transaction", False):
                self.db.execute("ROLLBACK")
            raise
        if owned and getattr(self.db, "in_transaction", False):
            self.db.execute("COMMIT")
        for k, v in changes.items():
            setattr(a, k, v)
        a.updated_at = stamp
        return True

    def update_with_marks(self, a: Attempt, marks: dict[str, str], expect=None, expect_wait=None, validate=None, **changes) -> bool:
        """Commit an owned state transition and its observation receipts together.

        A failed CAS never acknowledges delivery. For waiting -> ready, the
        durable wake text is the outbox; restart can resume it without re-reading CI.

        The transaction opens with BEGIN IMMEDIATE. A bare SAVEPOINT starts a
        deferred transaction: the CAS read below would pin a WAL snapshot, and
        the first write would then fail at once with SQLITE_BUSY_SNAPSHOT
        ("database is locked", busy timeout not honoured) whenever another
        connection committed in between. Taking the write lock first makes
        the wait for a concurrent writer an ordinary busy-timeout wait.
        """
        owned = not self.db.in_transaction
        if owned:
            self.db.execute("BEGIN IMMEDIATE")
        try:
            result = self._update_with_marks(a, marks, expect, expect_wait, validate, changes)
        except BaseException:
            if owned and self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise
        if owned and self.db.in_transaction:
            self.db.execute("COMMIT")
        return result

    def _update_with_marks(self, a: Attempt, marks: dict[str, str], expect, expect_wait, validate, changes: dict) -> bool:
        original = {f.name: getattr(a, f.name) for f in fields(Attempt)}
        self.db.execute("SAVEPOINT observation_delivery")
        try:
            if expect_wait is not None:
                saved = self.db.execute('SELECT wait FROM attempts WHERE id=?', (a.id,)).fetchone()
                if not saved or json.loads(saved[0]) != expect_wait:
                    self.db.execute("ROLLBACK TO observation_delivery")
                    self.db.execute("RELEASE observation_delivery")
                    return False
            if not self.update(a, expect=expect, **changes):
                self.db.execute("ROLLBACK TO observation_delivery")
                self.db.execute("RELEASE observation_delivery")
                return False
            for key, value in marks.items():
                self.mark(a.agent, a.task_id, key, value)
            if validate is not None and not validate():
                for name, value in original.items():
                    setattr(a, name, value)
                self.db.execute("ROLLBACK TO observation_delivery")
                self.db.execute("RELEASE observation_delivery")
                return False
            self.db.execute("RELEASE observation_delivery")
            return True
        except Exception:
            for key, value in original.items():
                setattr(a, key, value)
            self.db.execute("ROLLBACK TO observation_delivery")
            self.db.execute("RELEASE observation_delivery")
            raise

    def get(self, attempt_id: str) -> Attempt | None:
        row = self.db.execute("SELECT * FROM attempts WHERE id=?", (attempt_id,)).fetchone()
        return self._row(row) if row else None

    def other_sessions(self, attempt_id: str) -> frozenset:
        """Bound session ids that belong to attempts other than `attempt_id`; an id this attempt also owns is
        excluded."""
        bound: dict[str, set] = {}
        for key, sid in self.db.execute("SELECT id, session_id FROM attempts WHERE session_id != ''"):
            bound.setdefault(sid, set()).add(key)
        return frozenset(sid for sid, owners in bound.items() if attempt_id not in owners)

    def by_state(self, agent: str, states: tuple[str, ...]) -> list[Attempt]:
        q = f"SELECT * FROM attempts WHERE agent=? AND state IN ({','.join('?' * len(states))}) ORDER BY created_at"
        return [self._row(r) for r in self.db.execute(q, (agent, *states))]

    def by_agent_task_state(self, agent: str, task_id: str, states: tuple[str, ...]) -> list[Attempt]:
        q = (f"SELECT * FROM attempts WHERE agent=? AND task_id=? "
             f"AND state IN ({','.join('?' * len(states))}) ORDER BY created_at")
        return [self._row(r) for r in self.db.execute(q, (agent, task_id, *states))]

    def archive_absent_lanes(self, configured: set[str]) -> int:
        """Only the registry owner calls this, with the accepted host inventory.

        A migrated lane may have an active wait on another host. Keep its local
        history intact and never resolve its Mesh wait or release its checkout.
        """
        from .adapters.base import group_alive
        from .maintenance import ensure, held

        if not configured:
            return 0
        states = ("starting", "running", "waiting", "ready")
        rows = self.db.execute("SELECT * FROM attempts WHERE state IN (?,?,?,?)", states).fetchall()
        ensure(self)
        life = lifecycle.AttemptStateMachine(self)
        count = 0
        for row in rows:
            if row["agent"] in configured:
                continue
            if row["state"] == "waiting" and fence_record(self, row["agent"]) is not None:
                continue
            a = self._row(row)
            if a.wait.get("interactive_prompt_intent") or group_alive(a.pid, a.stamp):
                continue
            if life.to_archived_lane(a, marks={}, expect=a.state, expect_wait=a.wait,
                                     validate=lambda: not held(self, attempt=a.id),
                                     note=f"lane absent from local configuration (was {a.state})"):
                count += 1
        return count

    def terminal_with_intent(self, agent: str) -> list[Attempt]:
        """Ended attempts that still carry a prompt-delivery intent (candidates for proven retirement)."""
        excluded = (*OPEN, lifecycle.ARCHIVED_UNKNOWN)
        q = (f"SELECT * FROM attempts WHERE agent=? AND state NOT IN ({','.join('?' * len(excluded))}) "
             "AND instr(wait, 'interactive_prompt_intent') > 0")
        return [self._row(r) for r in self.db.execute(q, (agent, *excluded))]

    def waiting_on_task(self, task8: str) -> list[Attempt]:
        """Waiting attempts of any agent on the task whose id starts with ``task8``."""
        q = "SELECT * FROM attempts WHERE state='waiting' AND task_id LIKE ?"
        return [self._row(r) for r in self.db.execute(q, (task8.replace("%", "") + "%",))]

    def open_on_task(self, task8: str) -> list[Attempt]:
        """Open attempts (running, waiting, ready) of any agent on the task whose id starts with ``task8``."""
        q = f"SELECT * FROM attempts WHERE state IN ({','.join('?' * len(OPEN))}) AND task_id LIKE ?"
        return [self._row(r) for r in self.db.execute(q, (*OPEN, task8.replace("%", "") + "%"))]

    def on_task(self, task_id: str, since: dt.datetime | None = None) -> list[Attempt]:
        """Attempts of any agent on ``task_id`` (open ones always, closed ones updated
        since ``since`` when given), oldest first."""
        q = "SELECT * FROM attempts WHERE task_id=?"
        args: list = [task_id]
        if since is not None:
            q += f" AND (state IN ({','.join('?' * len(OPEN))}) OR updated_at>=?)"
            args += [*OPEN, iso(since)]
        return [self._row(r) for r in self.db.execute(q + " ORDER BY created_at", args)]

    def delivery_candidates(self, task_id: str) -> list[Attempt]:
        rows = self.db.execute("SELECT * FROM attempts WHERE task_id=? "
                               "AND state NOT IN ('ready','waiting') AND "
                               "(state='archived-unknown' OR json_type(wait,'$.interactive_prompt_intent')='object' OR "
                               "(state IN ('running','unknown') AND json_extract(wait,'$.review_handoff_receipt') IS NOT NULL) OR "
                               "(state='unknown' AND (json_extract(wait,'$.delivery_resolution_attempt')=id OR "
                               "json_extract(wait,'$.codex_resolution_attempt')=id)))",
                               (task_id,))
        return [self._row(row) for row in rows]

    def open_for_task(self, agent: str, task_id: str) -> Attempt | None:
        rows = self.by_state(agent, OPEN)
        return next((a for a in rows if a.task_id == task_id), None)

    def recent(self, agent: str, task_id: str, state: str, within_seconds: int) -> bool:
        cutoff = iso(now() - dt.timedelta(seconds=within_seconds))
        return self.db.execute("SELECT 1 FROM attempts WHERE agent=? AND task_id=? AND state=? AND updated_at>=?",
                               (agent, task_id, state, cutoff)).fetchone() is not None

    def outcomes_today(self, agent: str, task_id: str) -> dict[str, int]:
        """Outcome kinds declared on this task by this agent since UTC midnight."""
        midnight = iso(now().replace(hour=0, minute=0, second=0, microsecond=0))
        rows = self.db.execute(
            "SELECT e.detail, COUNT(*) FROM attempts a CROSS JOIN events e ON e.attempt = a.id "
            "WHERE a.agent=? AND a.task_id=? AND e.kind='outcome' AND e.at>=? GROUP BY e.detail",
            (agent, task_id, midnight))
        used = {k: n for k, n in rows}
        # a NEXT after which the leased worktree changed (commit, diff) did work: it is not spent budget
        worked = self.db.execute(
            "SELECT COUNT(*) FROM attempts a CROSS JOIN events e ON e.attempt = a.id "
            "WHERE a.agent=? AND a.task_id=? AND e.kind='next_work' AND e.at>=?",
            (agent, task_id, midnight)).fetchone()[0]
        if "next" in used:
            used["next"] = max(0, used["next"] - worked)
        return used

    def outcome(self, a: Attempt, kind: str, ci_progress: str = "") -> None:
        """A CI receipt resets idle waits only with its first settled step.

        The provider receipt identity is shared across MR/pipeline aliases. Keep
        its history across attempts and days: replay/flapping cannot reset again.
        Both events commit together, including when recording the receipt fails.
        """
        owned = not getattr(self.db, "in_transaction", False)
        if owned:
            self.db.execute("BEGIN IMMEDIATE")
        self.db.execute("SAVEPOINT task_outcome")
        try:
            self.event(a.id, "outcome", kind)
            if kind == "step" and ci_progress:
                self.db.execute(
                    "INSERT INTO events SELECT ?,?,?,? WHERE NOT EXISTS ("
                    "SELECT 1 FROM attempts a CROSS JOIN events e ON e.attempt=a.id "
                    "WHERE a.agent=? AND a.task_id=? AND e.kind='ci_progress' AND e.detail=?)",
                    (iso(), a.id, "ci_progress", ci_progress, a.agent, a.task_id, ci_progress))
            self.db.execute("RELEASE task_outcome")
        except Exception:
            self.db.execute("ROLLBACK TO task_outcome")
            self.db.execute("RELEASE task_outcome")
            if owned and getattr(self.db, "in_transaction", False):
                self.db.execute("ROLLBACK")
            raise
        if owned and getattr(self.db, "in_transaction", False):
            self.db.execute("COMMIT")

    def finish_outcome(self, a: Attempt, kind: str) -> None:
        """Count the closing receipt once, even if ending the attempt has to be retried."""
        self.db.execute(
            "INSERT INTO events SELECT ?,?,?,? WHERE NOT EXISTS ("
            "SELECT 1 FROM events WHERE attempt=? AND kind='outcome' AND detail IN ('done','review'))",
            (iso(), a.id, "outcome", kind, a.id),
        )

    def idle_waits_today(self, agent: str, task_id: str) -> int:
        """Today's idle waits after the last verified CI step, over all attempts."""
        midnight = iso(now().replace(hour=0, minute=0, second=0, microsecond=0))
        row = self.db.execute(
            "SELECT COUNT(*) FROM attempts a CROSS JOIN events e ON e.attempt=a.id "
            "WHERE a.agent=? AND a.task_id=? AND e.kind='outcome' AND e.detail='wait' AND e.at>=? "
            "AND e.rowid>COALESCE((SELECT MAX(p.rowid) FROM attempts b CROSS JOIN events p ON p.attempt=b.id "
            "WHERE b.agent=? AND b.task_id=? AND p.kind='ci_progress'),0)",
            (agent, task_id, midnight, agent, task_id)).fetchone()
        return int(row[0])

    def recent_outcomes(self, attempt_id: str, limit: int) -> list[str]:
        """The attempt's last ``limit`` declared turn outcomes (step/next/wait), newest first."""
        return [r[0] for r in self.db.execute(
            "SELECT detail FROM events WHERE attempt=? AND kind='outcome' ORDER BY rowid DESC LIMIT ?",
            (attempt_id, limit))]

    def has_next_streak(self, agent: str, task_id: str, limit: int, *, idle_only: bool = False) -> bool:
        """Check the latest work outcomes, including across attempts and UTC days."""
        recent = list(self.db.execute(
            "SELECT e.kind, e.detail FROM attempts a JOIN events e ON e.attempt=a.id "
            "WHERE a.agent=? AND a.task_id=? AND a.mode='work' "
            "AND (e.kind='outcome' OR (? AND e.kind='next_work')) "
            "ORDER BY e.rowid DESC LIMIT ?", (agent, task_id, idle_only, limit)))
        return len(recent) == limit and all(kind == "outcome" and detail == "next" for kind, detail in recent)

    def auth_turns(self, attempt_id: str) -> int:
        """Physical turns the turn budget ignores: ended at authentication before any product work, at the
        provider's refusal of the CLI version, or at its refusal of the content that moved the card to the
        lane's other harness (once per card). DISTINCT makes replaying settlement after a crash idempotent."""
        return int(self.db.execute("SELECT COUNT(DISTINCT detail) FROM events WHERE attempt=? AND kind='auth_only_turn'",
                                   (attempt_id,)).fetchone()[0])

    def outage_lanes(self, since: "dt.datetime") -> int:
        """Agents with a provider-outage turn since ``since``. A host egress failure of one harness
        (``egress_outage`` beside it, same turn) is no provider outage: it never pauses other lanes."""
        return int(self.db.execute(
            "SELECT COUNT(DISTINCT attempts.agent) FROM events JOIN attempts ON attempts.id=events.attempt "
            "WHERE events.kind='provider_outage' AND events.at>=? AND NOT EXISTS (SELECT 1 FROM events e2 "
            "WHERE e2.attempt=events.attempt AND e2.kind='egress_outage' AND e2.detail=events.detail)",
            (iso(since),)).fetchone()[0])

    def starts_today(self, agent: str, task_id: str) -> int:
        """Starts since UTC midnight with a turn beyond proven outages and terminal non-delivery.

        A durable refusal or busy archive identifies the exact registered launch that reached no
        session input. Count earlier turns as before, and keep ambiguous or legacy starts in the
        budget when the store has no proof. Informed starts do not contribute to a loop."""
        midnight = iso(now().replace(hour=0, minute=0, second=0, microsecond=0))
        ended = ",".join("?" for _ in lifecycle.ENDED)
        row = self.db.execute(
            "SELECT COUNT(*) FROM attempts WHERE agent=? AND task_id=? AND created_at>=? AND mode='work' "
            "AND NOT EXISTS (SELECT 1 FROM events WHERE attempt=attempts.id AND kind='informed_start') "
            "AND turns > (SELECT COUNT(DISTINCT detail) FROM events "
            "WHERE attempt=attempts.id AND kind='provider_outage') + "
            f"(state IN ({ended}) AND EXISTS (SELECT 1 FROM marks "
            "WHERE marks.agent=attempts.agent AND marks.task_id=attempts.task_id AND "
            "((key='terminal_unsent_turn:' || attempts.id AND value=CAST(turns AS TEXT)) OR "
            "(key IN ('start_refused_intent:' || attempts.id, 'busy_unsent_intent:' || attempts.id) AND "
            "CASE WHEN json_valid(value) THEN json_extract(value,'$.intent.turn')=turns AND "
            "json_extract(value,'$.intent.log_path')=attempts.log_path END))))",
            (agent, task_id, midnight, *lifecycle.ENDED)).fetchone()
        return int(row[0]) if row else 0

    def review_starts_today(self, agent: str, task_id: str, since: "dt.datetime | None" = None) -> int:
        """Review attempts this agent began on this task since UTC midnight (or since ``since``, a
        reset of the count after a hand-up, when that is later) that held a round: at least one turn
        the runner read to its end (``REVIEW_ROUND_EVENTS``: a readable outcome, or a turn that ended
        without one). An attempt that never got that far through the infrastructure (a quota or limit
        switch, a harness error, a spawn failure, a prompt never proven delivered) reviewed nothing and
        is not counted."""
        floor = now().replace(hour=0, minute=0, second=0, microsecond=0)
        if since is not None and since > floor:
            floor = since
        kinds = ",".join("?" for _ in REVIEW_ROUND_EVENTS)
        row = self.db.execute("SELECT COUNT(*) FROM attempts WHERE agent=? AND task_id=? AND created_at>=? "
                              "AND mode='review' AND turns>0 AND EXISTS (SELECT 1 FROM events "
                              f"WHERE attempt=attempts.id AND kind IN ({kinds}))",
                              (agent, task_id, iso(floor), *REVIEW_ROUND_EVENTS)).fetchone()
        return int(row[0]) if row else 0

    def review_attempts_since(self, agent: str, task_id: str, since: "dt.datetime") -> list[Attempt]:
        """This agent's review attempts on the task created at or after ``since``, oldest first."""
        rows = self.db.execute("SELECT * FROM attempts WHERE agent=? AND task_id=? AND mode='review' "
                               "AND created_at>=? ORDER BY created_at, rowid", (agent, task_id, iso(since)))
        return [self._row(r) for r in rows]

    def held_round(self, attempt_id: str) -> bool:
        """The attempt had a turn the runner read to its end (see ``review_starts_today``)."""
        kinds = ",".join("?" for _ in REVIEW_ROUND_EVENTS)
        return self.db.execute(f"SELECT 1 FROM events WHERE attempt=? AND kind IN ({kinds}) LIMIT 1",
                               (attempt_id, *REVIEW_ROUND_EVENTS)).fetchone() is not None

    def events_since_readable(self, task_id: str, kind: str) -> int:
        """Events of ``kind`` on any attempt of this task (any agent) after its latest
        ``readable_outcome`` (or ``no_outcome_reset``: a give-up re-fed in a fresh session) event:
        a run of misses is counted only while it is unbroken."""
        row = self.db.execute(
            "SELECT COUNT(*) FROM attempts a CROSS JOIN events e ON e.attempt=a.id WHERE a.task_id=? AND e.kind=? "
            "AND e.rowid > COALESCE((SELECT MAX(x.rowid) FROM attempts b CROSS JOIN events x ON x.attempt=b.id "
            "WHERE b.task_id=? AND x.kind IN ('readable_outcome','no_outcome_reset')), 0)",
            (task_id, kind, task_id)).fetchone()
        return int(row[0]) if row else 0

    def events_on_task(self, task_id: str, kind: str) -> int:
        """Events of ``kind`` on any attempt of this task, whatever readable outcomes came since."""
        row = self.db.execute("SELECT COUNT(*) FROM attempts a CROSS JOIN events e ON e.attempt=a.id "
                              "WHERE a.task_id=? AND e.kind=?", (task_id, kind)).fetchone()
        return int(row[0]) if row else 0

    def last_work_session(self, agent: str, task_id: str) -> "tuple[dt.datetime, dict, str] | None":
        """(when it last changed, what it was parked on, how it ended) for this agent's latest
        session on this task that ran a turn; None when there is none."""
        row = self.db.execute("SELECT updated_at, wait, note FROM attempts WHERE agent=? AND task_id=? "
                              "AND turns>0 AND mode='work' ORDER BY updated_at DESC, rowid DESC LIMIT 1",
                              (agent, task_id)).fetchone()
        at = parse_time(row[0]) if row and row[0] else None
        if at is None:
            return None
        try:
            wait = json.loads(row[1] or "{}")
        except ValueError:
            wait = {}
        return at, wait if isinstance(wait, dict) else {}, row[2] or ""

    def previous_work(self, agent: str, task_id: str, exclude: str) -> "Attempt | None":
        """This agent's newest other work attempt on the task that ran at least one turn; None if none."""
        row = self.db.execute("SELECT * FROM attempts WHERE agent=? AND task_id=? AND id!=? AND turns>0 "
                              "AND mode='work' ORDER BY updated_at DESC, rowid DESC LIMIT 1",
                              (agent, task_id, exclude)).fetchone()
        return self._row(row) if row else None

    def work_agents(self, task_id: str) -> list[str]:
        """Every agent that ran at least one work turn on the task (the authors a review answers)."""
        return [r[0] for r in self.db.execute("SELECT DISTINCT agent FROM attempts WHERE task_id=? AND turns>0 "
                                              "AND mode='work' ORDER BY agent", (task_id,))]

    def latest_review(self, task_id: str) -> Attempt | None:
        """The latest review attempt, including one still starting or unsuccessful."""
        row = self.db.execute("SELECT * FROM attempts WHERE task_id=? AND mode='review' "
                              "ORDER BY created_at DESC, rowid DESC LIMIT 1", (task_id,)).fetchone()
        return self._row(row) if row else None

    def active_count(self, agent: str) -> int:
        return len(self.by_state(agent, ACTIVE))

    def event(self, attempt_id: str, kind: str, detail: str = "") -> None:
        self.db.execute("INSERT INTO events VALUES (?,?,?,?)", (iso(), attempt_id, kind, detail[:2000]))

    def events(self, attempt_id: str) -> list[tuple[str, str, str]]:
        return [tuple(r)[0:1] + tuple(r)[2:] for r in
                self.db.execute("SELECT * FROM events WHERE attempt=? ORDER BY rowid", (attempt_id,))]
