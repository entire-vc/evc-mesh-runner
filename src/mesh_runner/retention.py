"""Bounded registry maintenance on the supervisor's own worker connection.

Keep task history together across agents. A completed attempt can still be
part of a live task, own a workspace or carry a pending delivery. Only the
known disposable per-turn marks expire. Claims, receipts and unknown keys
survive even when the attempt history is gone.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import sqlite3
import threading
from contextlib import closing
from pathlib import Path

from . import lifecycle
from .store import OPEN_FILTER, iso, now

log = logging.getLogger("mesh_runner")
HISTORY = dt.timedelta(days=30)
INTERVAL = 3600
BATCH = 16
EVENT_LIMIT = 512
VACUUM_PAGES = 128
SETTLED = (lifecycle.COMPLETED, lifecycle.ABORTED, lifecycle.ABORTED_NOTIFIED)
TURN_MARKS = ("turn_work", "turn_launch", "outcome_source", "compactions", "auth_launch", "workspace_scope")


def _pending(raw: str) -> bool:
    try:
        wait = json.loads(raw)
    except ValueError:
        return True
    return not isinstance(wait, dict) or any(
        key.endswith(("_intent", "_delivery", "_pending")) or key in ("native_grant", "unsent_scope_recovery")
        for key in wait)


def _prune(db: sqlite3.Connection, task: str, cutoff: str, pinned: set[str], targets: set[str]) -> int:
    if not task or task.startswith(("_", "@", "*")) or task.lower() in targets or task[:8].lower() in targets:
        return 0
    rows = db.execute(
        "SELECT id, agent, state, updated_at, wait, checkout FROM attempts WHERE task_id=?", (task,)
    ).fetchall()
    if any(state not in SETTLED or not updated or updated >= cutoff or key in pinned
           or checkout != "{}" or _pending(wait)
           for key, agent, state, updated, wait, checkout in rows):
        return 0
    agents = {row[1] for row in rows}
    for agent in agents:
        if db.execute("SELECT 1 FROM marks WHERE agent=? AND task_id=? AND "
                      "(at>=? OR (value!='' AND key IN ('checkout_pending','release_pending',"
                      "'gate_release_pending'))) LIMIT 1", (agent, task, cutoff)).fetchone():
            return 0
    for key, *_ in rows:
        if db.execute("SELECT 1 FROM events WHERE attempt=? AND at>=? LIMIT 1",
                      (key, cutoff)).fetchone():
            return 0

    # A large task may need several passes. Keep its parent rows until all
    # children are gone, and recheck eligibility on each pass.
    remaining = EVENT_LIMIT
    for key, *_ in rows:
        deleted = db.execute(
            "DELETE FROM events WHERE rowid IN (SELECT rowid FROM events WHERE attempt=? LIMIT ?)",
            (key, remaining)).rowcount
        remaining -= deleted
        if not remaining:
            return 0
    for agent in agents:
        db.execute(f"DELETE FROM marks WHERE agent=? AND task_id=? AND key IN ({','.join('?' * len(TURN_MARKS))})",
                   (agent, task, *TURN_MARKS))
    return db.execute("DELETE FROM attempts WHERE task_id=?", (task,)).rowcount


def _pinned(db: sqlite3.Connection) -> set[str]:
    tables = {name for name, in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    pinned = set()
    for table in ("slots", "workspace_checkpoints", "maintenance_windows",
                  "isolated_operation_grants", "git_index_requests"):
        if table in tables:
            pinned.update(key for key, in db.execute(f"SELECT attempt FROM {table} WHERE attempt!=''"))
    return pinned


def _targets(db: sqlite3.Connection) -> set[str] | None:
    targets = set()
    for raw, in db.execute(f"SELECT wait FROM attempts WHERE {OPEN_FILTER}"):
        try:
            wait = json.loads(raw)
        except ValueError:
            return None
        if not isinstance(wait, dict):
            return None
        targets.update(str(wait[key]).lower() for key in ("target_id", "target") if wait.get(key))
    return targets


def sweep(path: Path, current: dt.datetime, stop: threading.Event | None = None) -> None:
    """Skip a busy batch until the next pass. Let lane writers run between batches."""
    stop = stop or threading.Event()
    cutoff = iso(current - HISTORY)
    with closing(sqlite3.connect(path.absolute().as_uri() + "?mode=rw", uri=True,
                                 timeout=0, isolation_level=None)) as db:
        cursor = removed = 0
        try:
            while not stop.is_set():
                candidates = db.execute(
                    "SELECT rowid, task_id FROM attempts WHERE rowid>? AND updated_at<? "
                    "AND state IN (?,?,?) ORDER BY rowid LIMIT ?", (cursor, cutoff, *SETTLED, BATCH)
                ).fetchall()
                if not candidates:
                    break
                cursor = candidates[-1][0]
                try:
                    db.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError as exc:
                    if exc.sqlite_errorcode & 0xff != sqlite3.SQLITE_BUSY:
                        raise
                    stop.wait(0.1)
                    continue
                with db:
                    targets = _targets(db)
                    if targets is None:
                        log.warning("registry retention paused: unreadable live wait")
                        break
                    pinned = _pinned(db)
                    for task in {row[1] for row in candidates}:
                        removed += _prune(db, task, cutoff, pinned, targets)
                stop.wait(0.01)
            if not stop.is_set() and db.execute("PRAGMA auto_vacuum").fetchone()[0] == 2:
                db.execute(f"PRAGMA incremental_vacuum({VACUUM_PAGES})").fetchall()
        except sqlite3.OperationalError as exc:
            if exc.sqlite_errorcode & 0xff != sqlite3.SQLITE_BUSY:
                raise
        if removed:
            log.info("registry retention: removed %d attempts, %d reusable pages",
                     removed, db.execute("PRAGMA freelist_count").fetchone()[0])


def run(path: Path, stop: threading.Event) -> None:
    while not stop.is_set():
        try:
            sweep(path, now(), stop)
        except sqlite3.Error:
            log.exception("registry retention failed")
        stop.wait(INTERVAL)
