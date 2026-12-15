"""Private dispatch evidence for reconciling provider charges."""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from dataclasses import astuple, dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
from uuid import UUID, uuid4


SCHEMA_VERSION = 2
GATE_HEAD = "RES_SPEND_HEAD"
GATE_PROTOCOL = "RES_SPEND_PROTOCOL"
OPS_RESULT_PREFIX = "ops-result:"
JOURNAL_VAR = "_MESH_RUNNER_SPEND_JOURNAL"
MODULE_VAR = "_MESH_RUNNER_SPEND_MODULE"
_COVERAGE_EPOCH = uuid4().hex
SCHEMA = """
CREATE TABLE IF NOT EXISTS turns (
    turn_id TEXT PRIMARY KEY,
    lane TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    artifact_id TEXT,
    artifact_revision TEXT,
    prepared_at TEXT NOT NULL,
    opened_at TEXT,
    closed_at TEXT,
    coverage_epoch TEXT,
    settled_at TEXT,
    conflict INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS turns_subject ON turns(lane, agent_id, task_id);
CREATE TABLE IF NOT EXISTS operations (
    operation_id TEXT PRIMARY KEY,
    turn_id TEXT NOT NULL REFERENCES turns,
    dispatch_at TEXT NOT NULL,
    gateway_request_id TEXT,
    observed_at TEXT,
    completed_at TEXT,
    conflict INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS operations_turn ON operations(turn_id);
CREATE INDEX IF NOT EXISTS operations_gateway ON operations(gateway_request_id);
"""


class Refused(ValueError):
    """The journal cannot establish the requested identity or transition."""


def _uuid(value):
    try:
        ident = UUID(value)
        return ident.int != 0 and str(ident) == value
    except (ValueError, AttributeError, TypeError):
        return False


def _now():
    return datetime.now(timezone.utc).isoformat()


def ops_result_id(revision):
    if isinstance(revision, str) and revision.startswith(OPS_RESULT_PREFIX):
        result = revision.removeprefix(OPS_RESULT_PREFIX)
        if _uuid(result):
            return result
    return None


@dataclass(frozen=True)
class Subject:
    lane: str
    agent_id: str
    task_id: str
    artifact_id: str | None = None
    artifact_revision: str | None = None

    def __post_init__(self):
        if (not isinstance(self.lane, str) or not re.fullmatch(r"[a-zA-Z0-9._-]{1,128}", self.lane)
                or not _uuid(self.agent_id) or not _uuid(self.task_id)):
            raise Refused("invalid spend subject")
        if self.artifact_id is None and self.artifact_revision is None:
            return
        if self.artifact_id == self.task_id and isinstance(self.artifact_revision, str):
            if ops_result_id(self.artifact_revision):
                return
            if re.fullmatch(r"[0-9a-f]{40}", self.artifact_revision) and int(self.artifact_revision, 16):
                return
        raise Refused("invalid spend review binding")


def _connect(path, *, write=False, create=False, timeout=5.0):
    path = Path(path).absolute()
    if create:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(path, os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_WRONLY, 0o600)
        os.close(fd)
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
            or info.st_mode & 0o077 or info.st_nlink != 1):
        raise Refused("spend journal is not private")
    mode = "rw" if write else "ro"
    return sqlite3.connect(path.as_uri() + f"?mode={mode}", uri=True, isolation_level=None, timeout=timeout)


class Journal:
    def __init__(self, path, *, create=True, timeout=5.0):
        self.db = _connect(path, write=True, create=create, timeout=timeout)
        try:
            self.db.execute("PRAGMA foreign_keys=ON")
            version = self.db.execute("PRAGMA user_version").fetchone()[0]
            if version != SCHEMA_VERSION:
                self._upgrade()
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.db.close()

    @contextmanager
    def _write(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self.db.rollback()
            raise
        self.db.commit()

    def _upgrade(self):
        with self._write():
            version = self.db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0:
                for statement in SCHEMA.strip().rstrip(";").split(";"):
                    self.db.execute(statement)
            elif version == 1:
                # Preserve dispatch IDs, but never infer settlement or coverage from an old close.
                self.db.execute("ALTER TABLE turns ADD COLUMN coverage_epoch TEXT")
                self.db.execute("ALTER TABLE turns ADD COLUMN settled_at TEXT")
            elif version != SCHEMA_VERSION:
                raise Refused("unsupported spend journal version")
            self.db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

    def prepare(self, turn_id, subject, *, coverage_epoch=_COVERAGE_EPOCH):
        if not isinstance(turn_id, str) or not re.fullmatch(r"[0-9a-f]{32}", turn_id):
            raise Refused("invalid spend turn identity")
        binding = astuple(subject)
        with self._write():
            self.db.execute(
                "INSERT INTO turns(turn_id,lane,agent_id,task_id,artifact_id,artifact_revision,prepared_at,coverage_epoch)"
                " VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(turn_id) DO NOTHING", (turn_id, *binding, _now(), coverage_epoch))
            prior = self.db.execute(
                "SELECT lane,agent_id,task_id,artifact_id,artifact_revision,conflict FROM turns WHERE turn_id=?",
                (turn_id,)).fetchone()
            conflict = prior[-1] or prior[:-1] != binding
            if conflict:
                self.db.execute("UPDATE turns SET conflict=1 WHERE turn_id=?", (turn_id,))
        if conflict:
            raise Refused("conflicting spend turn identity")

    def open_bridge(self, turn_id, subject):
        changed = self.db.execute(
            "UPDATE turns SET opened_at=? WHERE turn_id=? AND opened_at IS NULL AND closed_at IS NULL"
            " AND coverage_epoch IS NOT NULL AND conflict=0"
            " AND (lane,agent_id,task_id,artifact_id,artifact_revision) IS (?,?,?,?,?)",
            (_now(), turn_id, *astuple(subject)))
        if not changed.rowcount:
            raise Refused("spend turn not open for this bridge")

    def before_dispatch(self, turn_id, operation_id):
        if not _uuid(operation_id):
            raise Refused("invalid spend operation identity")
        with self._write():
            changed = self.db.execute(
                "INSERT INTO operations(operation_id,turn_id,dispatch_at)"
                " SELECT ?,turn_id,? FROM turns WHERE turn_id=? AND opened_at IS NOT NULL AND closed_at IS NULL AND conflict=0"
                " ON CONFLICT(operation_id) DO NOTHING", (operation_id, _now(), turn_id))
            if not changed.rowcount:
                prior = self.db.execute("SELECT turn_id FROM operations WHERE operation_id=?",
                                        (operation_id,)).fetchone()
                if prior and prior[0] != turn_id:
                    self.db.execute("UPDATE turns SET conflict=1 WHERE turn_id IN (?,?)", (prior[0], turn_id))
        if not changed.rowcount:
            raise Refused("spend operation already dispatched or turn unavailable")

    def observe(self, turn_id, operation_id, gateway_request_id):
        if (not isinstance(gateway_request_id, str)
                or not re.fullmatch(r"[!-~]{1,512}", gateway_request_id)):
            raise Refused("invalid gateway request identity")
        with self._write():
            row = self.db.execute("SELECT gateway_request_id,conflict FROM operations"
                                  " WHERE operation_id=? AND turn_id=?",
                                  (operation_id, turn_id)).fetchone()
            if row is None:
                raise Refused("spend operation not found")
            prior, conflict = row
            if prior is None:
                self.db.execute("UPDATE operations SET gateway_request_id=?,observed_at=? WHERE operation_id=?",
                                (gateway_request_id, _now(), operation_id))
            conflict = conflict or prior not in (None, gateway_request_id)
            duplicate = self.db.execute("UPDATE operations SET conflict=1 WHERE gateway_request_id=?"
                                        " AND operation_id!=?", (gateway_request_id, operation_id))
            conflict = conflict or duplicate.rowcount > 0
            if conflict:
                self.db.execute("UPDATE operations SET conflict=1 WHERE operation_id=?", (operation_id,))
        if conflict:
            raise Refused("conflicting gateway request identity")

    def mark_response_conflict(self, turn_id, operation_id):
        changed = self.db.execute("UPDATE operations SET conflict=1 WHERE operation_id=? AND turn_id=?",
                                  (operation_id, turn_id))
        if not changed.rowcount:
            raise Refused("spend operation not found")

    def complete_dispatch(self, turn_id, operation_id):
        changed = self.db.execute(
            "UPDATE operations SET completed_at=COALESCE(completed_at,?) WHERE operation_id=? AND turn_id=?",
            (_now(), operation_id, turn_id))
        if not changed.rowcount:
            raise Refused("spend operation not found")

    def close_turn(self, turn_id, *, expected_calls):
        with self._write():
            count = self.db.execute("SELECT COUNT(*) FROM operations WHERE turn_id=?", (turn_id,)).fetchone()[0]
            conflict = type(expected_calls) is not int or count != expected_calls
            changed = self.db.execute("UPDATE turns SET closed_at=COALESCE(closed_at,?), conflict=MAX(conflict,?)"
                                      " WHERE turn_id=?", (_now(), int(conflict), turn_id))
        if not changed.rowcount or conflict:
            raise Refused("spend turn dispatch count unavailable")

    def confirm_settle(self, turn_id, lane, agent_id, task_id):
        eligible = ("turn_id=? AND (lane,agent_id,task_id) IS (?,?,?) AND coverage_epoch IS NOT NULL"
                    " AND opened_at IS NOT NULL AND closed_at IS NOT NULL AND conflict=0 AND settled_at IS NULL")
        binding = (turn_id, lane, agent_id, task_id)
        # Skip the write lock for turns without an eligible anchor, including already settled ones.
        if self.db.execute("SELECT 1 FROM turns WHERE " + eligible, binding).fetchone():
            self.db.execute("UPDATE turns SET settled_at=? WHERE " + eligible, (_now(), *binding))


def _launch_subject(lane, agent_id, task_id, mode, head):
    lane = lane.casefold()
    if head == "-" and mode == "work":
        return Subject(lane, agent_id, task_id)
    code_review = mode == "source-review" and not ops_result_id(head)
    if head != "-" and (mode == "review" or code_review):
        return Subject(lane, agent_id, task_id, task_id, head)
    raise Refused("invalid spend launch binding")


def prepare_launch(path, turn, lane, agent_id, task_id, mode, head):
    """Anchor one Runner-owned turn before giving the bridge its dispatch writer."""
    subject = _launch_subject(lane, agent_id, task_id, mode, head)
    with Journal(path) as journal:
        journal.prepare(turn, subject)
    return {JOURNAL_VAR: str(Path(path).absolute()), MODULE_VAR: str(Path(__file__).resolve())}


def confirm_settle(path, turn, lane, agent_id, task_id):
    """Record the Runner's acceptance of the exact native terminal result."""
    try:
        # A writer lock must defer this turn without stalling the Runner tick.
        with Journal(path, create=False, timeout=0) as journal:
            journal.confirm_settle(turn, lane.casefold(), agent_id, task_id)
    except FileNotFoundError:
        pass  # the turn used a different provider or was launched before journaling


class BridgeWriter:
    """The trusted provider wrapper records transport progress for its own turn."""

    def __init__(self, path, turn, lane, agent_id, task_id, mode, head):
        self.path, self.turn = path, turn
        with Journal(path, create=False) as journal:
            journal.open_bridge(turn, _launch_subject(lane, agent_id, task_id, mode, head))

    def before_dispatch(self):
        operation_id = str(uuid4())
        with Journal(self.path, create=False) as journal:
            journal.before_dispatch(self.turn, operation_id)
        return operation_id

    def observe_response(self, operation_id, header_values):
        if not header_values:
            return
        with Journal(self.path, create=False) as journal:
            if len(header_values) == 1 and _uuid(header_values[0]):
                journal.observe(self.turn, operation_id, f"client:{header_values[0]}")
            else:
                journal.mark_response_conflict(self.turn, operation_id)

    def complete_dispatch(self, operation_id):
        with Journal(self.path, create=False) as journal:
            journal.complete_dispatch(self.turn, operation_id)

    def close(self, calls):
        with Journal(self.path, create=False) as journal:
            journal.close_turn(self.turn, expected_calls=calls)


def read(path, lane, agent_id, task_id):
    """Read an atomic snapshot of all tracked revisions for one exact subject."""
    subject = Subject(lane, agent_id, task_id)
    result = dict(schema_version=SCHEMA_VERSION, subject=dict(lane=lane, agent_id=agent_id, task_id=task_id),
                  journal_status="unknown", charge_reconciliation="unknown", observed_at=None,
                  tracking_since=None, coverage_since=None, journal_through=None,
                  reconciled_through=None, turns=[])
    try:
        db = _connect(path)
    except FileNotFoundError:
        return result
    with closing(db):
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        boundary = _now()
        if db.execute("PRAGMA user_version").fetchone()[0] not in {1, SCHEMA_VERSION}:
            raise Refused("unsupported spend journal version")
        turns = []
        complete = True
        for row in db.execute(
                "SELECT * FROM turns WHERE lane=? AND agent_id=? AND task_id=? ORDER BY prepared_at,turn_id",
                astuple(subject)[:3]):
            turn = dict(row)
            turn.setdefault("coverage_epoch", None)
            turn.setdefault("settled_at", None)
            turn["conflict"] = bool(turn["conflict"])
            turn_complete = not turn["conflict"] and bool(turn["settled_at"])
            operations = []
            for item in db.execute("SELECT * FROM operations WHERE turn_id=? ORDER BY dispatch_at,operation_id",
                                   (turn["turn_id"],)):
                op = dict(item)
                op.pop("turn_id")
                if op.pop("conflict"):
                    op["status"] = "conflict"
                elif op["gateway_request_id"] is None or op["completed_at"] is None or not turn["settled_at"]:
                    op["status"] = "pending"
                else:
                    op["status"] = "correlated"
                turn_complete &= op["status"] == "correlated"
                operations.append(op)
            turn["operations"] = operations
            turn["status"] = "enumerated" if turn_complete else "incomplete"
            complete &= turn_complete
            turns.append(turn)
    if turns:
        epoch = turns[-1]["coverage_epoch"]
        covered = [turn for turn in turns if epoch and turn["coverage_epoch"] == epoch]
        result.update(turns=turns, observed_at=boundary, tracking_since=turns[0]["prepared_at"],
                      coverage_since=covered[0]["prepared_at"] if covered else None,
                      journal_status="enumerated" if complete else "incomplete",
                      journal_through=max(turn["closed_at"] for turn in covered) if complete and covered else None)
    return result


def command(argv):
    parser = argparse.ArgumentParser(prog="mesh-runner spend-attribution")
    parser.add_argument("--journal", required=True, type=Path)
    parser.add_argument("--lane", required=True)
    parser.add_argument("--agent-id", required=True)
    parser.add_argument("--task-id", required=True)
    args = parser.parse_args(argv)
    try:
        snapshot = read(args.journal, args.lane, args.agent_id, args.task_id)
    except (OSError, sqlite3.Error, Refused):
        print(json.dumps({"schema_version": SCHEMA_VERSION, "journal_status": "unknown",
                          "charge_reconciliation": "unknown", "error": "journal_unreadable"}))
        return 2
    print(json.dumps(snapshot, sort_keys=True))
    return 0
