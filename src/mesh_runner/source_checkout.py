"""Internal checkout observation for the pinned public-source transformer.

Only a trusted supervisor supplies the pool, attempt and recorded path. A caller
manifest never supplies registry authority. The registry write reservation keeps
cooperating connections from releasing/reassigning the lease during the context;
observations expire after 30 seconds. This is not a process timeout or a crash-safe
file transaction. The caller must bound the context lifetime, use its own Store
connection, and perform no unrelated database work inside it.

Git/admin observation belongs to this supervisor boundary; the closed transformer
does not execute subprocesses. No CLI, installed guard admission, native runtime
confinement or permission to execute a previously rejected command is provided.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import time

from .source_transform import Refused
from .source_git import MetadataGit
from .workspace import WorkspacePool


_VALID_SECONDS = 30


def _require(condition):
    if not condition:
        raise Refused("Source transform refused")


def _snapshot(pool, attempt_id, recorded_path, metadata, task_id=None):
    db = pool.store.db
    _require(db.in_transaction)
    executable_identity = metadata._observe()
    slot = db.execute(
        "SELECT path,pool,attempt,state,updated_at FROM slots WHERE path=?",
        (recorded_path,)).fetchone()
    _require(slot is not None)
    slot = dict(slot)
    _require(slot["pool"].startswith(pool.owner + "/")
             and slot["attempt"] == attempt_id and slot["state"] == "leased")
    attempt = db.execute(
        "SELECT id,agent,task_id,mode,state,workspaces,updated_at FROM attempts WHERE id=?",
        (attempt_id,)).fetchone()
    _require(attempt is not None)
    attempt = dict(attempt)
    paths = json.loads(attempt["workspaces"])
    _require(type(paths) is list and recorded_path in paths
             and attempt["agent"] == pool.owner and attempt["mode"] == "work"
             and attempt["state"] == "running" and bool(attempt["task_id"]))
    _require(task_id is None or attempt["task_id"] == task_id)
    # Reciprocal admin ownership is checked even for an already physical path.
    scope = pool.native_scope(attempt_id, recorded_path, timeout=2, recover_locks=False,
                             metadata_query=metadata)
    root = Path(scope["workspace"])
    _require(root.is_absolute() and root.resolve() == root)
    _require(not any(row[0] != recorded_path and os.path.realpath(row[0]) == str(root)
                     for row in db.execute("SELECT path FROM slots")))
    status = root.stat()
    head = metadata(root, "head")
    _require(metadata._observe() == executable_identity)
    observation = {"slot": slot, "attempt": attempt, "scope": scope,
                   "directory": [status.st_dev, status.st_ino],
                   "metadata_executable": str(metadata.executable),
                   "metadata_sha256": metadata.sha256,
                   "metadata_identity": executable_identity}
    generation = hashlib.sha256(json.dumps(
        observation, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return root, head, generation


@dataclass(frozen=True)
class _Held:
    root: Path
    head: str
    generation: str
    _pool: WorkspacePool
    _attempt_id: str
    _recorded_path: str
    _deadline: float
    _metadata: MetadataGit
    _task_id: str | None = None
    _authorize: object = None
    _closed: bool = False

    def __call__(self) -> tuple[str, str]:
        try:
            _require(not self._closed and time.monotonic() < self._deadline)
            if self._authorize is not None:
                self._authorize()
            current = _snapshot(self._pool, self._attempt_id, self._recorded_path,
                                self._metadata, self._task_id)
            if self._authorize is not None:
                self._authorize()
            _require(current == (self.root, self.head, self.generation)
                     and time.monotonic() < self._deadline)
            return self.head, self.generation
        except Exception:
            raise Refused("Source transform refused") from None


@contextmanager
def hold(pool: WorkspacePool, attempt_id: str, recorded_path: str,
         *, metadata: MetadataGit | None = None, task_id=None, authorize=None):
    """Reserve the live registry lease and yield repeatable, value-free identity.

    The supervisor owns these arguments; they must never come from the transform
    manifest. A pinned metadata executor is required before registry access;
    there is no ambient PATH/environment fallback. Entry refuses a borrowed transaction.
    Exit always rolls back our
    reservation, including if source preparation or file recovery raises.
    """
    _require(type(metadata) is MetadataGit)
    if authorize is not None:
        authorize()
    db = pool.store.db
    _require(not db.in_transaction)
    held = None
    reserved = False
    try:
        try:
            db.execute("BEGIN IMMEDIATE")
            reserved = True
            deadline = time.monotonic() + _VALID_SECONDS
            root, head, generation = _snapshot(pool, attempt_id, recorded_path, metadata, task_id)
            held = _Held(root, head, generation, pool, attempt_id, recorded_path, deadline,
                         metadata, task_id, authorize)
            held()
        except Exception:
            raise Refused("Source transform refused") from None
        yield held
    finally:
        if held is not None:
            object.__setattr__(held, "_closed", True)
        if reserved and db.in_transaction:
            db.execute("ROLLBACK")
