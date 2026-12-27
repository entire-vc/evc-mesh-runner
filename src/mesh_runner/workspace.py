"""Warm pool of git worktrees, one writable checkout per attempt.

Each configured repository has a base clone owned by the operator. The pool
adds worktrees under ``<root>/<repo>/slot-<n>`` and reuses them: ignored
directories (dependency installs, build caches) survive between attempts,
which is what makes a slot "warm".

Safety rules:
- a slot with uncommitted changes (or that git cannot inspect) is ``held`` with
  its reason and never wiped; held slots are re-checked and freed once clean;
- a slot held only for uncommitted changes is leased again, as it is, to the next attempt of the same
  card that continues its work (``lease(inherit_from=...)``, a turn-cap continuation), and to nobody else;
- commits are never lost: branches are refs shared by all worktrees of the
  base clone and survive detaching; commits on a detached HEAD that the remote
  does not have are saved under ``refs/heads/runner-keep/<attempt>-<slot>``
  before the slot is returned;
- a held slot whose work can no longer resume (see ``archive_and_free``) is
  freed only after its uncommitted state is committed onto a never-pushed ref
  under ``refs/mesh-runner/archive/``;
- a returned slot is detached, so it pins no branch; an idle WAIT slot keeps its verified
  published commit until the next lease resets it to the remote branch tip;
- two open attempts never share a slot; slots belong to one agent's pool;
- a slot is used only while its ``.git`` file leads to its own admin dir under the base clone's
  ``worktrees/`` (checked before any git command runs in it); new slots get an owner-prefixed admin
  id, so pools sharing one base clone never hand each other an admin id;
- every slot's admin entry is locked (``git worktree lock``), so a ``git worktree prune`` run where the
  slot's path is not visible keeps it; a slot whose admin dir was removed anyway is recovered: a held one
  whose work nobody resumes is archived and dropped, a leased one is rebuilt in place from its content.
"""
from __future__ import annotations

import copy
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
import datetime as dt
import hashlib
import json
import logging
import os
import re
import shlex
import shutil
import stat
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from urllib.parse import urlsplit

from . import progress
from . import lane_transfer
from . import repo_access
from .lane_write_policy import LaneWritePolicy, PolicyNotApplied
from .platform_boundary import PlatformBoundary, UnsupportedPlatformError, default_platform
from .store import OPEN, Attempt, Store, iso

log = logging.getLogger("mesh_runner")

_BASE_LOCKS: dict[str, "TimedLock"] = {}
_BASE_LOCKS_GUARD = threading.Lock()


_COMMON_DIRS: dict[str, str] = {}
_WORKSPACE_WRITE_POLICY: ContextVar[LaneWritePolicy | None] = ContextVar("workspace_write_policy", default=None)


@contextmanager
def workspace_execution_policy(policy: LaneWritePolicy | None):
    """Keep nested workspace Git operations under the policy of their owning entry point."""
    if policy is None:
        yield
        return
    token = _WORKSPACE_WRITE_POLICY.set(policy)
    try:
        yield
    finally:
        _WORKSPACE_WRITE_POLICY.reset(token)


def workspace_write_policy() -> LaneWritePolicy | None:
    return _WORKSPACE_WRITE_POLICY.get()

# A lease starts a slot on the base's remote branch as of the base's last fetch. One start of a lane with
# twelve repositories fetched each of them over the jump host, and the next start in the same tick did it
# all again: a base fetched successfully this recently is not fetched again for a lease. The
# held-slot recheck still fetches every time: it decides whether a branch reached the remote.
FETCH_FRESH_SECONDS = 60.0
_FETCHED: dict[tuple, float] = {}           # (base, remote, url overrides) -> monotonic time of the last good fetch

# A failed or interrupted eviction has an uncertain filesystem outcome. Keep
# this durable marker until an operator explicitly inspects the slot.
POOL_EVICTION_HOLD_NOTE = "pool eviction requires operator inspection"
POOL_INDEX_FLAGS_HOLD_NOTE = "index flags require operator inspection"
# The slot's link to its git admin dir (<common>/worktrees/<id>) is missing or points at an admin dir
# that belongs to another worktree: git in this slot would read and write someone else's HEAD and index.
POOL_ADMIN_HOLD_NOTE = "worktree admin link requires operator inspection"
DIRTY_HOLD_NOTE = "uncommitted changes"        # the hold reason archive_and_free can resolve
ARCHIVE_REF_PREFIX = "refs/mesh-runner/archive"  # outside refs/heads and refs/tags: no default push or fetch rule names it
# Commits of the base clone tried as the base of an orphaned slot's content (newest first).
ORPHAN_CANDIDATES = 60


def base_lock(base: Path, *, timeout: float = 600,
              write_policy: LaneWritePolicy | None = None) -> "TimedLock":
    """One lock per repository for this process. Agents tick in parallel threads and
    two of them may pool the same repository — through one clone, or through two
    linked worktrees of it: git takes no retry on its config and ref locks, so
    fetch, worktree add, ref updates and config writes are serialised. The key is
    the repository's common git dir."""
    path = os.path.realpath(base)
    with _BASE_LOCKS_GUARD:
        key = _COMMON_DIRS.get(path)
    if key is None:
        try:
            common = git(Path(path), "rev-parse", "--git-common-dir", timeout=timeout,
                         write_policy=write_policy)
            key = os.path.realpath(os.path.join(path, common))
            with _BASE_LOCKS_GUARD:
                _COMMON_DIRS[path] = key        # only a real resolution is remembered
        except WorkspaceError:
            key = path
    with _BASE_LOCKS_GUARD:
        return _BASE_LOCKS.setdefault(key, TimedLock(f"base:{os.path.basename(key)}"))


SCHEMA = """
CREATE TABLE IF NOT EXISTS slots (
    path TEXT PRIMARY KEY,
    pool TEXT NOT NULL,                    -- <agent>/<repo>
    attempt TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT 'free',    -- free | leased | held
    note TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL
);
"""

_POOL_BINDINGS_SCHEMA = """
CREATE TABLE IF NOT EXISTS pool_bindings.bindings (
    pool TEXT PRIMARY KEY,
    repo TEXT NOT NULL
);
"""


class WorkspaceError(Exception):
    pass


LOCK_WAIT_SLICE = 10.0       # seconds a TimedLock waits between two signs of life of its lane


class WorkspaceCommandTimeout(WorkspaceError):
    """A command exhausted its deadline. Abort the current workspace operation."""


class CheckpointSuspendError(WorkspaceError):
    """A failed suspension, bound to the exact generation it tried to release."""

    def __init__(self, cause: WorkspaceError, binding: dict):
        super().__init__(str(cause))
        self.binding = binding


class MaintenanceHeld(WorkspaceError):
    """An open maintenance window closes this operation; nothing was changed."""


class InventoryError(WorkspaceError):
    """The attempt's repository inventory cannot be proven; only a config/journal change heals it."""


class OwnershipAdmissionRefused(InventoryError):
    """Ownership adoption needs a different repository grant or snapshot."""

    def __init__(self, message: str, *, required=None):
        super().__init__(message)
        self.required = required


class RestoreRefused(WorkspaceError):
    """A checkpoint restore refused to overwrite its target. A fault of one card's working copies,
    never of the lane: the start path holds that card, not every start of the agent. ``target`` is
    the slot it refused (set by ``WorkspacePool.restore``; empty when unknown)."""

    target = ""


# Written by ``Checkpoints.restore`` into the slot's git dir. It describes the slot's content after a
# completed restore; a slot returned to the pool has none of that content any more.
RESTORE_MARKER = "runner-restore-marker.json"


class BranchInUse(WorkspaceError):
    """A checkpoint's branch is checked out in another worktree of the same base repository.

    ``live`` is True when a runner slot leased by a live attempt holds it: the restore must wait for
    that attempt (``holder_attempt``) to end or release the slot. It is not a failure of the restore.
    When False the holder is a stale slot that could not be cleared (uncommitted changes)."""

    def __init__(self, message: str, *, branch: str, holder_attempt: str = "", holder_path: str = "",
                 live: bool = True):
        super().__init__(message)
        self.branch, self.holder_attempt, self.holder_path, self.live = branch, holder_attempt, holder_path, live


class TimedLock:
    """A reentrant lock whose `with` form gives up instead of waiting forever. A slot stuck in
    filesystem IO (an unanswered access prompt, a hung mount) holds the lock for every other
    lane sharing the repository; a bounded wait turns that into a WorkspaceError for the one
    waiter, with the holder named, instead of a frozen tick."""

    def __init__(self, name: str, timeout: float = 900.0):
        self._lock = threading.RLock()
        self._name = name
        self._timeout = float(os.environ.get('MESH_RUNNER_LOCK_TIMEOUT', timeout))
        self._holder = ''

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        ok = self._lock.acquire(blocking, timeout)
        if ok:
            self._holder = threading.current_thread().name
        return ok

    def release(self) -> None:
        self._lock.release()

    def _is_owned(self) -> bool:
        return self._lock._is_owned()

    def __enter__(self):
        # The wait is cut into slices so a lane waiting on another lane's repository still shows
        # it is alive; the total budget is unchanged.
        deadline = time.monotonic() + self._timeout
        while not self.acquire(timeout=max(0.0, min(LOCK_WAIT_SLICE, deadline - time.monotonic()))):
            if time.monotonic() >= deadline:
                raise WorkspaceError(f"lock {self._name} not acquired in {self._timeout:.0f}s; "
                                     f"last holder: {self._holder or 'unknown'}")
            progress.beat()
        return self

    def __exit__(self, *exc) -> None:
        self.release()


@dataclass(frozen=True)
class RepoSpec:
    name: str
    base: Path               # operator's clone; only fetch and worktree metadata are touched
    remote: str = "origin"
    branch: str = "main"
    max_slots: int = 4
    # Exact, operator-approved public URL -> canonical internal fetch URL.
    # Initialized child remotes only: never the parent transport, Git config
    # files or the harness environment.
    fetch_url_overrides: tuple[tuple[str, str], ...] = ()
    # Host inventory only ([[repositories]]): the explicit canonical (provider, host, project_path)
    # this clone holds. Empty for legacy agents.repos entries. Never a permission by itself.
    project: tuple = ()
    # Explicit host inventory alias: a separate clone/pool of the named primary project.
    pool_alias_of: str = ""


def _route_identity(url: str) -> tuple[str, int | None, str]:
    """Credential-free Git transport identity; never echo invalid input."""
    if re.search(r"[\s\x00-\x1f]", url):
        raise WorkspaceError("invalid fetch URL override")
    if re.fullmatch(r"git@[^/:]+:[^\s]+", url):
        url = "ssh://" + url.replace(":", "/", 1)
    try:
        u = urlsplit(url)
        if (u.scheme not in ("https", "ssh") or not u.hostname or u.password
                or u.username not in (None, "git") or u.query or u.fragment
                or not u.path.endswith(".git") or ".." in u.path.split("/")):
            raise ValueError()
        return u.hostname, u.port or (443 if u.scheme == "https" else 22), u.path
    except ValueError:
        raise WorkspaceError("invalid fetch URL override") from None


def _fetch_ref_cas_only(stderr: str) -> bool:
    """Recognise only a concurrent ref update, never generic lock/fetch failures.

    Use the full diagnostic before the caller truncates it. Mixed failures (for
    example an auth or missing-submodule-ref error) must retain their usual path.
    """
    found = False
    for line in stderr.splitlines():
        if not line.strip():
            continue
        match = re.fullmatch(r"error: cannot lock ref 'refs/[^'\s]+': is at "
                             r"([0-9a-f]{40}|[0-9a-f]{64}) but expected "
                             r"([0-9a-f]{40}|[0-9a-f]{64})", line)
        if match:
            if len(match[1]) != len(match[2]) or match[1] == match[2]:
                return False
            found = True
        elif not (line.startswith("From ") or re.fullmatch(
                r"\s*!\s+.+ -> \S+\s+\(unable to update local ref\)", line)):
            return False
    return found


def _run_git(argv: list[str], *, env: dict[str, str], timeout: float,
             write_policy: LaneWritePolicy | None = None) -> subprocess.CompletedProcess:
    """One git process: its wait is cut into slices, so a lane whose tick runs a slow git command
    (a fetch, a checkpoint of a large worktree) keeps publishing its status row."""
    deadline = time.monotonic() + timeout
    progress.beat()
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise WorkspaceCommandTimeout("git timed out before launch")
    kwargs = dict(stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                  start_new_session=True, text=True, errors="surrogateescape")
    if write_policy is None:
        proc = subprocess.Popen(argv, env=env, **kwargs)
    else:
        try:
            proc = write_policy.spawn(argv, env, timeout=min(remaining, 10), **kwargs)
        except PolicyNotApplied as exc:
            raise WorkspaceError("workspace git refused: lane write policy did not apply") from exc
    try:
        out, err = progress.communicate(proc, timeout=deadline - time.monotonic())
    except subprocess.TimeoutExpired:
        if not progress.kill_process(proc, group=True):
            # The process can still own its index/ref locks. Do not recover them in git().
            raise WorkspaceCommandTimeout("git timed out and did not exit after SIGKILL") from None
        raise
    except BaseException:
        progress.kill_process(proc, group=True)
        raise
    finally:
        progress.close_pipes(proc)
    return subprocess.CompletedProcess(argv, proc.returncode, out, err)


_KILLED_GIT_LOCKS = ("index.lock", "HEAD.lock")
_DEFERRED_GIT_RECOVERY: ContextVar[ExitStack | None] = ContextVar("deferred_git_recovery", default=None)


@contextmanager
def defer_git_lock_recovery():
    """Queue git timeout recovery while holding checkpoint-io. Exit after releasing the lock."""
    with ExitStack() as pending:
        token = _DEFERRED_GIT_RECOVERY.set(pending)
        try:
            yield
        finally:
            _DEFERRED_GIT_RECOVERY.reset(token)


def _killed_git_dir(cwd: Path, args: tuple[str, ...], env: dict[str, str]) -> Path | None:
    """The gitdir whose index/HEAD a `git -C cwd *args` locks, read from the filesystem without starting
    a process (this runs before every git): --git-dir= among the leading options, GIT_DIR, cwd/.git (a
    directory, or a linked worktree's `gitdir:` pointer), or cwd itself when it is a bare repository.
    None when unsure; the caller then never touches a lock."""
    for a in args:
        if a.startswith("--git-dir="):
            d = Path(a[len("--git-dir="):])
            return d if d.is_absolute() else cwd / d
        if not a.startswith("-"):
            break
    if env.get("GIT_DIR"):
        d = Path(env["GIT_DIR"])
        return d if d.is_absolute() else cwd / d
    dotgit = cwd / ".git"
    try:
        st = os.lstat(dotgit)
    except FileNotFoundError:
        return cwd if (cwd / "HEAD").is_file() and (cwd / "objects").is_dir() else None
    except OSError:
        return None
    if stat.S_ISDIR(st.st_mode):
        return dotgit
    if stat.S_ISREG(st.st_mode):
        try:
            text = dotgit.read_text(errors="surrogateescape").strip()
        except OSError:
            return None
        if text.startswith("gitdir: ") and "\n" not in text:
            d = Path(text[len("gitdir: "):])
            return d if d.is_absolute() else cwd / d
    return None


def _git_lock_identity(st: os.stat_result) -> tuple[int, int, int]:
    return st.st_dev, st.st_ino, st.st_mtime_ns


def _git_lock_snapshot(gitdir: Path | None) -> dict[str, tuple[int, int, int] | None]:
    """Which of the gitdir's index/HEAD locks exist at this instant: name -> (dev, ino,
    mtime_ns), None for absent. A name that could not be read is left out (= never touched)."""
    seen: dict[str, tuple[int, int, int] | None] = {}
    if gitdir is None:
        return seen
    for name in _KILLED_GIT_LOCKS:
        try:
            st = os.lstat(gitdir / name)
        except FileNotFoundError:
            seen[name] = None
        except OSError:
            continue
        else:
            seen[name] = _git_lock_identity(st)
    return seen


def _lock_held(lock: Path, *, platform: PlatformBoundary | None = None) -> bool | None:
    """True: some live process has the lock open (a git holds its lock file open until it commits it);
    False: none has; None: unknown (lsof failed, /proc unreadable, neither available)."""
    lsof = shutil.which("lsof") or ("/usr/sbin/lsof" if os.path.exists("/usr/sbin/lsof") else None)
    if lsof:
        try:
            r = progress.run([lsof, "-w", "-t", "--", str(lock)], timeout=30, text=True,
                             errors="surrogateescape")
        except (OSError, subprocess.SubprocessError):
            return None
        if r.returncode == 0 and r.stdout.strip():
            return True
        if r.returncode == 1 and not r.stdout.strip() and not r.stderr.strip():
            return False
        return None
    return (platform or default_platform(sys.platform)).path_has_open_fd(lock)


# Kernel file timestamps may trail the wall clock by a coarse tick (Linux: a few ms): a lock made right
# after the start must not read as older than it. The slack only applies to a lock proven absent at the
# start (`before`); a lock that existed then is never touched, however close its timestamp.
_LOCK_CLOCK_SLACK_NS = 100_000_000


def _park_git_lock(gitdir: Path, name: str, expected: os.stat_result, parked: str) -> bool:
    """Exchange the candidate with an empty directory before validating what we actually took.

    The directory keeps O_EXCL writers out and cannot be committed over an index/HEAD file.
    A concurrently substituted lock is exchanged back, never unlinked. If that rollback fails,
    leave the barrier and the taken file intact, with an explicit operator recovery command.
    """
    dfd = os.open(gitdir, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    created = swapped = accepted = False
    try:
        # A directory barrier must never be eligible for rename to an absent index/HEAD.
        # Existing regular targets make that attempted commit fail at the kernel boundary.
        target = os.stat(name.removesuffix(".lock"), dir_fd=dfd, follow_symlinks=False)
        if not stat.S_ISREG(target.st_mode):
            raise WorkspaceError("lock target is not a regular file; recovery refused")
        os.mkdir(parked, 0o700, dir_fd=dfd)
        created = True
        barrier = os.stat(parked, dir_fd=dfd, follow_symlinks=False)
        _rename_exchange(dfd, name, dfd, parked)
        swapped = True
        taken = os.stat(parked, dir_fd=dfd, follow_symlinks=False)
        identity = _git_lock_identity(expected)
        if (not stat.S_ISREG(taken.st_mode) or _git_lock_identity(taken) != identity
                or _lock_held(gitdir / parked) is not False
                or _git_lock_identity(os.stat(parked, dir_fd=dfd, follow_symlinks=False)) != identity):
            log.warning("git timeout recovery: %s was replaced, changed or has a holder; returning it",
                        gitdir / name)
            return False
        # rmdir cannot remove a replacement regular lock, even if the barrier was moved by hand.
        os.rmdir(name, dir_fd=dfd)
        accepted = True
        return True
    finally:
        try:
            if swapped and not accepted:
                try:
                    current = os.stat(name, dir_fd=dfd, follow_symlinks=False)
                    if (current.st_dev, current.st_ino) != (barrier.st_dev, barrier.st_ino):
                        raise WorkspaceError("recovery barrier was replaced")
                    _rename_exchange(dfd, name, dfd, parked)
                except Exception as e:
                    # Nothing is removed: the taken file and barrier are the recovery anchors.
                    command = (f"rmdir -- {shlex.quote(str(gitdir / name))} && "
                               f"mv -n -- {shlex.quote(str(gitdir / parked))} "
                               f"{shlex.quote(str(gitdir / name))}")
                    log.error("git timeout recovery: cannot return %s to %s: %s; barrier retained. "
                              "After stopping writers and checking both paths, manual recovery: %s",
                              gitdir / parked, gitdir / name, e, command)
                else:
                    os.rmdir(parked, dir_fd=dfd)
            elif created and not swapped:
                os.rmdir(parked, dir_fd=dfd)
        finally:
            os.close(dfd)


def _reclaim_killed_git_locks(cwd: Path, args: tuple[str, ...], gitdir: Path | None,
                              before: dict[str, tuple[int, int, int] | None], started_ns: int, *,
                              candidates: dict[str, tuple[int, int, int] | None] | None = None) -> None:
    """A git the Runner killed on its timeout cannot remove its index.lock/HEAD.lock, and every later
    git write in that gitdir then fails with "File exists". Set such a lock aside, never
    delete it: exchange it with a directory barrier and validate the moved inode and holder before
    releasing the barrier. Retain it as <lock>.killed-<utc>-<ns>, logging both paths (rollback: mv back).
    Only a lock that was absent right before this process started (`before`, taken after `started_ns`),
    is not older than that start and is open in no live process is accepted. A replacement taken in
    the exchange race is immediately returned while the barrier excludes a second writer. A lock
    that already existed, a held one or any doubt stays, and the caller's timeout error stands."""
    try:
        what = " ".join(args[:2])
        if gitdir is None:
            log.warning("git %s in %s timed out: gitdir not resolved, its locks (if any) left in place", what, cwd)
            return
        for name in _KILLED_GIT_LOCKS:
            lock = gitdir / name
            try:
                st = os.lstat(lock)
            except FileNotFoundError:
                continue
            if name not in before or before[name] is not None:
                log.warning("git %s in %s timed out: %s already existed when it started (or was unreadable), "
                            "left in place", what, cwd, lock)
                continue
            if candidates is not None and candidates.get(name) != _git_lock_identity(st):
                log.warning("git %s in %s timed out: %s changed before deferred recovery, left in place",
                            what, cwd, lock)
                continue
            born = st.st_mtime_ns
            if getattr(st, "st_birthtime", None) is not None:
                born = min(born, int(st.st_birthtime * 1_000_000_000))
            if not stat.S_ISREG(st.st_mode) or born < started_ns - _LOCK_CLOCK_SLACK_NS:
                log.warning("git %s in %s timed out: %s predates it (or is not a file), left in place",
                            what, cwd, lock)
                continue
            held = _lock_held(lock)
            if held is not False:
                log.warning("git %s in %s timed out: %s %s, left in place", what, cwd, lock,
                            "is held by a live process" if held else "holder unknown (lsof failed)")
                continue
            again = os.lstat(lock)
            if _git_lock_identity(again) != _git_lock_identity(st):
                log.warning("git %s in %s timed out: %s changed while checked, left in place", what, cwd, lock)
                continue
            parked = f"{name}.killed-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{started_ns}"
            if not _park_git_lock(gitdir, name, st, parked):
                continue
            log.warning("git %s in %s timed out and was killed: set aside the lock it left, %s -> %s "
                        "(rollback: mv %s %s)", what, cwd, lock, gitdir / parked, gitdir / parked, lock)
    except Exception as e:                      # recovery must never mask the timeout itself
        log.warning("git %s in %s timed out: lock reclaim failed; no further changes: %s: %s",
                    " ".join(args[:2]), cwd, type(e).__name__, e)


def git(cwd: Path, *args: str, check: bool = True, env: dict[str, str] | None = None,
        timeout: float = 600, recover_locks: bool = True,
        write_policy: LaneWritePolicy | None = None) -> str:
    """Run Git; read-only observers must disable timeout lock recovery explicitly."""
    env = dict(env if env is not None else os.environ)
    env["GIT_TERMINAL_PROMPT"] = "0"            # never block the loop on a credential prompt
    if write_policy is None:
        write_policy = workspace_write_policy()
    policy_args = {}
    if write_policy is not None:
        # A confined invocation cannot ask the unconfined supervisor to move worktree locks.
        recover_locks = False
        policy_args["write_policy"] = write_policy
    deadline = time.monotonic() + timeout
    for attempt in range(2):
        try:
            started_ns = time.time_ns()
            gitdir, before = None, {}
            if recover_locks:
                try:                                # bookkeeping for a timeout; never fails the git itself
                    gitdir = _killed_git_dir(cwd, args, env)
                    before = _git_lock_snapshot(gitdir)
                except Exception:
                    gitdir, before = None, {}
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired("git", timeout)
            try:
                res = _run_git(["git", "-C", str(cwd), *args], env=env, timeout=remaining, **policy_args)
            except subprocess.TimeoutExpired:
                # the process is killed and reaped: a lock it took can never be released by it
                if recover_locks:
                    pending = _DEFERRED_GIT_RECOVERY.get()
                    if pending is None:
                        _reclaim_killed_git_locks(cwd, args, gitdir, before, started_ns)
                    else:
                        # Pin the orphan identity before another checkpoint can replace it.
                        pending.callback(_reclaim_killed_git_locks, cwd, args, gitdir, before, started_ns,
                                         candidates=_git_lock_snapshot(gitdir))
                raise
        except subprocess.TimeoutExpired:
            raise WorkspaceCommandTimeout(f"git {' '.join(args[:2])} in {cwd}: timed out") from None
        if (attempt == 0 and check and args and args[0] == "fetch"
                and res.returncode != 0 and _fetch_ref_cas_only(res.stderr)):
            # base_lock serialises our threads; an external writer can still win
            # ref CAS. Retry the identical fetch once, within the original budget.
            continue
        break
    if check and res.returncode != 0:
        raise WorkspaceError(f"git {' '.join(args[:3])} in {cwd}: {res.stderr.strip()[:300]}")
    return res.stdout.strip()



def _copy_file_fd(src: str, dfd: int, name: str) -> None:
    """Copy one regular file to name under the open directory dfd (exclusive create, no symlink follow)."""
    sfd = os.open(src, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        st = os.fstat(sfd)
        out = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600, dir_fd=dfd)
        try:
            while chunk := os.read(sfd, 1 << 20):
                progress.beat()
                view = memoryview(chunk)
                while view:
                    view = view[os.write(out, view):]
            os.fchmod(out, stat.S_IMODE(st.st_mode))
            os.utime(out, ns=(st.st_atime_ns, st.st_mtime_ns))
        finally:
            os.close(out)
    finally:
        os.close(sfd)


def _rename_exchange(src_fd: int, src: str, dst_fd: int, dst: str, *,
                     platform: PlatformBoundary | None = None) -> None:
    """Atomically exchange two existing entries, including a file and an empty directory.

    No fallback: without kernel support the source lock must remain untouched.
    """
    try:
        (platform or default_platform(sys.platform)).rename_exchange(src_fd, src, dst_fd, dst)
    except UnsupportedPlatformError:
        raise WorkspaceError("no atomic exchange rename on this platform; lock recovery refused") from None


def _rename_noreplace(src_fd: int, src: str, dst_fd: int, dst: str, *,
                      platform: PlatformBoundary | None = None) -> None:
    """Atomic rename that fails with FileExistsError instead of replacing an existing destination
    (renameatx_np RENAME_EXCL on macOS, renameat2 RENAME_NOREPLACE on Linux). No such primitive -> refuse."""
    try:
        (platform or default_platform(sys.platform)).rename_noreplace(src_fd, src, dst_fd, dst)
    except UnsupportedPlatformError:
        raise WorkspaceError("no atomic no-replace rename on this platform; restore refused") from None


def _safe_rel(parts) -> Path:
    """A manifest path must be a non-empty list of plain names: no '', '.', '..', separators or NUL."""
    if (not isinstance(parts, list) or not parts
            or any(not isinstance(p, str) or p in ("", ".", "..") or "/" in p or "\0" in p for p in parts)):
        raise WorkspaceError(f"unsafe path in quarantine manifest: {parts!r}")
    return Path(*parts)


def _entry_digest(path: str) -> dict:
    """Type + content/symlink checksums of one entry, for the quarantine manifest."""
    st = os.lstat(path)
    if stat.S_ISLNK(st.st_mode):
        return {"t": "symlink", "target": os.readlink(path)}
    if stat.S_ISDIR(st.st_mode):
        return {"t": "dir", "children": {e.name: _entry_digest(e.path) for e in sorted(os.scandir(path), key=lambda e: e.name)}}
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            progress.beat()
            h.update(chunk)
    return {"t": "file", "sha256": h.hexdigest(), "size": st.st_size}


def _digest_ok(d) -> bool:
    """Shape of one _entry_digest() result, checked recursively."""
    if not isinstance(d, dict):
        return False
    t = d.get("t")
    if t == "file":
        sha = d.get("sha256")
        return isinstance(sha, str) and re.fullmatch(r"[0-9a-f]{64}", sha) is not None \
            and isinstance(d.get("size"), int) and not isinstance(d["size"], bool) and d["size"] >= 0
    if t == "symlink":
        return isinstance(d.get("target"), str)
    if t == "dir":
        kids = d.get("children")
        return isinstance(kids, dict) and all(isinstance(n, str) and n not in ("", ".", "..") and "/" not in n
                                              and "\0" not in n and _digest_ok(c) for n, c in kids.items())
    return False


def _manifest_ok(doc) -> bool:
    """Full schema of a quarantine manifest; anything else is treated as unreadable."""
    if not isinstance(doc, dict) or doc.get("state") not in ("renaming", "complete", "recovered", "restored"):
        return False
    if not all(isinstance(doc.get(k), str) for k in ("slot", "owner", "attempt")):
        return False
    arch = doc.get("archive")
    if not (isinstance(arch, dict) and isinstance(arch.get("root"), str) and isinstance(arch.get("dir"), str)):
        return False
    entries = doc.get("entries")
    if not isinstance(entries, list):
        return False
    for e in entries:
        if not (isinstance(e, dict) and _digest_ok(e.get("digest"))):
            return False
        try:
            _safe_rel(e.get("path"))
        except WorkspaceError:
            return False
    return True


class WorkspacePool:
    def __init__(self, store: Store, root: Path, repos: list[RepoSpec], identity: tuple[str, str] | None = None,
                 env: dict[str, str] | None = None, owner: str = "default", min_free_gb: float = 0,
                 checkpoint_exclude_names: tuple | None = None,
                 archive_root: Path | None = None, archive_require_mount: Path | None = None,
                 writer_lock=None, write_policy: LaneWritePolicy | None = None):
        lane_transfer.assert_admitted(store, owner, writer_lock=writer_lock, pool_root=root)
        if writer_lock is not None:
            writer_lock.check()
        self._writer_lock = writer_lock
        self._write_policy = write_policy
        # env: the agent's environment, so fetches use its credentials (e.g. GIT_SSH_COMMAND)
        self.store, self.identity, self.env, self.owner = store, identity, env, owner
        self.min_free_gb = min_free_gb
        # archive_root None = legacy <pool root>/../slot-archive. archive_require_mount: the archive must
        # sit on that mounted volume (fail closed otherwise); only meaningful with archive_root.
        self.archive_root = Path(archive_root) if archive_root else None
        self.archive_require_mount = Path(archive_require_mount) if archive_require_mount else None
        self.checkpoint_exclude_names = checkpoint_exclude_names
        self.root = Path(root) / owner
        self.repos = {r.name: r for r in repos}
        # called between the repositories of one restore, outside every repository lock; the runner
        # gives back the capacity reservations of turns that ended meanwhile (``between_repos``)
        self.between: Callable[[], None] | None = None
        store.db.executescript(SCHEMA)
        self._attach_bindings()

    def run_git(self, path: Path, *args: str, **kwargs) -> str:
        if self._write_policy is not None:
            kwargs["write_policy"] = self._write_policy
        return git(path, *args, **kwargs)

    def _assert_admitted(self) -> None:
        lane_transfer.assert_admitted(self.store, self.owner, writer_lock=self._writer_lock,
                                      pool_root=self.root.parent)
        if self._writer_lock is not None:
            self._writer_lock.check()

    def on_store(self, store: Store) -> "WorkspacePool":
        """This pool read and written through another connection to the same state file. A Store's
        connection belongs to one thread; a runner-side pass over a lane's pool (checkpoint gc,
        compaction, ignored cleanup) works through its own."""
        view = copy.copy(self)
        view.store = store
        view._attach_bindings()
        return view

    def _attach_bindings(self) -> None:
        if self._write_policy is None:
            return
        db = self.store.db
        if any(row[1] == "pool_bindings" for row in db.execute("PRAGMA database_list")):
            return
        # Older binaries reject new populated tables in runner.sqlite when preparing a lane transfer.
        path = self.store.path.with_name(f"{self.store.path.stem}-pool-bindings.sqlite")
        db.execute("ATTACH DATABASE ? AS pool_bindings", (str(path),))
        db.execute(_POOL_BINDINGS_SCHEMA)

    def disk_hold(self) -> str:
        """No mutation; OFF by default. Check the filesystem hosting the pool."""
        if self.min_free_gb <= 0 or not self.repos:
            return ""
        path = self.root
        while not path.exists() and path != path.parent:
            path = path.parent
        try:
            free = shutil.disk_usage(path).free / 1024**3
        except OSError:
            return "worktree disk availability unknown"
        return (f"worktree disk below floor ({free:.1f} GiB free; need {self.min_free_gb:g} GiB)"
                if free < self.min_free_gb else "")

    def _check_disk(self) -> None:
        if reason := self.disk_hold():
            raise WorkspaceError(reason)

    def _pool(self, repo: str) -> str:
        return f"{self.owner}/{repo}"

    def registered_repo(self, name: str) -> RepoSpec | None:
        """The clone pinned by existing slots, including cleanup after a guarded rollback."""
        configured = self.repos.get(name)
        if self._write_policy is None:
            return configured
        row = self.store.db.execute(
            "SELECT repo FROM pool_bindings.bindings WHERE pool=? "
            "AND EXISTS (SELECT 1 FROM main.slots WHERE slots.pool=bindings.pool)",
            (self._pool(name),)).fetchone()
        if row is None:
            return configured
        binding = json.loads(row[0])
        binding["base"] = Path(binding["base"])
        binding["project"] = tuple(binding["project"])
        pinned = RepoSpec(**binding)
        if (configured is not None
                and replace(configured, max_slots=pinned.max_slots, fetch_url_overrides=()) == pinned):
            return configured
        return pinned

    def _pin_repo(self, repo: RepoSpec) -> None:
        registered = self.registered_repo(repo.name)
        promote_legacy = False
        if registered is not None and replace(registered, max_slots=repo.max_slots) != repo:
            promote_legacy = repo_access.matches_legacy_clone(registered, repo, self.env)
            if not promote_legacy:
                raise WorkspaceError("existing slots pin a different repository binding")
        # Record the clone before leasing. A binding without slots can be replaced after a failed
        # lease or after the last slot is removed. A verified legacy clone can gain its project identity.
        binding = {**asdict(repo), "base": str(repo.base)}
        del binding["fetch_url_overrides"]  # cleanup never fetches through a child transport override
        self.store.db.execute(
            "INSERT INTO pool_bindings.bindings(pool,repo) VALUES(?,?) ON CONFLICT(pool) DO UPDATE "
            "SET repo=excluded.repo WHERE ? OR NOT EXISTS (SELECT 1 FROM main.slots WHERE pool=excluded.pool)",
            (self._pool(repo.name), json.dumps(binding), promote_legacy))

    # -- inspection ------------------------------------------------------------------
    def unsafe_reason(self, path: Path, repo: RepoSpec) -> str:
        """Why the slot may NOT be returned; empty when it is safe."""
        try:
            dotgit = path / ".git"
            if not dotgit.exists() and not dotgit.is_symlink():
                return "missing"
            # Before any git command in the slot: with a foreign admin dir git would succeed
            # through another worktree's HEAD and index.
            if why := self._admin_reason(path, repo):
                return f"{POOL_ADMIN_HOLD_NOTE}: {why}"
            if self.index_flags_reason(path):
                return "index flags may hide tracked changes"
            # Untracked scratch (evidence, logs) is archived on return, not a reason to keep
            # the slot: it held 11 of 12 slots of one lane forever. Tracked edits still hold.
            if self.run_git(path, "status", "--porcelain", "--untracked-files=no", env=self.env):
                return DIRTY_HOLD_NOTE
        except (WorkspaceError, UnicodeError) as e:
            return f"cannot verify: {e}"
        return ""

    def index_flags_reason(self, path: Path, *, timeout: float = 600) -> str:
        """Fail closed when Git index flags could hide tracked working-tree edits."""
        entries = self.run_git(path, "ls-files", "-v", "-z", timeout=timeout, env=self.env).split("\0")
        for entry in entries:
            if not entry or len(entry) < 2:
                continue
            tag = entry[0]
            if tag == "S" or tag.islower():  # skip-worktree or assume-unchanged
                return f"tracked path has {tag} index flag"
        return ""

    def _common_dir(self, repo: RepoSpec, *, timeout: float = 600,
                    recover_locks: bool = True, metadata_query=None) -> str:
        """Canonical git common dir of the repository's base clone. Read-only; runs in the base, never a slot.
        Resolved on every call rather than taken from base_lock's key cache: an integrity check must not
        trust a value remembered for another purpose."""
        base = os.path.realpath(repo.base)
        common = (metadata_query(Path(base), "common-dir") if metadata_query is not None else
                  self.run_git(Path(base), "rev-parse", "--git-common-dir", timeout=timeout, env=self.env,
                      recover_locks=recover_locks))
        return os.path.realpath(os.path.join(base, common))

    def _admin_check(self, path: Path, repo: RepoSpec, *, timeout: float = 600,
                     recover_locks: bool = True, metadata_query=None) -> tuple[str, str]:
        """(reason, admin dir): reason is '' when the slot's .git file names an admin dir directly under
        ``<common dir of repo.base>/worktrees`` whose ``commondir`` is that common dir and whose ``gitdir``
        back-pointer is this slot. Admin ids are derived from directory names and so may be reused by any
        other ``git worktree add`` on the same clone once an admin dir disappears: a slot left pointing at a
        reused id would share another worktree's HEAD and index while every git command still succeeds.

        Reads files only, plus one read-only git call in the base clone; never runs git in the slot.
        Paths are compared after realpath, so /var vs /private/var style aliases do not matter. Raises
        WorkspaceError only when the base clone's common dir cannot be resolved."""
        dotgit = path / ".git"
        if dotgit.is_symlink():
            return "slot .git is a symlink", ""
        if not dotgit.is_file():
            return "slot .git is not a regular file", ""
        try:
            lines = dotgit.read_text().splitlines()
        except (OSError, UnicodeError) as e:
            return f"slot .git is unreadable: {e}", ""
        if len(lines) != 1 or not lines[0].startswith("gitdir: ") or not lines[0][8:].strip():
            return "slot .git is not a single gitdir line", ""
        # Relative gitdir paths (worktree.useRelativePaths) are relative to the file's directory, as git reads them.
        admin = os.path.realpath(os.path.join(path, lines[0][8:].strip()))
        common = self._common_dir(repo, timeout=timeout, recover_locks=recover_locks,
                                  metadata_query=metadata_query)
        listing = os.path.realpath(os.path.join(common, "worktrees"))
        if os.path.dirname(admin) != listing:
            return f"admin dir {admin} is not under {listing}", admin
        if not os.path.isdir(admin):
            return f"admin dir {admin} is missing", admin
        try:
            commondir = Path(admin, "commondir").read_text().strip()
            back = Path(admin, "gitdir").read_text().strip()
        except (OSError, UnicodeError) as e:
            return f"admin dir {admin} is unreadable: {e}", admin
        if not commondir or os.path.realpath(os.path.join(admin, commondir)) != common:
            return f"admin dir {admin} does not belong to {common}", admin
        if not back or os.path.realpath(os.path.join(admin, back)) != os.path.realpath(dotgit):
            return f"admin dir {admin} belongs to another worktree ({back or 'no gitdir'})", admin
        return "", admin

    def _admin_reason(self, path: Path, repo: RepoSpec, *, timeout: float = 600) -> str | None:
        """Why git must not be run in this slot because of its admin link; None when the link is sound."""
        return self._admin_check(path, repo, timeout=timeout)[0] or None

    def _warn_admin(self, path: Path, repo: RepoSpec) -> None:
        """One WARNING for a slot held for its admin link, with the timestamps that help find who removed
        or replaced the admin dir: the admin dir itself and the ``worktrees`` listing that contained it."""
        def mtime(p: str) -> str:
            try:
                return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(os.stat(p).st_mtime))
            except OSError:
                return "absent"
        try:
            why, admin = self._admin_check(path, repo, timeout=30)
            listing = os.path.join(self._common_dir(repo, timeout=30), "worktrees")
        except WorkspaceError as e:
            why, admin, listing = f"cannot verify: {e}", "", ""
        log.warning("%s: worktree %s held (%s): %s; admin dir %s (mtime %s); admin listing %s (mtime %s)",
                    self.owner, path, POOL_ADMIN_HOLD_NOTE, why or "link sound again",
                    admin or "unknown", mtime(admin) if admin else "n/a",
                    listing or "unknown", mtime(listing) if listing else "n/a")

    def audit_admin(self) -> list[str]:
        """Periodic pass: hold every free slot whose admin link fails ``_admin_reason``, before a lease
        would hand it out. Reads files only (plus one read-only git call per base clone). The rule is the one
        unsafe_reason applies: any present ``.git`` (a symlink too, even dangling) is checked; a slot whose
        ``.git`` is absent is left to lease(), which holds it as missing. Returns the newly held paths."""
        self._assert_admitted()
        held = []
        for name, repo in self.repos.items():
            if not self._rows(name, "free"):
                continue
            with base_lock(repo.base, write_policy=self._write_policy):
                for row in self._rows(name, "free"):
                    path = Path(row["path"])
                    if not os.path.lexists(path / ".git"):
                        continue
                    try:
                        why = self._admin_reason(path, repo, timeout=30)
                    except WorkspaceError as e:
                        log.warning("%s: worktree admin audit of %s skipped: %s", self.owner, name, e)
                        break
                    if not why:
                        continue
                    claim = self.store.db.execute(
                        "UPDATE slots SET state='held', note=?, updated_at=? "
                        "WHERE path=? AND state='free' AND attempt='' AND updated_at=?",
                        (POOL_ADMIN_HOLD_NOTE, iso(), str(path), row["updated_at"]))
                    if claim.rowcount == 1:
                        self._warn_admin(path, repo)
                        held.append(str(path))
        return held

    # -- prevent: lock every slot's admin entry -------------------------------------------------
    def _lock_reason(self) -> str:
        return f"mesh-runner:{self.owner}"

    def _lock(self, path: Path, repo: RepoSpec) -> bool:
        """Lock the slot's admin entry (``git worktree lock``): ``git worktree prune`` skips locked entries.

        A prune run by a process for which the slot's path does not exist (another mount view, a sandbox, a
        volume not mounted there) otherwise deletes the admin dir of a live slot, and the slot is held from then
        on. Only a slot whose admin link is sound is locked; True when this call locked it."""
        self._assert_admitted()
        why, admin = self._admin_check(path, repo, timeout=30)
        if why or os.path.lexists(os.path.join(admin, "locked")):
            return False
        self.run_git(repo.base, "worktree", "lock", "--reason", self._lock_reason(), str(path), env=self.env, timeout=30)
        return True

    def _unlock(self, path: Path, repo: RepoSpec) -> bool:
        """Undo ``_lock`` before git removes the worktree (``worktree remove`` and ``move`` refuse a locked
        one). True when this call unlocked it."""
        self._assert_admitted()
        why, admin = self._admin_check(path, repo, timeout=30)
        if why or not os.path.lexists(os.path.join(admin, "locked")):
            return False
        self.run_git(repo.base, "worktree", "unlock", str(path), env=self.env, timeout=30)
        return True

    def _lock_quietly(self, path: Path, repo: RepoSpec) -> None:
        """``_lock`` whose failure only logs: the periodic ``lock_slots`` pass retries it."""
        try:
            self._lock(path, repo)
        except WorkspaceError as e:
            log.warning("%s: worktree %s not locked yet: %s", self.owner, path, e)

    def lock_slots(self) -> list[str]:
        """Periodic pass: lock every slot of this pool (free, leased or held) whose admin link is sound and
        not locked yet, so slots made before locking existed are protected too. Costs a file check per slot
        and one git call per slot it locks. Returns the newly locked paths."""
        self._assert_admitted()
        locked = []
        for name, repo in self.repos.items():
            if not self._rows(name):
                continue
            with base_lock(repo.base, write_policy=self._write_policy):
                for row in self._rows(name):
                    path = Path(row["path"])
                    if not os.path.lexists(path / ".git"):
                        continue
                    try:
                        if self._lock(path, repo):
                            locked.append(str(path))
                    except WorkspaceError as e:
                        log.warning("%s: worktree %s not locked: %s", self.owner, path, e)
        if locked:
            log.info("%s: locked %d worktree(s) against a foreign prune: %s", self.owner, len(locked),
                     ", ".join(locked))
        return locked

    # -- recover: a slot whose admin dir was removed ----------------------------------------------
    def _orphan_admin(self, path: Path, repo: RepoSpec) -> str:
        """The admin dir the slot's ``.git`` names when that dir is missing and is the slot's only link fault
        (directly under the base clone's ``worktrees/``); '' for a sound link or any other fault (a symlinked
        ``.git``, a foreign or reused admin dir), which stays with the operator."""
        why, admin = self._admin_check(path, repo, timeout=30)
        return admin if admin and why == f"admin dir {admin} is missing" else ""

    def _archive_orphan(self, path: Path, repo: RepoSpec, label: str) -> tuple[str, str, str]:
        """Save the content of a slot whose admin dir is gone, without running git in the slot itself.

        Git cannot run in the slot (its ``.git`` names a missing admin dir), so the base clone's object store
        is used with a scratch index: the commit whose tree the slot's tracked files match is found among the
        newest commits of the clone; when none matches exactly, the slot's tracked and untracked (not ignored)
        content is committed on top of the closest one onto a never-pushed ref under ``ARCHIVE_REF_PREFIX``,
        read back before the caller may move anything. Ignored files are not committed: they move with the
        directory. Returns (base commit, archive ref or '', summary)."""
        real = os.path.realpath(path)
        common = self._common_dir(repo, timeout=60)
        name, email = self.identity or ("mesh-runner", "mesh-runner@localhost")
        base_env = dict(self.env if self.env is not None else os.environ)
        base_env.update({"GIT_AUTHOR_NAME": name, "GIT_AUTHOR_EMAIL": email,
                         "GIT_COMMITTER_NAME": name, "GIT_COMMITTER_EMAIL": email})
        with tempfile.TemporaryDirectory(prefix="orphan-index-") as scratch:
            index = os.path.join(scratch, "index")
            env = {**base_env, "GIT_INDEX_FILE": index}

            def g(*args: str, check: bool = True) -> str:
                return self.run_git(Path(real), f"--git-dir={common}", f"--work-tree={real}", *args, check=check, env=env)

            def measure(commit: str) -> tuple[list[str], list[str], list[str]]:
                if os.path.exists(index):
                    os.unlink(index)
                g("read-tree", commit)
                g("update-index", "-q", "--refresh", check=False)
                subs = [line.split("\t", 1)[1] for line in g("ls-tree", "-r", commit).splitlines()
                        if line.split()[1] == "commit"]
                excl = [f":!{p}" for p in subs]
                tracked = [x for x in g("diff-files", "--name-only", "--", ".", *excl).splitlines() if x]
                untracked = [x for x in g("ls-files", "--others", "--exclude-standard", "--", ".",
                                          *excl).splitlines() if x]
                return tracked, untracked, excl

            stamp = int(os.stat(real).st_mtime) + 86400
            best = None
            for commit in g("rev-list", f"--before={stamp}", f"--max-count={ORPHAN_CANDIDATES}", "--all").split():
                tracked, untracked, excl = measure(commit)
                score = len(tracked) + len(untracked)
                if best is None or score < best[0]:
                    best = (score, commit, tracked, untracked, excl)
                if score == 0:
                    break
            if best is None:
                raise WorkspaceError("orphan archive: no candidate commit in the base clone")
            score, commit, tracked, untracked, excl = best
            if not score:
                return commit, "", f"clean at {commit[:12]}"
            measure(commit)
            g("add", "-A", "--", ".", *excl)
            tree = g("write-tree")
            new = g("commit-tree", tree, "-p", commit, "-m",
                    f"mesh-runner archive of an orphaned worktree\n\nslot: {path}\nattempt: {label}")
            stem = f"{ARCHIVE_REF_PREFIX}/orphan-{label[:8]}-{path.name}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
            ref, n = stem, 0
            while g("rev-parse", "-q", "--verify", ref, check=False):
                n += 1
                ref = f"{stem}-{n}"
            g("update-ref", ref, new, "")
            if g("rev-parse", f"{ref}^{{tree}}") != tree:
                raise WorkspaceError(f"orphan archive: ref {ref} does not hold the snapshot")
        return commit, ref, (f"{len(tracked)} tracked + {len(untracked)} untracked file(s) beside "
                             f"{commit[:12]} saved as {ref}")

    def _park_orphan(self, path: Path) -> Path:
        """Move the slot directory, ignored files included, into ``<archive>/orphan-admin/<owner>/`` on the
        same volume (a rename: nothing is copied or deleted). Returns the new location."""
        if path.is_symlink():
            raise WorkspaceError(f"orphan archive: slot path {path} is a symlink")
        real = Path(os.path.realpath(path))
        base = self.archive_root if self.archive_root is not None else self.root.parent.parent / "slot-archive"
        parent = Path(os.path.realpath(base)) / "orphan-admin" / self.owner
        parent.mkdir(parents=True, exist_ok=True)
        if os.stat(parent).st_dev != os.stat(real).st_dev:
            raise WorkspaceError(f"orphan archive: {parent} is not on the volume of {real}; slot left in place")
        stem = parent / f"{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{path.parent.name}-{path.name}"
        dest, n = stem, 0
        while os.path.lexists(dest):
            n += 1
            dest = stem.with_name(f"{stem.name}-{n}")
        os.rename(real, dest)
        return dest

    def recover_orphans(self, open_attempts: set[str]) -> list[str]:
        """Periodic pass: return to the pool every held slot whose admin dir was removed (a foreign
        ``git worktree prune``) and whose work nobody will resume in it.

        Taken: held for the admin link, the admin dir missing (the only fault), and no attempt or a finished
        one whose task has no open attempt of this agent. Its content is saved (``_archive_orphan``), the
        directory moved to the orphan archive (``_park_orphan``) and the row dropped; the next lease makes a
        fresh, locked slot. Anything else stays held. Returns the recovered paths."""
        self._assert_admitted()
        recovered = []
        rows = [dict(r) for r in self.store.db.execute(
            "SELECT * FROM slots WHERE state='held' AND pool LIKE ?", (f"{self.owner}/%",))]
        for row in rows:
            if POOL_ADMIN_HOLD_NOTE not in row["note"]:
                continue
            attempt = row["attempt"]
            if attempt:
                a = self.store.get(attempt)
                if attempt in open_attempts or a is None or a.state in OPEN \
                        or self.store.open_for_task(a.agent, a.task_id):
                    continue
            repo = self.registered_repo(row["pool"].split("/", 1)[1])
            if repo is None:
                continue
            path = Path(row["path"])
            try:
                with base_lock(repo.base, write_policy=self._write_policy):
                    self._maintenance_guard(attempt, row["path"])
                    cur = self.store.db.execute("SELECT * FROM slots WHERE path=?", (row["path"],)).fetchone()
                    if not cur or dict(cur) != row or not self._orphan_admin(path, repo):
                        continue
                    _, ref, what = self._archive_orphan(path, repo, attempt or "held")
                    if not self._claim(row):
                        continue
                    try:
                        dest = self._park_orphan(path)
                    except (OSError, WorkspaceError):
                        self._unclaim(row)
                        raise
                    self.store.db.execute("DELETE FROM slots WHERE path=? AND state='freeing' AND attempt=?",
                                          (row["path"], attempt))
            except (WorkspaceError, OSError, UnicodeError, sqlite3.Error) as e:
                log.warning("%s: orphaned worktree %s stays held: %s", self.owner, path, e)
                continue
            try:
                self.store.event(attempt or "held", "slot-orphan-recovered", f"{path} -> {dest}; {what}")
            except sqlite3.Error:
                pass
            log.warning("%s: orphaned worktree %s (admin dir removed) recovered: %s; directory moved to %s",
                        self.owner, path, what, dest)
            recovered.append(str(path))
        return recovered

    def _orphan_branch(self, repo: RepoSpec, commit: str) -> str:
        """The one local branch whose tip is ``commit`` and that no worktree has checked out; '' otherwise.
        An orphaned slot lost its HEAD with its admin dir: this is the branch it most likely had."""
        names = [r for r in self.run_git(repo.base, "for-each-ref", "--points-at", commit, "--format=%(refname)",
                                "refs/heads", env=self.env).splitlines()
                 if r and not r.startswith("refs/heads/runner-keep/")]
        taken = {ref for _, ref in self._worktree_branches(repo)}
        names = [r for r in names if r not in taken]
        return names[0][len("refs/heads/"):] if len(names) == 1 else ""

    def _reseat_orphan(self, path: Path, repo: RepoSpec, attempt_id: str) -> str:
        """Rebuild, at the same path, a leased slot whose admin dir was removed, so its attempt can be
        checkpointed and resumed. Caller holds the base lock and the lease.

        The content is saved first (``_archive_orphan``), the old directory moved to the orphan archive, a
        fresh locked worktree made at the same path on the matched commit, the saved tracked and untracked
        content laid back on top of it (index at HEAD: edits show as edits) and the branch the commit is the
        tip of checked out when it is unambiguous. Ignored files stay in the archived directory. Returns a
        summary for the log."""
        _, admin_name = self._admin_check(path, repo, timeout=30)
        commit, ref, what = self._archive_orphan(path, repo, attempt_id)
        branch = self._orphan_branch(repo, commit)
        real = Path(os.path.realpath(path))
        dest = self._park_orphan(path)
        staging = self._staging_path(path)
        try:
            self.run_git(repo.base, "worktree", "add", "--quiet", "--detach", str(staging), commit, env=self.env)
            self.run_git(repo.base, "worktree", "move", str(staging), str(path), env=self.env)
        except WorkspaceError:
            if not os.path.lexists(path):
                os.rename(dest, real)          # nothing was made at the path: the original goes back
            raise
        if why := self._admin_reason(path, repo):
            raise WorkspaceError(f"rebuilt worktree {path}: {why}")
        self._configure(path)
        self._keep_base_bare(repo)
        if ref:
            self.run_git(path, "read-tree", "-u", "--reset", ref, env=self.env)
            self.run_git(path, "reset", "--quiet", env=self.env)     # index back to HEAD; the files keep the saved state
        if branch:
            try:
                self.run_git(path, "checkout", "--quiet", branch, env=self.env)
            except WorkspaceError as e:
                log.warning("%s: rebuilt worktree %s stays detached at %s: %s", self.owner, path, commit[:12], e)
                branch = ""
        self._lock_quietly(path, repo)
        summary = (f"admin dir {os.path.basename(admin_name)} was removed; {what}; old directory moved to {dest}; "
                   f"rebuilt at {commit[:12]}" + (f" on branch {branch}" if branch else " (detached)"))
        try:
            self.store.event(attempt_id, "slot-orphan-reseated", f"{path}: {summary}")
        except sqlite3.Error:
            pass
        log.warning("%s: leased worktree %s (attempt %s) rebuilt: %s", self.owner, path, attempt_id[:8], summary)
        return summary

    def _save_detached_commits(self, path: Path, repo: RepoSpec, attempt_id: str) -> str:
        """Keep commits of a detached HEAD that the remote lacks. Returns the ref or ''."""
        if self.run_git(path, "symbolic-ref", "-q", "HEAD", check=False, env=self.env):
            return ""                              # on a branch: the branch ref keeps them
        ahead = self.run_git(path, "rev-list", "--count", "HEAD", "--not", f"--remotes={repo.remote}", env=self.env)
        if ahead == "0":
            return ""
        ref = f"refs/heads/runner-keep/{attempt_id[:8]}-{path.name}"
        self.run_git(path, "update-ref", ref, "HEAD", env=self.env)
        return ref

    def _rows(self, repo: str, state: str | None = None) -> list[dict]:
        q, args = "SELECT * FROM slots WHERE pool=?", [self._pool(repo)]
        if state:
            q, args = q + " AND state=?", args + [state]
        return [dict(r) for r in self.store.db.execute(q + " ORDER BY path", args)]

    def _set(self, path: Path, repo: str, state: str, attempt: str = "", note: str = "") -> None:
        self._assert_admitted()
        self.store.db.execute(
            "INSERT INTO slots(path,pool,attempt,state,note,updated_at) VALUES(?,?,?,?,?,?) "
            "ON CONFLICT(path) DO UPDATE SET attempt=excluded.attempt, state=excluded.state, "
            "note=excluded.note, updated_at=excluded.updated_at",
            (str(path), self._pool(repo), attempt, state, note, iso()))

    # -- lease / release ---------------------------------------------------------------
    def lease(self, attempt_id: str, repo_name: str, *, preferred_path: str | None = None,
              inherit_from: frozenset[str] | set[str] = frozenset()) -> Path:
        """A slot for ``attempt_id``. ``inherit_from``: earlier attempts of the same card whose work goes
        on in this one (a turn-cap continuation, ``runner._turn_cap_carry``); when ``preferred_path`` is
        a slot one of them left held for uncommitted changes, that slot is leased as it is."""
        self._assert_admitted()
        repo = self.repos[repo_name]
        with base_lock(repo.base, write_policy=self._write_policy):
            self._assert_admitted()
            if self._write_policy is not None:
                self._pin_repo(repo)
            inherited = self._inherit(attempt_id, repo_name, repo, preferred_path, inherit_from)
            if inherited is not None:
                return inherited
            return self._lease(attempt_id, repo_name, repo, preferred_path=preferred_path)

    def inheritable(self, path: str | None, inherit_from: frozenset[str] | set[str]) -> bool:
        """``path`` is a slot of this pool held only for uncommitted changes by one of ``inherit_from``.
        Database only: the cheap pre-check a start makes before its checkout; ``lease`` still decides."""
        if not path or not inherit_from:
            return False
        row = self.store.db.execute("SELECT state, note, attempt FROM slots WHERE path=? AND pool LIKE ?",
                                    (path, f"{self.owner}/%")).fetchone()
        return bool(row) and row[0] == "held" and row[1] == DIRTY_HOLD_NOTE and row[2] in inherit_from

    def _inherit(self, attempt_id: str, repo_name: str, repo: RepoSpec, path: str | None,
                 inherit_from: frozenset[str] | set[str]) -> Path | None:
        """Lease ``path`` to ``attempt_id`` as it is: a slot of this pool that an earlier attempt of the
        same card (one of ``inherit_from``) left held for uncommitted changes. Its working tree, index,
        unfinished merge and ignored files are the card's work in progress: nothing in it is touched, the
        row alone changes, by a compare-and-swap on the row as read. None (the ordinary lease follows)
        when the row is anything else, a maintenance window holds it, or its admin link is not sound."""
        if not path or not inherit_from:
            return None
        row = next((r for r in self._rows(repo_name) if r["path"] == path), None)
        if (row is None or row["state"] != "held" or row["note"] != DIRTY_HOLD_NOTE
                or row["attempt"] not in inherit_from):
            return None
        slot = Path(path)
        try:
            self._maintenance_guard(row["attempt"], path)
            why = self._admin_reason(slot, repo)
        except WorkspaceError as e:
            why = str(e)
        if why:
            log.warning("%s: held worktree %s of attempt %s not carried to attempt %s: %s",
                        self.owner, path, row["attempt"][:8], attempt_id[:8], why)
            return None
        cur = self.store.db.execute(
            "UPDATE slots SET attempt=?, state='leased', note='', updated_at=? "
            "WHERE path=? AND state='held' AND attempt=? AND note=? AND updated_at=?",
            (attempt_id, iso(), path, row["attempt"], DIRTY_HOLD_NOTE, row["updated_at"]))
        if cur.rowcount != 1:
            return None                    # `free-slot` or the dead-slot pass won the row meanwhile
        log.info("%s: held worktree %s carried from attempt %s to attempt %s with its uncommitted work",
                 self.owner, path, row["attempt"][:8], attempt_id[:8])
        return slot

    def _suspended_sources(self, repo_name: str, attempt_id: str) -> set[str]:
        """Slots that other attempts of this pool were suspended from and have not been restored to."""
        if not self.store.db.execute("SELECT 1 FROM sqlite_master WHERE name='workspace_checkpoints'").fetchone():
            return set()                  # nothing was ever suspended in this registry
        return {r[0] for r in self.store.db.execute(
            "SELECT source FROM workspace_checkpoints WHERE owner=? AND repo=? AND attempt<>? "
            "AND phase IN ('releasing','released')", (self.owner, repo_name, attempt_id))}

    RETURNING_HOURS = 3         # an ownership-loss note older than this no longer keeps its slots aside

    def _returning_sources(self) -> set[str]:
        """Working copies named by this lane's ownership-loss notes (``runner.OWNERSHIP_LOSS`` marks that
        no return has spent yet): the paths on which a card that left the lane (to a review, to another
        agent) continues its session if it comes back. A card that was closed (done, cancelled) when it left
        is not expected back and names nothing: on a busy lane those notes cover nearly every slot and the
        order would say nothing. The exception is the one the return verdict makes too: a decision request
        closed (done) by its answer is reopened by its asker with the next question and continues in the
        same session, so its paths are kept. A cancelled request names nothing.
        Unreadable notes and notes older than ``RETURNING_HOURS`` name nothing."""
        since = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=self.RETURNING_HOURS)).isoformat()
        out: set[str] = set()
        try:
            rows = self.store.db.execute(
                "SELECT value FROM marks WHERE agent=? AND key='ownership_loss' AND value<>'' AND at>=?",
                (self.owner, since)).fetchall()
        except Exception:                                # noqa: BLE001 - an ordering hint never fails a lease
            return out
        for (value,) in rows:
            try:
                note = json.loads(value)
                paths = note.get("session_workspaces", note.get("workspaces")) or []
                status = note.get("observed_status")
                closed = (status in ("done", "cancelled")
                          and not (status == "done" and note.get("decision_request") is True))
            except (ValueError, AttributeError):
                continue
            if not closed:
                out.update(p for p in paths if isinstance(p, str))
        return out

    def _lease(self, attempt_id: str, repo_name: str, repo: RepoSpec, *,
               preferred_path: str | None = None) -> Path:
        self._check_disk()
        self._keep_base_bare(repo)
        self._clean_staging(repo)
        self._fetch_for_lease(repo)
        self._check_disk()
        start = f"{repo.remote}/{repo.branch}"
        slots = self._rows(repo_name, "free")
        # Preference only reorders this pool's free inventory. Normal admission checks
        # and the base lock still apply; held, foreign and unknown paths cannot enter.
        # A slot that a suspended attempt of this pool left is the one path where that attempt's
        # session can continue (a restore to any other path starts the session anew), so other
        # work takes such a slot last. The attempt's own old slot stays first for its restore.
        waited = self._suspended_sources(repo_name, attempt_id)
        # The same holds, one step weaker, for a slot a card of this lane left when it went away and may
        # come back to (``_returning_sources``): other work takes it after the plain free slots.
        returning = self._returning_sources()
        slots.sort(key=lambda slot: (slot["path"] != preferred_path, slot["path"] in waited,
                                     slot["path"] in returning))
        # While the pool may still grow, such a kept-aside slot is not taken at all: a new slot costs one
        # checkout, taking the old one costs its owner the session (a returning card starts fresh on another
        # path; a restore that has to move keeps the session only where the harness is confined). At the
        # maximum it is taken as before, and a caller that names the path gets it.
        room = len(self._rows(repo_name)) < repo.max_slots
        aside = {slot["path"] for slot in slots if room and slot["path"] != preferred_path
                 and (slot["path"] in returning or slot["path"] in waited)}
        # The slot a returning card names may be gone from the inventory: the slot pruner removes free slots
        # of long waits. While the pool may grow, the new slot is made at that very path, so the card finds
        # its paths and keeps its session; the free slots are left for other work.
        again = self._gone_preferred(repo, repo_name, preferred_path) if room else None
        for slot in ([] if again else slots):
            if slot["path"] in aside:
                continue
            path = Path(slot["path"])
            # Only this pool's free inventory is eligible for config repair. Validate
            # the admin link before writing anything; never follow a foreign HEAD/index.
            if path.is_dir() and not self._admin_reason(path, repo):
                self._lock_quietly(path, repo)
                self._configure(path)
            reason = self.unsafe_reason(path, repo)
            if reason:
                self._set(path, repo_name, "held", note=f"found while free: {reason}")
                if reason.startswith(POOL_ADMIN_HOLD_NOTE):
                    self._warn_admin(path, repo)
                continue
            self.run_git(path, "checkout", "--quiet", "--detach", start, env=self.env)
            self._set(path, repo_name, "leased", attempt_id)
            return path
        if len(self._rows(repo_name)) >= repo.max_slots:
            raise WorkspaceError(f"no free worktree for {repo_name} (max {repo.max_slots}; see `mesh-runner slots`)")
        self._check_disk()
        # a new slot never takes the name of a slot somebody may come back to: the pruner removes such
        # slots while their owner is parked, and the lowest free number would then be exactly that path
        path = again or self._new_path(repo, avoid=waited | returning)
        # git names the admin dir after the basename it is given, and slot-N names repeat across the pools
        # sharing one base clone. Adding under an owner-prefixed name and moving it into place keeps an
        # owner-unique admin id while the directory stays slot-N.
        staging = self._staging_path(path)
        self.run_git(repo.base, "worktree", "add", "--quiet", "--detach", str(staging), start, env=self.env)
        self.run_git(repo.base, "worktree", "move", str(staging), str(path), env=self.env)
        if why := self._admin_reason(path, repo):
            self._set(path, repo_name, "held", note=f"{POOL_ADMIN_HOLD_NOTE}: {why}")
            self._warn_admin(path, repo)
            raise WorkspaceError(f"new worktree {path}: {why}")
        # Inventory before configuration: a refused config write (another writer's config.lock) must
        # leave a known free slot that the next lease repairs and reuses, not an unregistered directory
        # that every later lease skips while failed retries pile up more of them.
        self._set(path, repo_name, "free", note="new; configuration pending")
        self._lock_quietly(path, repo)
        self._configure(path)
        self._keep_base_bare(repo)       # _configure may have just switched per-worktree config on
        self._set(path, repo_name, "leased", attempt_id)
        return path

    def _gone_preferred(self, repo: RepoSpec, repo_name: str, preferred_path: str | None) -> Path | None:
        """``preferred_path`` when it is a slot path of this pool that neither the inventory nor the disk
        has any more; otherwise None (the ordinary order applies)."""
        if not preferred_path:
            return None
        path = Path(preferred_path)
        if path.parent != self.root / repo.name or not re.fullmatch(r"slot-[1-9]\d*", path.name):
            return None
        if path.exists() or path.is_symlink() or any(r["path"] == preferred_path for r in self._rows(repo_name)):
            return None
        return path

    def _keep_base_bare(self, repo: RepoSpec) -> None:
        """With per-worktree config on, a bare base is bare for itself only.

        ``extensions.worktreeConfig`` (switched on by ``_configure`` for the per-worktree identity) makes git
        apply the shared ``core.bare`` to every linked worktree as well. On a bare base each slot then answers
        "this operation must be run in a work tree": ``git status`` fails and its checkpoint cannot list files.
        git's rule for this extension is to keep ``core.bare`` in the main worktree's ``config.worktree``.

        It is written there first and removed from the shared file second, so the base is bare at every
        moment. A base that is not bare, or has the extension off, is left alone; repeating the call changes
        nothing, which also repairs a base an earlier runner left in the broken form."""
        if self.run_git(repo.base, "config", "--get", "extensions.worktreeConfig", check=False, env=self.env) != "true":
            return
        common = Path(self.run_git(repo.base, "rev-parse", "--path-format=absolute", "--git-common-dir", env=self.env))
        shared = str(common / "config")
        if self.run_git(repo.base, "config", "--file", shared, "--get", "core.bare", check=False, env=self.env) != "true":
            return
        self.run_git(repo.base, "config", "--file", str(common / "config.worktree"), "core.bare", "true", env=self.env)
        self.run_git(repo.base, "config", "--file", shared, "--unset-all", "core.bare", env=self.env)
        log.info("%s: base %s: core.bare moved to config.worktree (per-worktree config is on)", self.owner, repo.base)

    def _owner_tag(self) -> str:
        """The owner as a git-safe admin id prefix."""
        return re.sub(r"[^A-Za-z0-9._-]", "-", self.owner).strip(".-") or "pool"

    def _staging_path(self, path: Path) -> Path:
        """Where a new slot is added before it is moved to ``path``: same parent, owner-prefixed name."""
        staging = path.with_name(f"{self._owner_tag()}-{path.name}")
        n = 0
        while os.path.lexists(staging):            # a leftover that could not be removed: never reuse it
            n += 1
            staging = path.with_name(f"{self._owner_tag()}-{path.name}.{n}")
        return staging

    def _clean_staging(self, repo: RepoSpec) -> None:
        """Remove staging worktrees left by a crash between ``worktree add`` and ``worktree move``.

        A staging worktree never had a slot row (the row is written after the move), so nothing was ever
        leased in it: it is a fresh detached checkout. It is removed only when its admin link is sound and
        git agrees it is clean (no --force); anything else is kept for the operator."""
        parent = self.root / repo.name
        if not parent.is_dir():
            return
        pattern = re.compile(rf"{re.escape(self._owner_tag())}-slot-[1-9][0-9]*(\.[1-9][0-9]*)?")
        known = {Path(r["path"]).name for r in self._rows(repo.name)}
        for leftover in sorted(parent.iterdir()):
            if (not pattern.fullmatch(leftover.name) or leftover.name in known
                    or leftover.is_symlink() or not leftover.is_dir()):
                continue
            try:
                if why := self._admin_reason(leftover, repo):
                    raise WorkspaceError(why)
                self.run_git(repo.base, "worktree", "remove", str(leftover), env=self.env)
            except WorkspaceError as e:
                log.warning("%s: leftover staging worktree %s kept for operator inspection: %s",
                            self.owner, leftover, e)
                continue
            log.info("%s: removed leftover staging worktree %s", self.owner, leftover)

    def release(self, attempt_id: str, *, paths: list[str] | None = None) -> list[tuple[str, str]]:
        """Return owned slots, optionally limited to exact paths. Unsafe slots are held, never wiped.
        Returns [(path, reason)] for slots that were held."""
        self._maintenance_guard(attempt_id)
        kept = []
        rows = [dict(r) for r in self.store.db.execute(
            "SELECT * FROM slots WHERE attempt=? AND state='leased'", (attempt_id,))]
        if paths is not None:
            allowed = {str(Path(path)) for path in paths}
            rows = [row for row in rows if str(Path(row["path"])) in allowed]
        for slot in rows:
            repo_name = slot["pool"].split("/", 1)[1]
            path, repo = Path(slot["path"]), self.registered_repo(repo_name)
            reason = "repository no longer configured" if repo is None else self.unsafe_reason(path, repo)
            if not reason:
                try:
                    with base_lock(repo.base, write_policy=self._write_policy):
                        self._maintenance_guard(attempt_id, str(path))   # a window opened since the precheck
                        saved = self._save_detached_commits(path, repo, attempt_id)
                        self._free(path, repo)
                    if saved:
                        kept.append((str(path), f"commits saved as {saved}; slot returned"))
                    continue
                except MaintenanceHeld:
                    raise                    # not a reason to hold the slot: leave it exactly as it is
                except WorkspaceError as e:
                    reason = f"cannot return: {e}"
            if repo is None:
                self._maintenance_guard(attempt_id, str(path))
                self._set(path, repo_name, "held", attempt_id, reason)
            else:
                with base_lock(repo.base, write_policy=self._write_policy):
                    # holding a slot rewrites the pinned lease row: never under an opened window
                    self._maintenance_guard(attempt_id, str(path))
                    self._set(path, repo_name, "held", attempt_id, reason)
            kept.append((str(path), reason))
        return kept

    def release_clean(self, a: Attempt, key: str | None = None, *,
                      pinned: frozenset[str] | set[str] = frozenset(), paths: set[str] | None = None) -> None:
        """Return clean slots with no writer, atomically forgetting each lease in the attempt."""
        if a.state not in ("waiting", "ready") or (a.state == "ready" and (a.pid or not paths)):
            return
        self._maintenance_guard(a.id)
        journal = self._checkpoint_rows(a.id)
        if any(row["phase"] != "active" for row in journal):
            return                       # let the checkpoint protocol finish its own release
        saved = self.store.mark(a.agent, a.task_id, key) if key else None
        previous = json.loads(saved[0]) if saved and saved[0] else {}
        rows = [dict(row) for row in self.store.db.execute(
            "SELECT * FROM slots WHERE attempt=? AND state='leased' AND pool LIKE ? ORDER BY path",
            (a.id, f"{self.owner}/%"))]
        for row in rows:
            path = Path(row["path"])
            name = row["pool"].split("/", 1)[1]
            repo = self.registered_repo(name)
            if (repo is None or name in pinned or str(path) not in a.workspaces
                    or paths is not None and str(path) not in paths):
                continue
            with workspace_execution_policy(self._write_policy), base_lock(repo.base):
                self._maintenance_guard(a.id, str(path))
                try:
                    why, admin = self._admin_check(path, repo, timeout=30)
                    if why or self.index_flags_reason(path, timeout=30):
                        continue
                    if any(os.path.lexists(Path(admin) / entry) for entry in (
                            "MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "rebase-apply",
                            "rebase-merge", "sequencer", "BISECT_START")):
                        continue
                    if git(path, "status", "--porcelain", "--untracked-files=all", "--ignore-submodules=none",
                           timeout=30, env=self.env):
                        continue
                    if git(path, "rev-list", "-n1", "HEAD", "--not", "--remotes", timeout=30, env=self.env):
                        continue
                except (WorkspaceError, OSError, UnicodeError) as exc:
                    log.info("%s: worktree %s kept: %s", self.owner, path, exc)
                    continue

                def release():
                    # Check the lease again inside the same commit that removes it from the attempt.
                    self._maintenance_guard(a.id, str(path))
                    slot = self.store.db.execute(
                        "SELECT 1 FROM slots WHERE path=? AND pool=? AND attempt=? AND state='leased'",
                        (str(path), row["pool"], a.id)).fetchone()
                    if slot is None:
                        return False
                    # Preserve the verified tree and free its branch. The next lease gets the remote tip.
                    if (Path(admin) / "HEAD").read_bytes().startswith(b"ref:"):
                        git(path, "checkout", "--quiet", "--detach", "HEAD", timeout=30, env=self.env)
                    (Path(admin) / RESTORE_MARKER).unlink(missing_ok=True)
                    self._set(path, name, "free")
                    self.store.db.execute(
                        "DELETE FROM workspace_checkpoints WHERE owner=? AND attempt=? AND repo=? AND phase='active'",
                        (self.owner, a.id, name))
                    return True

                previous[name] = str(path)
                if not self.store.update_with_marks(
                        a, {key: json.dumps(previous)} if key else {}, expect=a.state, expect_wait=a.wait, validate=release,
                        workspaces=[p for p in a.workspaces if p != str(path)]):
                    return

    def suspend(self, attempt_id: str, metadata: dict, *, writer_stopped: bool = False,
                capture_revoked=None) -> list[str]:
        try:
            with workspace_execution_policy(self._write_policy):
                return self._suspend(attempt_id, metadata, writer_stopped=writer_stopped,
                                     capture_revoked=capture_revoked)
        except MaintenanceHeld:
            raise
        except WorkspaceError as exc:
            # A capture can fail before creating its first journal. Keep both the
            # intended sources and any partial generation, never infer recovery
            # from a later arbitrary comment or from a different suspension.
            binding = {"attempt": attempt_id, "generation": metadata.get("checkpoint_generation"),
                       "sources": sorted(metadata.get("workspaces", [])),
                       "checkpoints": {r["repo"]: r["checkpoint"] for r in self._checkpoint_rows(attempt_id)
                                       if r["phase"] not in ("active", "restored")}}
            raise CheckpointSuspendError(exc, binding) from exc

    def _checkpoint_alias(self, path: Path, repo: RepoSpec, slot: dict, metadata: dict,
                          saved: dict | None) -> tuple[RepoSpec, dict] | None:
        """Find the admitted former clone of this exact lease after a pool cutover."""
        from .checkpoint_admission import clone_identity
        from .maintenance import lease_token

        if (not repo.project or path.parent != self.root / repo.name or path.is_symlink()
                or not re.fullmatch(r"slot-[1-9]\d*", path.name)
                or slot["path"] not in metadata.get("workspaces", [])):
            return None
        aliases = [alias for alias in self.repos.values()
                   if alias.pool_alias_of == repo.name and alias.project == repo.project]
        if not aliases or (saved is None and not self._admin_check(path, repo, recover_locks=False)[0]):
            return None
        for alias in aliases:
            previous, current = Path(alias.base).resolve(), Path(repo.base).resolve()
            if previous == current:
                continue
            binding = {"alias": alias.name, "old_base": str(previous), "new_base": str(current),
                       "lease": lease_token(slot)}
            if saved is not None and saved != binding:
                continue
            if os.path.lexists(path):
                try:
                    why, _ = self._admin_check(path, alias, recover_locks=False)
                except WorkspaceError:
                    continue                  # an unavailable alias grants no source access
                if why:
                    continue
            elif saved is None:
                continue
            if (clone_identity(alias, self.env) == repo.project
                    and clone_identity(repo, self.env) == repo.project):
                return alias, binding
        return None

    def _suspend(self, attempt_id: str, metadata: dict, *, writer_stopped: bool = False,
                 capture_revoked=None) -> list[str]:
        """Checkpoint every owned lease before release. Caller proves the process group stopped.

        A durable journal makes release and restore retryable after any runner restart.
        Partial multi-repo suspension is safe: only independently verified slots are returned.
        """
        if not writer_stopped:
            raise WorkspaceError("checkpoint: writer stop not established")
        from .checkpoint import _clear_tree, base_objects_dir
        self._maintenance_guard(attempt_id)
        checkpoints = self._checkpoints()
        result = []
        for row in self._checkpoint_rows(attempt_id):
            if row["phase"] in ("released", "restoring", "restored"):
                result.append(row["checkpoint"])
        rows = [dict(r) for r in self.store.db.execute(
            "SELECT * FROM slots WHERE attempt=? AND state='leased' AND pool LIKE ?",
            (attempt_id, f"{self.owner}/%"))]
        missing = {slot["pool"].split("/", 1)[1] for slot in rows} - self.repos.keys()
        if missing:
            if capture_revoked is None:
                raise InventoryError("checkpoint: " + ", ".join(sorted(missing))
                                     + ": repository no longer admitted; leases retained")
            result.extend(capture_revoked([slot for slot in rows
                                          if slot["pool"].split("/", 1)[1] in missing]))
            rows = [slot for slot in rows if slot["pool"].split("/", 1)[1] not in missing]
        for slot in rows:
            repo_name = slot["pool"].split("/", 1)[1]
            repo, path = self.repos[repo_name], Path(slot["path"])
            journal = next((r for r in self._checkpoint_rows(attempt_id) if r["repo"] == repo_name), None)
            saved = None
            if journal and journal["phase"] in ("verified", "releasing"):
                manifest = checkpoints.read(Path(journal["checkpoint"]))
                saved = manifest["metadata"].get("pool_rebind")
                if saved is not None and (journal["source"] != str(path)
                        or manifest["metadata"].get("task") != metadata.get("task")
                        or manifest["metadata"].get("attempt") != attempt_id):
                    raise WorkspaceError("checkpoint: pool rebind journal identity differs; lease retained")
            rebound = self._checkpoint_alias(path, repo, slot, metadata, saved)
            if saved is not None and rebound is None:
                raise WorkspaceError("checkpoint: previous pool binding changed; lease retained")
            source_repo, binding = rebound if rebound else (repo, None)
            with base_lock(source_repo.base, write_policy=self._write_policy):
                self._maintenance_guard(attempt_id, slot["path"])
                lease = (str(path), slot["pool"], attempt_id, slot["updated_at"])
                lease_condition = "path=? AND pool=? AND attempt=? AND updated_at=? AND state='leased'"
                if rebound:
                    self._assert_admitted()
                    if (not self.store.db.execute(f"SELECT 1 FROM slots WHERE {lease_condition}", lease).fetchone()
                            or self._checkpoint_alias(path, repo, slot, metadata, saved) != rebound):
                        raise WorkspaceError("checkpoint: previous pool binding changed; lease retained")
                missing_source = rebound is not None and not os.path.lexists(path)
                if missing_source and (saved is None or journal["phase"] != "releasing"):
                    raise WorkspaceError("checkpoint: pool rebind source disappeared; lease retained")
                # Snapshot, reset and clear below all run git in the slot: never through a foreign admin dir.
                if not rebound and self._orphan_admin(path, repo):
                    # its admin dir was removed under it (a foreign prune): rebuild it in place from its content
                    self._reseat_orphan(path, repo, attempt_id)
                if not missing_source:
                    if why := self._admin_reason(path, source_repo):
                        raise WorkspaceError(f"checkpoint: {path}: {POOL_ADMIN_HOLD_NOTE}: {why}; lease retained")
                if journal and journal["phase"] in ("restored", "active"):
                    # A later WAIT needs a new generation; old snapshots remain recoverable.
                    self.store.db.execute("DELETE FROM workspace_checkpoints WHERE owner=? AND attempt=? AND repo=?",
                                          (self.owner, attempt_id, repo_name))
                    journal = None
                if journal is None:
                    import uuid
                    cp = checkpoints.create(uuid.uuid4().hex, path,
                        {**metadata, "repo": repo_name, "attempt": attempt_id,
                         **({"pool_rebind": binding} if rebound else {}),
                         "branch": self.run_git(path, "symbolic-ref", "-q", "HEAD", check=False, env=self.env),
                         "base_sha": self.run_git(path, "rev-parse",
                                                  f"{source_repo.remote}/{source_repo.branch}", env=self.env)})
                    self.store.db.execute(
                        "INSERT INTO workspace_checkpoints VALUES(?,?,?,?,?,?,?)",
                        (self.owner, attempt_id, repo_name, str(cp), str(path), "verified", ""))
                else:
                    cp = Path(journal["checkpoint"])
                    if rebound and saved is None:
                        raise WorkspaceError("checkpoint: pool rebind journal lacks lease proof; lease retained")
                    try:
                        # old-format snapshot: shed regenerable caches, verified swap
                        checkpoints.compact(cp, base_objects=base_objects_dir(source_repo.base, self.env))
                    except (WorkspaceError, OSError) as e:
                        log.warning("checkpoint compact %s skipped: %s", cp.name, e)
                    checkpoints.verify(cp)
                # Every destructive action below has a durable, replay-verified copy.
                # Mark first: a retry must finish returning this lease, never recapture it.
                self.store.db.execute("UPDATE workspace_checkpoints SET phase='releasing' "
                    "WHERE owner=? AND attempt=? AND repo=?", (self.owner, attempt_id, repo_name))
                if not missing_source:
                    self.run_git(path, "reset", "--hard", "--quiet", env=self.env)
                    _clear_tree(path)
                    self.run_git(path, "checkout", "--quiet", "--force", "--detach",
                                 f"{source_repo.remote}/{source_repo.branch}", env=self.env)
                    self._forget_restore(path)
                    if rebound:
                        self._unlock(path, source_repo)
                        self.run_git(source_repo.base, "worktree", "remove", str(path), env=self.env)
                released = ("UPDATE workspace_checkpoints SET phase='released' "
                            "WHERE owner=? AND attempt=? AND repo=?")
                key = (self.owner, attempt_id, repo_name)
                if not rebound:
                    self._set(path, repo_name, "free")
                    self.store.db.execute(released, key)
                else:
                    # Atomically retire the old lease and record the checkpoint for same-path restore.
                    self.store.db.execute("BEGIN IMMEDIATE")
                    try:
                        if self.store.db.execute(f"DELETE FROM slots WHERE {lease_condition}", lease).rowcount != 1:
                            raise WorkspaceError("checkpoint: pool rebind lease changed before release")
                        self.store.db.execute(released, key)
                        self.store.db.execute("COMMIT")
                    except BaseException:
                        self.store.db.execute("ROLLBACK")
                        raise
                result.append(str(cp))
        # Crash after slot free but before journal advance: never touch its new occupant.
        for row in self._checkpoint_rows(attempt_id):
            if row["phase"] == "releasing" and not self.store.db.execute(
                "SELECT 1 FROM slots WHERE path=? AND attempt=? AND state='leased'",
                (row["source"], attempt_id)).fetchone():
                self.store.db.execute("UPDATE workspace_checkpoints SET phase='released' "
                    "WHERE owner=? AND attempt=? AND repo=?", (self.owner, attempt_id, row["repo"]))
        return result

    def _maintenance_guard(self, attempt_id: str = "", path: str = "") -> None:
        """An open maintenance window closes every capture, restore, release and free of its attempt
        and slot. Checked before and, under the repository lock, during each operation."""
        self._assert_admitted()
        from . import maintenance
        if maintenance.held(self.store, attempt=attempt_id, path=path):
            raise MaintenanceHeld("maintenance window held; workspace untouched")

    def _checkpoints(self):
        from .checkpoint import Checkpoints
        self.store.db.execute("CREATE TABLE IF NOT EXISTS workspace_checkpoints ("
            "owner TEXT, attempt TEXT, repo TEXT, checkpoint TEXT, source TEXT, phase TEXT, target TEXT, "
            "PRIMARY KEY(owner,attempt,repo))")
        return Checkpoints(self.root.parent / "checkpoints" / self.owner,
                           capture_min_free_bytes=int(max(0, self.min_free_gb) * 1024**3),
                           write_policy=self._write_policy,
                           **({} if self.checkpoint_exclude_names is None
                              else {'exclude_names': self.checkpoint_exclude_names}))

    def _checkpoint_rows(self, attempt_id: str, *, include_archived: bool = False) -> list[dict]:
        self._checkpoints()
        # A same-attempt separation archives its source without adding it to future restores.
        active = "" if include_archived else " AND NOT (phase='detached' AND COALESCE(target,'')=attempt)"
        return [dict(r) for r in self.store.db.execute(
            "SELECT * FROM workspace_checkpoints WHERE owner=? AND attempt=?" + active + " ORDER BY repo",
            (self.owner, attempt_id))]

    def checkpoints_hold_work(self, attempt_id: str) -> bool:
        """False only when every snapshot of the attempt is proven to hold nothing a fresh lease
        does not give back: a slim delta with no changed, deleted or untracked path, no populated
        submodule, and HEAD equal to or behind the base it was captured on (no commit of its own).
        Such a snapshot of a card that left the lane only pins disk (live 28.11: 5.7k of 7.9k rows,
        mostly reviewers and untouched repositories of multi-repo lanes). Anything unreadable,
        missing or in the full form counts as work."""
        rows = self._checkpoint_rows(attempt_id)
        if not rows:
            return True
        for row in rows:
            repo = self.repos.get(row["repo"])
            if repo is None:
                return True
            try:
                # validated as ``Checkpoints.read`` does, without its IO lock: that lock is held across a whole
                # capture, and a maintenance judgement never waits for one (a missing or invalid manifest is work)
                from .checkpoint import Checkpoints
                manifest = Checkpoints.parse_manifest(Path(row["checkpoint"]))
            except (WorkspaceError, OSError, ValueError, KeyError, TypeError, AttributeError):
                return True
            if not isinstance(manifest, dict) or not isinstance(manifest["fingerprint"].get("tree"), dict):
                return True
            delta = manifest.get("delta")
            if not isinstance(delta, dict) or any(delta.get(k) != [] for k in ("files", "deleted", "dirs")):
                return True
            submodules = manifest.get("submodules", [])
            if not isinstance(submodules, list) or any(not isinstance(e, dict) or e.get("populated") is not False
                                                       for e in submodules):
                return True
            fingerprint = manifest.get("fingerprint")
            head = fingerprint.get("head") if isinstance(fingerprint, dict) else None
            base = manifest.get("base_sha")
            if not isinstance(head, str) or not isinstance(base, str) or not head or not base:
                return True
            if head != base:
                try:
                    own = self.run_git(repo.base, "rev-list", "-n1", head, "--not", base, env=self.env)
                except WorkspaceError:
                    return True
                if own.strip():
                    return True
        return False

    def adopt_checkpoints(self, previous_id: str, attempt_id: str, *,
                          repo_names: dict[str, str | None] | None = None,
                          validate=None, detached_inventory=()) -> list[dict]:
        """Carry immutable snapshots to a new attempt of the same task after ownership returns.

        The old attempt must have finished with every lease durably suspended. Copy journal rows,
        not workspace bytes: normal restore handles slot preference, branch conflicts and replay.
        Mark the source transferred so it no longer reserves slots. A refused first launch may
        retry from the same snapshots; an existing target journal is never reset or replayed here.
        """
        if repo_names and any(name is None for name in repo_names.values()):
            from .checkpoint_handover import adopt_reduced
            return adopt_reduced(self, previous_id, attempt_id, repo_names, validate, detached_inventory)
        self._maintenance_guard(previous_id)
        self._maintenance_guard(attempt_id)
        previous, current = self.store.get(previous_id), self.store.get(attempt_id)
        if (not previous or not current or previous.id == current.id or previous.state != 'completed'
                or current.state not in ('starting', 'ready')
                or previous.agent != self.owner or current.agent != self.owner
                or previous.task_id != current.task_id):
            raise InventoryError('checkpoint handover: previous task owner is not completed')
        original = self._checkpoint_rows(previous_id)
        repo_names = repo_names or {}
        rows = [{**r, 'repo': repo_names.get(r['repo'], r['repo'])} for r in original]
        if (not rows or any(r['phase'] not in ('released', 'transferred') for r in rows)
                or len({r['repo'] for r in rows}) != len(rows)
                or any(r['repo'] not in self.repos for r in rows)
                or sorted(r['source'] for r in rows) != sorted(previous.workspaces)
                or self.leased_to(previous_id)):
            raise InventoryError('checkpoint handover: incomplete source inventory')
        # No replay: the capture proved this snapshot by one, and a scratch replay here held the
        # process-wide checkpoint IO lock for every repository of the card (a returning start waited up
        # to 147 s in its step `task`, 20.11). The stored bytes are checked instead, before anything is
        # transferred or leased: a replay copies the tree and the indexes into its target before it checks
        # the result, and damage found only there cost a held slot per retry. The
        # commits are proven by restore() before it touches the target.
        checkpoints = self._checkpoints()
        for row in rows:
            manifest = checkpoints.read(Path(row['checkpoint']))
            metadata = manifest.get('metadata', {})
            name = metadata.get('repo')
            if (metadata.get('task') != current.task_id
                    or not isinstance(name, str) or repo_names.get(name, name) != row['repo']):
                raise InventoryError('checkpoint handover: snapshot belongs to another task or repository')
            try:
                checkpoints.preflight(Path(row['checkpoint']))
            except WorkspaceError as e:
                # this card's snapshot: the card is held and retried, the lane goes on (runner start path)
                raise InventoryError(f"checkpoint handover: {row['repo']}: {e}") from e
        self.store.db.execute('BEGIN IMMEDIATE')
        try:
            existing = self._checkpoint_rows(attempt_id)
            signature = lambda items: sorted((r['repo'], r['checkpoint'], r['source']) for r in items)
            if existing and signature(existing) != signature(rows):
                raise InventoryError('checkpoint handover: target journal already differs')
            if validate is not None:
                if self.store.db.execute("SELECT 1 FROM maintenance_windows WHERE state='held' "
                                         'AND attempt IN (?,?)', (previous_id, attempt_id)).fetchone():
                    raise MaintenanceHeld('maintenance window held; workspace untouched')
                validate()
            if not existing:
                for row in rows:
                    self.store.db.execute('INSERT INTO workspace_checkpoints VALUES(?,?,?,?,?,?,?)',
                        (self.owner, attempt_id, row['repo'], row['checkpoint'], row['source'], 'released', ''))
                # Recovery validates the journal against the admitted inventory. Persist both
                # together: a crash before restore must not leave an empty new attempt beside it.
                if not self.store.update(current, workspaces=[r['source'] for r in rows]):
                    raise InventoryError('checkpoint handover: target attempt disappeared')
            self.store.db.execute("UPDATE workspace_checkpoints SET phase='transferred' "
                "WHERE owner=? AND attempt=? AND phase='released'", (self.owner, previous_id))
            self.store.db.execute('COMMIT')
        except BaseException:
            self.store.db.execute('ROLLBACK')
            raise
        return self._checkpoint_rows(attempt_id)

    # -- branch ownership ----------------------------------------------------------------
    def _worktree_branches(self, repo: RepoSpec) -> list[tuple[Path, str]]:
        """(path, full branch ref) of every worktree of the base repository that has a branch checked out."""
        out = self.run_git(repo.base, "worktree", "list", "--porcelain", env=self.env)   # fails closed: ownership unknown
        found, path = [], None
        for line in out.splitlines():
            if line.startswith("worktree "):
                path = Path(line[len("worktree "):])
            elif line.startswith("branch ") and path is not None:
                found.append((path, line[len("branch "):].strip()))
        return found

    def _attempt_live(self, attempt_id: str, state: str) -> bool:
        """The attempt holding a slot is still alive. An attempt the store does not know, holding a
        leased slot, counts as live: a checkout is never taken from an owner that cannot be disproved."""
        a = self.store.get(attempt_id) if attempt_id else None
        if a is not None:
            return a.state in OPEN
        return state == "leased"

    def attempt_holds_slot(self, attempt_id: str, path: str = "") -> bool:
        """The live attempt still has a leased or held slot (at ``path`` when given)."""
        q, args = "SELECT state FROM slots WHERE attempt=? AND state IN ('leased','held')", [attempt_id]
        if path:
            q, args = q + " AND path=?", args + [path]
        row = self.store.db.execute(q, args).fetchone()
        return bool(row) and self._attempt_live(attempt_id, row["state"])

    def _settle_branch(self, attempt_id: str, repo: RepoSpec, branch: str, target: Path | None) -> None:
        """Make ``branch`` free to check out for ``attempt_id`` or raise why it is not.

        Held by a slot of a live attempt: BranchInUse (wait, no failure). Held by a runner slot nobody
        lives in: detached when clean, kept held (BranchInUse, not live) when it carries uncommitted
        changes. Held by anything else: logged, git decides as before. Caller holds the base lock."""
        name = branch[len("refs/heads/"):]
        slots = {os.path.realpath(r["path"]): dict(r) for r in self.store.db.execute("SELECT * FROM slots")}
        skip = os.path.realpath(target) if target else None
        for path, ref in self._worktree_branches(repo):
            real = os.path.realpath(path)
            if ref != branch or real == skip:
                continue
            row = slots.get(real)
            if row is None:
                log.warning("%s: branch %s is checked out in %s, which is not a runner slot; "
                            "restore for attempt %s goes on and git may refuse", self.owner, name, path,
                            attempt_id[:8])
                continue
            if row["attempt"] == attempt_id and row["state"] == "leased":
                continue                                  # the attempt's own lease: not a conflict
            slot_name = Path(row["path"]).name
            holder = self.store.get(row["attempt"]) if row["attempt"] else None
            who = holder.task8 if holder else (row["attempt"][:8] or "unknown")
            if row["state"] in ("leased", "held") and self._attempt_live(row["attempt"], row["state"]):
                raise BranchInUse(f"branch {name} in use by #{who} ({slot_name})", branch=name,
                                  holder_attempt=row["attempt"], holder_path=row["path"])
            holder_repo = self.repos.get(row["pool"].split("/", 1)[1], repo)
            reason = self.unsafe_reason(Path(row["path"]), holder_repo)
            if reason:
                if row["state"] != "held":
                    self._set(Path(row["path"]), holder_repo.name, "held", row["attempt"],
                              f"branch {name} checked out: {reason}")
                log.warning("%s: branch %s is checked out in stale slot %s (%s); slot held for inspection",
                            self.owner, name, row["path"], reason)
                raise BranchInUse(f"branch {name} checked out in {slot_name} ({reason}); slot held",
                                  branch=name, holder_path=row["path"], live=False)
            self.run_git(Path(row["path"]), "checkout", "--quiet", "--detach", env=self.env)
            log.info("%s: detached stale slot %s (state %s) to free branch %s for attempt %s",
                     self.owner, row["path"], row["state"], name, attempt_id[:8])

    def _settle_row(self, attempt_id: str, row: dict, checkpoints, manifest: dict | None = None) -> None:
        """Settle the branch one journal row will restore. Caller holds the base lock."""
        if row["phase"] not in ("released", "restoring"):
            return
        try:
            data = manifest if manifest is not None else checkpoints.read(Path(row["checkpoint"]))
            branch = data.get("branch")
        except WorkspaceError:
            return                                        # restore itself reports an unreadable snapshot
        if isinstance(branch, str) and branch.startswith("refs/heads/"):
            self._settle_branch(attempt_id, self.repos[row["repo"]], branch,
                                Path(row["target"]) if row["target"] else None)

    def _settle_branches(self, attempt_id: str, rows: list[dict], checkpoints,
                         pinned_manifests: dict[str, dict]) -> None:
        """Before any lease or replay of any repository: every branch to restore must be free, so a
        multi-repo restore does not stop half way. restore() settles each row again under the lock it
        leases and replays with: nothing can take the branch between that check and the checkout."""
        for row in rows:
            with base_lock(self.repos[row["repo"]].base, write_policy=self._write_policy):
                self._settle_row(attempt_id, row, checkpoints, pinned_manifests.get(row["repo"]))

    def restore(self, attempt_id: str, *, expected_repos: set[str] | None = None,
                pins: dict[str, tuple[str, str]] | None = None) -> tuple[list[str], list[dict]]:
        """Fresh leases; failed replay retains its lease and cannot admit a writer."""
        self._maintenance_guard(attempt_id)
        checkpoints = self._checkpoints()
        paths, manifests = [], []
        rows = self._checkpoint_rows(attempt_id)
        known = {r["repo"] for r in rows}
        leased = {r["pool"].split("/", 1)[1] for r in self.rows()
                  if r["attempt"] == attempt_id and r["state"] == "leased"}
        pins = pins or {}
        if leased - known or set(pins) - known or (expected_repos is not None and known != expected_repos):
            raise WorkspaceError("checkpoint: incomplete repository inventory; leases retained")
        pinned_manifests = {}
        for row in rows:
            if row["repo"] in pins:
                checkpoint, digest = pins[row["repo"]]
                if checkpoint != row["checkpoint"]:
                    raise WorkspaceError("checkpoint: journal differs from the handback admission")
                pinned_manifests[row["repo"]] = checkpoints.read(Path(checkpoint), expected_sha256=digest)
        self._settle_branches(attempt_id, rows, checkpoints, pinned_manifests)
        for row in rows:
            if row["phase"] not in ("released", "restoring", "restored"):
                raise WorkspaceError("checkpoint: suspension incomplete; lease retained")
            repo = self.repos[row["repo"]]
            checkpoint = Path(row["checkpoint"])
            _, digest = pins.get(row["repo"], ("", ""))
            with base_lock(repo.base, write_policy=self._write_policy):
                self._maintenance_guard(attempt_id)
                pinned = checkpoints.read(checkpoint, expected_sha256=digest) if digest else None
                self._settle_row(attempt_id, row, checkpoints, pinned)  # same lock as lease and checkout
                # Restart recovery may already own a target lease, bypassing lease()'s
                # admission guard. Check before changing the journal or replaying bytes.
                # A completed restore is read-only and remains safe to re-enter.
                if row["phase"] != "restored":
                    self._check_disk()
                if row["phase"] == "released":
                    # lease is idempotent across a crash before the journal update.
                    owned = [r for r in self._rows(row["repo"], "leased") if r["attempt"] == attempt_id]
                    target = (Path(owned[0]["path"]) if owned else
                              self.lease(attempt_id, row["repo"], preferred_path=row["source"]))
                    self.store.db.execute("UPDATE workspace_checkpoints SET phase='restoring', target=? "
                        "WHERE owner=? AND attempt=? AND repo=?",
                        (str(target), self.owner, attempt_id, row["repo"]))
                else:
                    target = Path(row["target"])
                owned = self.store.db.execute("SELECT 1 FROM slots WHERE path=? AND attempt=? AND state='leased'",
                                              (str(target), attempt_id)).fetchone()
                if not owned:
                    raise WorkspaceError("checkpoint: restore lease ownership lost")
                if row["phase"] == "restored":
                    # Re-entry after persisting completion must not overwrite later edits.
                    manifest = pinned if pinned is not None else checkpoints.read(checkpoint)
                else:
                    # A target already owned (restart recovery) did not pass lease()'s admission checks.
                    if why := self._admin_reason(target, repo):
                        raise WorkspaceError(f"checkpoint: restore target {target}: {POOL_ADMIN_HOLD_NOTE}: "
                                             f"{why}; lease retained")
                    try:
                        manifest = checkpoints.restore(checkpoint, target, expected_sha256=digest)
                    except RestoreRefused as e:
                        e.target = str(target)
                        raise
                    self.store.db.execute("UPDATE workspace_checkpoints SET phase='restored' "
                        "WHERE owner=? AND attempt=? AND repo=?", (self.owner, attempt_id, row["repo"]))
                paths.append(str(target))
                manifests.append(manifest)
            self.between_repos()                # one restore of a lane's repositories took up to 14 min
        return paths, manifests

    def activate_restore(self, a, paths, marks, *, expect, **changes) -> bool:
        """Publish restored paths, journal and binding updates together."""
        def activate():
            self.store.db.execute("UPDATE workspace_checkpoints SET phase='active' "
                                  "WHERE owner=? AND attempt=? AND phase<>'detached'", (self.owner, a.id))
            return True

        return self.store.update_with_marks(a, marks, expect=expect, validate=activate,
                                            workspaces=paths, **changes)

    def between_repos(self) -> None:
        """The owner's ``between`` hook, between the repositories one start leases or restores and
        outside their locks. Its failure is logged and never fails the lease or the restore."""
        if self.between is None:
            return
        try:
            self.between()
        except Exception as e:                  # noqa: BLE001 - a side pass must not abort a restore
            log.warning("workspace: between-repositories hook failed: %s", e)

    def recheck_held(self, open_attempts: set[str]) -> list[str]:
        """Free held slots that became safe (e.g. their branch was pushed), unless
        their attempt is still open. Returns freed paths."""
        self._assert_admitted()
        freed = []
        rows = [dict(r) for r in self.store.db.execute(
            "SELECT * FROM slots WHERE state='held' AND pool LIKE ?", (f"{self.owner}/%",))]
        for slot in rows:
            if slot["note"] in (POOL_EVICTION_HOLD_NOTE, POOL_INDEX_FLAGS_HOLD_NOTE) \
                    or POOL_ADMIN_HOLD_NOTE in slot["note"]:
                continue
            if slot["attempt"] and slot["attempt"] in open_attempts:
                continue
            repo = self.registered_repo(slot["pool"].split("/", 1)[1])
            if repo is None:
                continue
            with base_lock(repo.base, write_policy=self._write_policy):
                try:
                    self._maintenance_guard(slot["attempt"], slot["path"])
                except WorkspaceError:
                    continue
                try:
                    self._fetch(repo)
                except WorkspaceError:
                    continue
                path = Path(slot["path"])
                if not self.unsafe_reason(path, repo):
                    if not self._claim(slot):         # `free-slot` (another process) or a re-lease won the row
                        continue
                    try:
                        self._save_detached_commits(path, repo, slot["attempt"] or "held")
                        self._free(path, repo)
                        freed.append(slot["path"])
                    except WorkspaceError:
                        continue
                    finally:
                        self._unclaim(slot)           # no-op once the slot is free
        return freed

    def _snapshot_tree(self, path: Path, env: dict[str, str], index: Path) -> str:
        """Tree of the slot's current state (tracked edits, deletions and untracked files not
        ignored), built in a scratch index: the slot's own index and files are not touched."""
        env = {**env, "GIT_INDEX_FILE": str(index)}
        if index.exists():
            index.unlink()
        self.run_git(path, "read-tree", "HEAD", env=env)
        self.run_git(path, "add", "-A", "--", ".", env=env)
        return self.run_git(path, "write-tree", env=env)

    def _archive_dirty(self, path: Path, attempt_id: str) -> str:
        """Commit the slot's uncommitted state onto a ref that is never pushed and return it.

        The commit's parent is the slot's HEAD, so commits ahead of the remote stay reachable too.
        The ref is verified (it resolves to a commit holding the snapshot tree, and the slot did not
        change while it was written) before the caller may discard anything."""
        base_env = dict(self.env if self.env is not None else os.environ)
        name, email = self.identity or ("mesh-runner", "mesh-runner@localhost")
        env = {**base_env, "GIT_AUTHOR_NAME": name, "GIT_AUTHOR_EMAIL": email,
               "GIT_COMMITTER_NAME": name, "GIT_COMMITTER_EMAIL": email}
        gitdir = Path(self.run_git(path, "rev-parse", "--absolute-git-dir", env=self.env))
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        stem = f"{ARCHIVE_REF_PREFIX}/{(attempt_id or 'held')[:8]}-{path.name}-{stamp}"
        with tempfile.TemporaryDirectory(prefix="archive-index-", dir=gitdir) as scratch:
            index = Path(scratch) / "index"
            tree = self._snapshot_tree(path, env, index)
            head = self.run_git(path, "rev-parse", "HEAD", env=self.env)
            commit = self.run_git(path, "commit-tree", tree, "-p", head, "-m",
                         f"mesh-runner archive of uncommitted work\n\nslot: {path.name}\nattempt: {attempt_id}",
                         env=env)
            ref, n = stem, 0
            while self.run_git(path, "rev-parse", "-q", "--verify", ref, check=False, env=self.env):
                n += 1
                ref = f"{stem}-{n}"
            self.run_git(path, "update-ref", ref, commit, "", env=self.env)      # "" = the ref must not exist
            if self.run_git(path, "rev-parse", f"{ref}^{{tree}}", env=self.env) != tree:
                raise WorkspaceError(f"archive ref {ref} does not hold the snapshot")
            if self._snapshot_tree(path, env, index) != tree:
                raise WorkspaceError(f"slot changed while archiving; ref {ref} kept")
        try:
            self.store.event(attempt_id or "held", "slot-archived", f"{path} -> {ref}")
        except sqlite3.Error as e:
            # the verified ref is the real record; a failed bookkeeping row must not strand the slot
            log.warning("%s: worktree %s: archive ref %s is saved but its event was not recorded: %s",
                        self.owner, path, ref, e)
        return ref

    def _archive_candidate(self, path: str, expect_attempt: str | None) -> dict:
        """The slot row if it is held for the dirty-hold reason (and for ``expect_attempt``); else a
        WorkspaceError. Reads the database only, so a refused slot costs no git call and no lock."""
        try:
            row = self.store.db.execute("SELECT * FROM slots WHERE path=?", (path,)).fetchone()
        except sqlite3.Error as e:
            raise WorkspaceError(f"archive failed: {type(e).__name__}: {e}") from None
        if not row:
            raise WorkspaceError("unknown slot")
        row = dict(row)
        if row["state"] != "held" or (expect_attempt is not None and row["attempt"] != expect_attempt):
            raise WorkspaceError("slot is not held for that attempt")
        if row["note"] != DIRTY_HOLD_NOTE:       # allow-list: any other hold reason is not ours to resolve
            raise WorkspaceError(f"still held for another reason: {row['note'] or 'no note'}")
        return row

    def archive_and_free(self, path: str, expect_attempt: str | None = None) -> str:
        """Free a held slot whose only obstacle is uncommitted work, after preserving that work.

        Returns the archive ref ('' when the slot had become clean and was freed as usual).
        Raises WorkspaceError, leaving the slot held, when the slot is not held (or is held for
        another attempt than ``expect_attempt``), has any other obstacle, or saving fails."""
        row = self._archive_candidate(path, expect_attempt)       # database only: no git, no lock
        self._maintenance_guard(row["attempt"], path)
        repo = self.registered_repo(row["pool"].split("/", 1)[1])
        if repo is None:
            raise WorkspaceError("repository not configured")
        with base_lock(repo.base, write_policy=self._write_policy):
            self._maintenance_guard(row["attempt"], path)
            if self._archive_candidate(path, expect_attempt) != row:      # changed while waiting for the lock
                raise WorkspaceError("slot changed before it could be archived")
            if not self._claim(row):
                raise WorkspaceError("slot changed before it could be archived")
            slot = Path(path)
            try:
                reason = self.unsafe_reason(slot, repo)
                if reason and reason != DIRTY_HOLD_NOTE:
                    raise WorkspaceError(f"still unsafe: {reason}")
                ref = ""
                try:
                    if reason:
                        ref = self._archive_dirty(slot, row["attempt"])
                        self.run_git(slot, "reset", "--hard", "--quiet", env=self.env)
                    self._save_detached_commits(slot, repo, row["attempt"] or "held")
                    self._free(slot, repo)
                except (OSError, UnicodeError, sqlite3.Error, subprocess.SubprocessError) as e:
                    # anything before the verified ref leaves the slot untouched; later, the work is saved
                    # and a later recheck frees the (then clean) held slot
                    raise WorkspaceError(f"archive failed: {type(e).__name__}: {e}") from None
            finally:
                self._unclaim(row)               # no-op once the slot is free
        return ref

    def _claim(self, row: dict) -> bool:
        """Compare-and-swap held -> freeing on the row as it was read. Another process (``free-slot``) and
        the Runner share no lock, only this row: whoever loses the swap leaves the slot alone."""
        cur = self.store.db.execute(
            "UPDATE slots SET state='freeing' WHERE path=? AND state='held' AND attempt=? AND updated_at=?",
            (row["path"], row["attempt"], row["updated_at"]))
        return cur.rowcount == 1

    def _unclaim(self, row: dict) -> None:
        self.store.db.execute("UPDATE slots SET state='held' WHERE path=? AND state='freeing' AND attempt=?",
                              (row["path"], row["attempt"]))

    def free_path(self, path: str, archive: bool = False) -> str:
        """Operator command: return a held slot if it is safe; never forces. With ``archive``, a
        slot held only for uncommitted changes is freed after its work is saved on a ref."""
        row = self.store.db.execute("SELECT * FROM slots WHERE path=?", (path,)).fetchone()
        if not row:
            return "unknown slot"
        if dict(row)["state"] != "held":
            # `free-slot` runs in another process, beside the service: the process-local repository lock
            # cannot order it against the Runner, so it never touches a leased slot (a maintenance
            # window's target is always leased) and the state check is one atomic row read.
            return f"still unsafe: slot is not held (state {dict(row)['state']})"
        try:
            self._maintenance_guard(dict(row)["attempt"], path)
        except WorkspaceError as e:
            return f"still unsafe: {e}"
        repo = self.registered_repo(dict(row)["pool"].split("/", 1)[1])
        reason = self.unsafe_reason(Path(path), repo) if repo else "repository not configured"
        if reason == DIRTY_HOLD_NOTE and archive:
            attempt = dict(row)["attempt"]
            found = self.store.db.execute("SELECT task_id FROM attempts WHERE id=?", (attempt,)).fetchone() \
                if attempt else None
            who = f"attempt {attempt[:8] or 'unknown'}, task " + (f"#{found[0][:8]}" if found else "unknown")
            try:
                ref = self.archive_and_free(path, expect_attempt=attempt or None)
            except WorkspaceError as e:
                log.warning("%s: worktree %s (%s) stays held: %s", self.owner, path, who, e)
                return f"still unsafe: {e}"
            log.info("%s: worktree %s returned to the pool (operator --archive): %s, uncommitted work saved as %s",
                     self.owner, path, who, ref or "(nothing to save)")
            return "freed" + (f" (uncommitted work saved as {ref}; never pushed)" if ref else "")
        if reason:
            return f"still unsafe: {reason}"
        with base_lock(repo.base, write_policy=self._write_policy):
            try:
                self._maintenance_guard(dict(row)["attempt"], path)      # a window opened since the precheck
            except MaintenanceHeld as e:
                return f"still unsafe: {e}"
            if not self._claim(dict(row)):
                return "still unsafe: slot changed while it was being freed"
            try:
                saved = self._save_detached_commits(Path(path), repo, dict(row)["attempt"] or "held")
                self._free(Path(path), repo)
            finally:
                self._unclaim(dict(row))         # no-op once the slot is free
        return "freed" + (f" (commits saved as {saved})" if saved else "")

    def held_slots(self, repo_names, limit: int = 3) -> list[str]:
        """``path (note)`` of the held slots of these repositories, at most ``limit`` and a count of the rest:
        what an operator must look at when held slots fill a pool. Database only."""
        rows = [r for name in repo_names for r in self._rows(name, "held")]
        out = [f"{r['path']} ({(r['note'] or 'no note')[:160]})" for r in rows[:limit]]
        if len(rows) > limit:
            out.append(f"{len(rows) - limit} more (see `mesh-runner slots`)")
        return out

    def full(self, repo_name: str) -> bool:
        """No slot to lease: none free and the pool at its maximum. No git, no lock: a cheap
        pre-check before a task is checked out; lease() still decides."""
        return (not self._rows(repo_name, "free")
                and len(self._rows(repo_name)) >= self.repos[repo_name].max_slots)

    def issue(self, attempt_id: str, path: str, *, timeout: float = 600,
              recover_locks: bool = True, metadata_query=None) -> str:
        """The path a session is told to write in for the slot recorded as ``path``.

        Inventory and leases keep the recorded identity. When it is a symlink alias of the real directory
        (a parent such as ``worktrees/<lane>`` pointing at a volume), the harness policy of the lane may
        allow only the physical path, so that one is issued, once the slot is proven to be this attempt's
        own leased worktree. A plain path is returned unchanged only after the same lease check. Raises
        WorkspaceError (fail closed, nothing is modified) for a foreign or stale slot, an unsafe target
        or a changed admin link."""
        self._assert_admitted()
        rows = [r for r in self.rows() if r["path"] == path]
        if len(rows) != 1 or rows[0]["state"] != "leased" or rows[0]["attempt"] != attempt_id:
            raise WorkspaceError(f"issue {path}: slot is not leased to this attempt")
        real = os.path.realpath(path)
        if real == path:
            return path
        # every owner's slots count: the physical target must belong to this one row and nobody else's
        if any(r[0] != path and os.path.realpath(r[0]) == real
               for r in self.store.db.execute("SELECT path FROM slots")):
            raise WorkspaceError(f"issue {path}: physical target {real} is shared with another slot")
        repo = self.repos.get(rows[0]["pool"].split("/", 1)[1])
        if repo is None:
            raise WorkspaceError(f"issue {path}: repository is not configured")
        # The target must be this slot relocated, not another worktree: the same owner/repo/slot tail ...
        tail = lambda p: Path(p).parts[-3:]
        if (not os.path.isdir(real) or tail(real) != tail(path) or real == os.path.realpath(repo.base)):
            raise WorkspaceError(f"issue {path}: unsafe physical target {real}")
        why, admin = self._admin_check(Path(real), repo, timeout=timeout,
                                       recover_locks=recover_locks, metadata_query=metadata_query)
        if why:
            raise WorkspaceError(f"issue {path}: {why}")
        # ... and an admin dir created for it. Legacy worktree add appended a decimal collision
        # counter directly to the slot basename (slot-1 -> slot-11). Only unprefixed legacy ids
        # get that spelling; exact reciprocal ownership was proved above, not inferred from this name.
        slot = re.escape(os.path.basename(path))
        modern = rf"(?:{re.escape(self._owner_tag())}-)?{slot}(?:\.\d+)?"
        legacy = rf"{slot}[1-9][0-9]*"
        if not re.fullmatch(rf"(?:{modern}|{legacy})", os.path.basename(admin)):
            raise WorkspaceError(f"issue {path}: admin dir {admin} was not created for this slot")
        top = os.path.realpath(metadata_query(Path(real), "toplevel") if metadata_query is not None else
                               self.run_git(Path(real), "rev-parse", "--show-toplevel", env=self.env,
                                   timeout=timeout, recover_locks=recover_locks))
        if top != real:
            raise WorkspaceError(f"issue {path}: git toplevel {top} is not {real}")
        return real

    def native_scope(self, attempt_id: str, path: str, *, timeout: float = 600,
                     recover_locks: bool = True, metadata_query=None) -> dict[str, str]:
        """Fresh lease authority for a native client's external OS boundary.

        A checkout's .git file alone is never authority to expose a host directory.
        Resolve the configured repository through the exact live lease, then prove
        reciprocal admin ownership even when ``issue`` did not need to relocate it.
        No lease is changed. Disable ``recover_locks`` to forbid timeout recovery writes.
        A trusted supervisor may supply its own fixed metadata executor; it then
        owns query timeout/environment policy, and no ambient Git helper is used.
        """
        issued = Path(self.issue(attempt_id, path, timeout=timeout, recover_locks=recover_locks,
                                 metadata_query=metadata_query))
        rows = [r for r in self.rows() if r["path"] == path]
        repo = self.repos.get(rows[0]["pool"].split("/", 1)[1])
        if repo is None:
            raise WorkspaceError(f"native scope {path}: repository is not configured")
        why, admin = self._admin_check(issued, repo, timeout=timeout, recover_locks=recover_locks,
                                       metadata_query=metadata_query)
        if why:
            raise WorkspaceError(f"native scope {path}: {why}")
        return {"workspace": os.path.realpath(issued), "git_dir": admin,
                "git_common_dir": self._common_dir(repo, timeout=timeout,
                                                    recover_locks=recover_locks,
                                                    metadata_query=metadata_query)}

    def leased_to(self, attempt_id: str) -> list[str]:
        return [r[0] for r in self.store.db.execute(
            "SELECT path FROM slots WHERE attempt=? AND state IN ('leased','held')", (attempt_id,))]

    def leased_paths(self, attempt_id: str) -> list[str]:
        """Paths this attempt may still issue; held slots remain evidence only."""
        return [r[0] for r in self.store.db.execute(
            "SELECT path FROM slots WHERE attempt=? AND state='leased' ORDER BY path", (attempt_id,))]

    def leased_path(self, attempt_id: str) -> Path | None:
        """The slot ``attempt_id`` holds in the leased state (a held one is no longer its to use)."""
        row = self.store.db.execute(
            "SELECT path FROM slots WHERE attempt=? AND state='leased' ORDER BY path", (attempt_id,)).fetchone()
        return Path(row[0]) if row else None

    def rows(self) -> list[dict]:
        return [dict(r) for r in self.store.db.execute(
            "SELECT * FROM slots WHERE pool LIKE ? ORDER BY path", (f"{self.owner}/%",))]

    # -- helpers -------------------------------------------------------------------------
    fetch_fresh_seconds = FETCH_FRESH_SECONDS

    def _fetch_key(self, repo: RepoSpec) -> tuple:
        return (os.path.realpath(repo.base), repo.remote, tuple(repo.fetch_url_overrides or ()))

    def _fetch_for_lease(self, repo: RepoSpec) -> None:
        """``_fetch`` unless this base was fetched successfully within ``fetch_fresh_seconds`` (under its
        base lock, so the answer holds until the checkout from it)."""
        at = _FETCHED.get(self._fetch_key(repo))
        if at is not None and time.monotonic() - at < self.fetch_fresh_seconds:
            return
        self._fetch(repo)

    def _fetch(self, repo: RepoSpec) -> None:
        self._fetch_remote(repo)
        _FETCHED[self._fetch_key(repo)] = time.monotonic()

    def _fetch_remote(self, repo: RepoSpec) -> None:
        env = self.env
        if repo.fetch_url_overrides:
            env = dict(self.env if self.env is not None else os.environ)
            parent = self.run_git(repo.base, "config", "--get", f"remote.{repo.remote}.url", env=env)
            parent_host, parent_port, parent_path = _route_identity(parent)
            # Git inherits insteadOf into the parent fetch too. A matching
            # child must never make a rule eligible to rewrite that parent.
            if any(parent.startswith(source) for source, _ in repo.fetch_url_overrides):
                raise WorkspaceError("fetch URL override may not rewrite parent remote")
            # insteadOf is a PREFIX. Inspect every initialized descendant's
            # remotes so an external fork with a matching suffix cannot route.
            raw = self.run_git(repo.base, "submodule", "foreach", "--quiet", "--recursive",
                      "git config --get-regexp '^remote\\..*\\.url$' || test $? -eq 1", env=env)
            urls = [line.split(None, 1)[1] for line in raw.splitlines() if len(line.split(None, 1)) == 2]
            routes = []
            for source, target in repo.fetch_url_overrides:
                source_host, _, source_path = _route_identity(source)
                target_host, target_port, target_path = _route_identity(target)
                if (source_host == target_host or target_host != parent_host or target_port != parent_port
                        or target_path != source_path
                        or target_path.rsplit("/", 1)[0] != parent_path.rsplit("/", 1)[0]):
                    raise WorkspaceError("fetch URL override is outside canonical repository namespace")
                if any(url.startswith(source) and url != source for url in urls):
                    raise WorkspaceError("fetch URL override has a prefix collision")
                if source in urls:
                    routes.append((source, target))
            if routes:
                count = env.get("GIT_CONFIG_COUNT", "0")
                if not re.fullmatch(r"[0-9]{1,3}", count) or int(count) + len(routes) > 128:
                    raise WorkspaceError("cannot append fetch URL overrides to Git environment")
                n = int(count)
                for source, target in routes:
                    env[f"GIT_CONFIG_KEY_{n}"] = f"url.{target}.insteadOf"
                    env[f"GIT_CONFIG_VALUE_{n}"] = source
                    n += 1
                env["GIT_CONFIG_COUNT"] = str(n)
        self.run_git(repo.base, "fetch", repo.remote, "--prune", "--quiet", env=env)

    # Archive writes are bound to directory fds opened under the verified volume: once the destination
    # fd is open, every mkdir/create/verify is relative to it, so a lost or substituted mount can only
    # make an operation fail, never resolve the path again through the internal disk.
    _DIR = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    _archive_hook = None            # test seam: called once the destination fd is open
    _verified_hook = None           # test seam: called after all copies verified, before quarantine
    _pre_rename_hook = None         # test seam: called after the last read-back, before each rename
    _dest_name = ""
    _dest_parent = -1
    _moved_any = False              # a source entry has been renamed into the quarantine: the archive is now the only copy
    _mount_ident = None             # (mount path, its (dev, ino), archive root path, its (dev, ino)) of the open dest

    def _open_archive_dest(self, slot_name: str) -> tuple[int, int | None]:
        """Open (creating) the unique archive directory of this run; return (fd, required device or None)."""
        flags, want = self._DIR, None
        self._mount_ident = None
        if self.archive_root is None or self.archive_require_mount is None:
            base = (self.root.parent.parent / "slot-archive" / self.owner if self.archive_root is None
                    else self.archive_root / self.owner)
            base.mkdir(parents=True, exist_ok=True)
            cur = os.open(base, flags)
        else:
            mount = self.archive_require_mount
            mfd = os.open(mount, flags)                  # fails when the volume path is not there
            try:
                st, up = os.fstat(mfd), os.stat("..", dir_fd=mfd)
                if st.st_dev == up.st_dev:
                    raise WorkspaceError(f"archive volume {mount} is not mounted")
                if st.st_dev == os.stat(self.root.parent.parent).st_dev:
                    raise WorkspaceError(f"archive volume {mount} is on the same device as the runner state dir")
                want = st.st_dev
                real_mount = Path(os.path.realpath(mount))      # names only: every step below is fd-relative
                real_root = Path(os.path.realpath(self.archive_root))
                if real_mount != real_root and real_mount not in real_root.parents:
                    raise WorkspaceError(f"archive root {self.archive_root} resolves outside volume {mount}")
                cur = mfd
                steps = [(p, False) for p in real_root.relative_to(real_mount).parts] + [(self.owner, True)]
                mid = (st.st_dev, st.st_ino)
                rid = mid
                for part, create in steps:
                    if create:                               # the owner step: cur is the archive root fd
                        rst = os.fstat(cur)
                        rid = (rst.st_dev, rst.st_ino)
                    nxt = self._open_child(cur, part, want, create=create)
                    if cur != mfd:
                        os.close(cur)
                    cur = nxt
            except BaseException:
                os.close(mfd)
                raise
            if cur != mfd:
                os.close(mfd)
            self._mount_ident = (mount, mid, real_root, rid)
        try:
            stamp = iso()[:19].replace(":", "")
            n = 0
            while True:                                  # never reuse an archive dir: no overwrite
                name = f"{stamp}-{slot_name}" + (f"-{n}" if n else "")
                try:
                    os.mkdir(name, 0o700, dir_fd=cur)
                    break
                except FileExistsError:
                    n += 1
            dest = self._open_child(cur, name, want)
            self._dest_name = name
        except BaseException:
            os.close(cur)
            raise
        self._dest_parent = cur                  # stays open: the entry's liveness is checked against it
        return dest, want

    def _mount_same(self) -> bool:
        """The configured mount and archive root still name the volume and directories whose fds we hold:
        still a mount point (device differs from its parent), same (dev, ino). Unmounted, replaced or any
        check error => False (the caller holds the slot)."""
        mount, mid, root, rid = self._mount_ident
        try:
            m, up = os.stat(mount), os.stat(Path(mount).parent)
            r = os.stat(root)
        except OSError:
            return False
        return ((m.st_dev, m.st_ino) == mid and m.st_dev != up.st_dev and (r.st_dev, r.st_ino) == rid
                and Path(os.path.realpath(root)) == Path(root))

    @staticmethod
    def _open_child(parent: int, name: str, want: int | None, create: bool = False) -> int:
        if create:
            try:
                os.mkdir(name, 0o700, dir_fd=parent)
            except FileExistsError:
                pass
        try:
            fd = os.open(name, WorkspacePool._DIR, dir_fd=parent)
        except FileNotFoundError:
            raise WorkspaceError(f"archive directory {name} does not exist on the required volume") from None
        if want is not None and os.fstat(fd).st_dev != want:
            os.close(fd)
            raise WorkspaceError(f"archive directory {name} is not on the required volume")
        return fd

    def _ensure_dirs(self, fd: int, parts: tuple, want: int | None) -> int:
        """Return a new fd for fd/parts..., creating each level relative to the open parent."""
        if any(p in ("", ".", "..") or "/" in p for p in parts):
            raise WorkspaceError(f"unsafe path component in {parts!r}")
        cur = os.dup(fd)
        try:
            for part in parts:
                nxt = self._open_child(cur, part, want, create=True)
                os.close(cur)
                cur = nxt
        except BaseException:
            os.close(cur)
            raise
        return cur

    def _copy_entry(self, src: str, dfd: int, name: str, want: int | None) -> None:
        st = os.lstat(src)
        if stat.S_ISLNK(st.st_mode):
            os.symlink(os.readlink(src), name, dir_fd=dfd)
        elif stat.S_ISDIR(st.st_mode):
            sub = self._ensure_dirs(dfd, (name,), want)
            try:
                for entry in os.scandir(src):
                    self._copy_entry(entry.path, sub, entry.name, want)
                os.fchmod(sub, stat.S_IMODE(st.st_mode))
            finally:
                os.close(sub)
        elif stat.S_ISREG(st.st_mode):
            _copy_file_fd(src, dfd, name)
        else:
            raise WorkspaceError(f"cannot archive special file {src}")

    def _verify_entry(self, src: str, dfd: int, name: str) -> None:
        """The archived copy, read back through the open fd, must equal the source before the source goes."""
        st = os.lstat(src)
        if stat.S_ISLNK(st.st_mode):
            if os.readlink(src) != os.readlink(name, dir_fd=dfd):
                raise WorkspaceError(f"archived symlink differs: {name}")
        elif stat.S_ISDIR(st.st_mode):
            sub = os.open(name, self._DIR, dir_fd=dfd)
            try:
                have = {e.name for e in os.scandir(sub)}
                if {e.name for e in os.scandir(src)} != have:
                    raise WorkspaceError(f"archived directory differs: {name}")
                for entry in os.scandir(src):
                    self._verify_entry(entry.path, sub, entry.name)
            finally:
                os.close(sub)
        else:
            with open(src, "rb") as a:
                cfd = os.open(name, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), dir_fd=dfd)
                with os.fdopen(cfd, "rb") as b:
                    while True:
                        progress.beat()
                        x, y = a.read(1 << 20), b.read(1 << 20)
                        if x != y:
                            raise WorkspaceError(f"archived file differs: {name}")
                        if not x:
                            break

    def _quarantine(self, path: Path, srcs: list, dest: int, want: int | None) -> None:
        """Replace destruction of the archived sources by an atomic rename of each entry into a unique
        quarantine directory next to the REAL slot directory (same device as the slot, never through an
        internal logical pool path). Nothing is deleted here: on any error the data is in the slot or in
        the quarantine and the caller holds the slot. A manifest (types, checksums, archive reference) is
        committed first and finished last; `quarantine_restore` puts entries back. The runner never
        purges a quarantine."""
        real = Path(os.path.realpath(path))
        sfd, pfd = os.open(real, self._DIR), os.open(real.parent, self._DIR)
        try:
            slot_dev = os.fstat(sfd).st_dev
            qfd = self._open_child(pfd, f".quarantine-{real.name}", slot_dev, create=True)
            try:
                stamp, n = iso()[:19].replace(":", ""), 0
                while True:
                    name = f"{stamp}-{n}"
                    try:
                        os.mkdir(name, 0o700, dir_fd=qfd)
                        break
                    except FileExistsError:
                        n += 1
                run = self._open_child(qfd, name, slot_dev)
                moved = []
                try:
                    os.fsync(qfd)                   # the run directory entry (and the quarantine dir) must outlive a crash
                    os.fsync(pfd)
                    row = self.store.db.execute("SELECT attempt FROM slots WHERE path=?", (str(path),)).fetchone()
                    doc = {"state": "renaming", "slot": real.name, "owner": self.owner,
                           "attempt": (row["attempt"] if row else "") or "",
                           "archive": {"root": str(self.archive_root or "slot-archive"), "dir": self._dest_name},
                           "entries": [{"path": list(rel), "digest": _entry_digest(str(src))} for src, rel in srcs]}
                    self._write_manifest(run, doc)
                    def alive() -> bool:
                        """The archive directory we hold is still the entry its parent (held open) names: not
                        removed, replaced or swapped for a symlink. An unlinked directory keeps its fd, and on some
                        systems a nonzero link count, so the entry is looked up."""
                        st = os.fstat(dest)
                        if st.st_nlink == 0 or (want is not None and st.st_dev != want):
                            return False
                        if self._mount_ident is not None and not self._mount_same():
                            return False
                        try:
                            now = os.stat(self._dest_name, dir_fd=self._dest_parent, follow_symlinks=False)
                        except OSError:
                            return False
                        return stat.S_ISDIR(now.st_mode) and (now.st_dev, now.st_ino) == (st.st_dev, st.st_ino)
                    for src, rel in srcs:
                        parent = self._ensure_dirs(dest, rel[:-1], want)
                        try:
                            self._verify_entry(str(src), parent, rel[-1])      # archive still there, equal
                            if not alive():
                                raise WorkspaceError("archive destination was removed")
                        finally:
                            os.close(parent)
                        if self._pre_rename_hook:
                            self._pre_rename_hook()
                        if not alive():                                        # lost after the last read-back
                            raise WorkspaceError("archive destination was removed")
                        sparent, qparent = self._walk(sfd, rel[:-1]), self._ensure_dirs(run, rel[:-1], slot_dev)
                        try:
                            os.rename(rel[-1], rel[-1], src_dir_fd=sparent, dst_dir_fd=qparent)
                            moved.append(rel)
                            self._moved_any = True
                            os.fsync(sparent)       # both directory entries of the rename are durable
                            os.fsync(qparent)       # before the next entry and before 'complete'
                        finally:
                            os.close(sparent)
                            os.close(qparent)
                    for _r, _d, _f, dfd in os.fwalk(".", dir_fd=run):    # every directory created inside the run
                        progress.beat()
                        os.fsync(dfd)
                    if not alive():
                        # the archive vanished after the renames: never free the slot on a missing archive,
                        # put every entry back (no replace) and hold
                        for rel in reversed(moved):
                            sparent, qparent = self._ensure_dirs(sfd, rel[:-1], None), self._walk(run, rel[:-1])
                            try:
                                _rename_noreplace(qparent, rel[-1], sparent, rel[-1])
                                os.fsync(sparent)
                            finally:
                                os.close(sparent)
                                os.close(qparent)
                        self._write_manifest(run, {**doc, "state": "restored"})
                        raise WorkspaceError("archive destination was removed; sources returned to the slot")
                    self._write_manifest(run, {**doc, "state": "complete"})
                except BaseException:
                    if not moved:                   # nothing left the slot: the run is an empty shell with a manifest
                        self._discard_dir(qfd, name, run)
                    raise
                finally:
                    os.close(run)
            finally:
                os.close(qfd)
        finally:
            os.close(sfd)
            os.close(pfd)

    def _walk(self, fd: int, parts: tuple) -> int:
        """fd of fd/parts... without creating anything (the entries exist in the slot)."""
        if any(p in ("", ".", "..") or "/" in p for p in parts):
            raise WorkspaceError(f"unsafe path component in {parts!r}")
        cur = os.dup(fd)
        try:
            for part in parts:
                nxt = os.open(part, self._DIR, dir_fd=cur)
                os.close(cur)
                cur = nxt
        except BaseException:
            os.close(cur)
            raise
        return cur

    @staticmethod
    def _write_manifest(run: int, doc: dict) -> None:
        """Crash-consistent: write a temp file, fsync it, rename over manifest.json, fsync the directory."""
        nofollow = getattr(os, "O_NOFOLLOW", 0)
        fd = os.open("manifest.json.tmp", os.O_WRONLY | os.O_CREAT | os.O_TRUNC | nofollow, 0o600, dir_fd=run)
        try:
            view = memoryview(json.dumps(doc, sort_keys=True).encode())
            while view:                                  # os.write may be short: finish or fail
                view = view[os.write(fd, view):]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.rename("manifest.json.tmp", "manifest.json", src_dir_fd=run, dst_dir_fd=run)
        os.fsync(run)

    def _quarantine_runs(self, path: Path):
        """(run dir, manifest) of every quarantine run of this slot, oldest first."""
        real = Path(os.path.realpath(path))
        qdir = real.parent / f".quarantine-{real.name}"
        if not qdir.is_dir() or qdir.is_symlink():
            return
        for run in sorted(qdir.iterdir()):
            try:
                doc = json.loads((run / "manifest.json").read_text())
            except (OSError, ValueError):
                doc = None
            ok = _manifest_ok(doc)
            yield run, (doc if ok else None)          # a manifest of the wrong shape is as unreadable as broken JSON

    def _reconcile_quarantine(self, path: Path) -> None:
        """Recovery receipt: a run left in 'renaming' is accounted for entry by entry (moved to the
        quarantine, or still in the slot to be archived by this run). An entry found in neither place,
        or an unreadable manifest, holds the slot."""
        real = Path(os.path.realpath(path))
        for run, doc in self._quarantine_runs(path):
            if doc is None:
                raise WorkspaceError(f"quarantine {run} has no readable manifest")
            if doc.get("state") != "renaming":
                continue
            for entry in doc["entries"]:
                rel = _safe_rel(entry.get("path"))
                if not (os.path.lexists(run / rel) or os.path.lexists(real / rel)):
                    raise WorkspaceError(f"quarantine {run}: entry {rel} is neither in the slot nor quarantined")
            rfd = os.open(run, self._DIR)
            try:
                self._write_manifest(rfd, {**doc, "state": "recovered"})
            finally:
                os.close(rfd)

    def _known_slot(self, path: Path | str) -> Path:
        """Operator-supplied slot path: no '..', and it must be a slot of this pool (exact registered path)."""
        p = Path(path)
        if not p.is_absolute() or ".." in p.parts:
            raise WorkspaceError(f"slot path must be absolute without '..': {path}")
        row = self.store.db.execute("SELECT path FROM slots WHERE path=? AND pool LIKE ?",
                                    (str(p), f"{self.owner}/%")).fetchone()
        if row is None:
            raise WorkspaceError(f"not a slot of this pool: {path}")
        return p

    def quarantine_inventory(self, path: Path | str, verify: bool = False) -> list[dict]:
        """List the quarantine runs of a slot: state, archive reference, where each entry is now
        ('quarantine' / 'slot' / 'missing'), and with verify=True whether its checksums still match."""
        path = self._known_slot(path)
        real, out = Path(os.path.realpath(path)), []
        for run, doc in self._quarantine_runs(path):
            if doc is None:
                out.append({"run": str(run), "state": "unreadable", "entries": []})
                continue
            entries = []
            for entry in doc["entries"]:
                rel = _safe_rel(entry.get("path"))
                where = "quarantine" if os.path.lexists(run / rel) else "slot" if os.path.lexists(real / rel) else "missing"
                item = {"path": str(rel), "where": where}
                if verify and where == "quarantine":
                    item["intact"] = _entry_digest(str(run / rel)) == entry["digest"]
                entries.append(item)
            out.append({"run": str(run), "state": doc["state"], "attempt": doc.get("attempt", ""),
                        "archive": doc.get("archive"), "entries": entries})
        return out

    def quarantine_restore(self, path: Path | str, run_name: str) -> list[str]:
        """Move a run's entries back to their original place in the slot (atomic same-device rename).
        Every entry is checksum-verified first; an occupied target or a mismatch refuses the whole run.
        Only a held or free slot is touched, and only while this process owns it through a row
        compare-and-swap (the same row `free-slot` and the Runner use): a leased slot has an agent writing."""
        self._assert_admitted()
        path = self._known_slot(path)
        row = self.store.db.execute("SELECT * FROM slots WHERE path=?", (str(path),)).fetchone()
        row = dict(row) if row else {}
        if row.get("state") not in ("held", "free"):
            raise WorkspaceError(f"cannot restore into {path}: slot is {row.get('state', 'unknown')}, not held or free")
        if row["state"] == "held":
            self._maintenance_guard(row["attempt"], str(path))
        cur = self.store.db.execute(
            "UPDATE slots SET state='freeing' WHERE path=? AND state=? AND attempt=? AND updated_at=?",
            (str(path), row["state"], row["attempt"], row["updated_at"]))
        if cur.rowcount != 1:
            raise WorkspaceError(f"cannot restore into {path}: the slot changed state")
        try:
            return self._restore_run(path, run_name)
        finally:                                     # back to what it was; no-op if nothing else touched it
            self.store.db.execute("UPDATE slots SET state=? WHERE path=? AND state='freeing' AND attempt=?",
                                  (row["state"], str(path), row["attempt"]))

    def _restore_run(self, path: Path, run_name: str) -> list[str]:
        real = Path(os.path.realpath(path))
        for run, doc in self._quarantine_runs(path):
            if run.name != run_name:
                continue
            if doc is None:
                raise WorkspaceError(f"quarantine {run} has no readable manifest")
            entries = [(e, _safe_rel(e.get("path"))) for e in doc["entries"]]   # validate before touching anything
            todo = [(e, rel) for e, rel in entries if os.path.lexists(run / rel)]
            for e, rel in entries:                     # an entry not quarantined must already be intact in the slot
                if (e, rel) not in todo and (not os.path.lexists(real / rel)
                                              or _entry_digest(str(real / rel)) != e["digest"]):
                    raise WorkspaceError(f"cannot restore {rel}: missing from the quarantine and not intact in the slot")
            for e, rel in todo:
                if _entry_digest(str(run / rel)) != e["digest"]:
                    raise WorkspaceError(f"quarantined {rel} does not match its manifest checksum")
                if os.path.lexists(real / rel):
                    raise WorkspaceError(f"cannot restore {rel}: the slot already has it")
            sfd, rfd = os.open(real, self._DIR), os.open(run, self._DIR)
            restored = []
            try:
                for e, rel in todo:
                    sparent, qparent = self._ensure_dirs(sfd, rel.parts[:-1], None), self._walk(rfd, rel.parts[:-1])
                    try:
                        _rename_noreplace(qparent, rel.name, sparent, rel.name)
                    except FileExistsError:
                        raise WorkspaceError(f"cannot restore {rel}: the slot already has it") from None
                    finally:
                        os.close(sparent)
                        os.close(qparent)
                    restored.append(str(rel))
                self._write_manifest(rfd, {**doc, "state": "restored"})
            finally:
                os.close(sfd)
                os.close(rfd)
            return restored
        raise WorkspaceError(f"no quarantine run {run_name} for {path}")

    def _archive_untracked(self, path: Path) -> None:
        """Move untracked, non-ignored files out of a slot before it is returned; nothing is deleted
        until every archived copy has been read back equal. Any failure is a WorkspaceError, so the
        caller holds the slot instead of crashing."""
        env = {**(self.env if self.env is not None else os.environ), "GIT_TERMINAL_PROMPT": "0"}
        dest = -1
        done = False
        self._moved_any = False
        try:
            res = progress.run(["git", "-C", str(path), "ls-files", "--others", "--exclude-standard",
                                "-z", "--directory"], timeout=600, env=env)
            if res.returncode != 0:
                raise WorkspaceError(f"ls-files in {path}: {res.stderr.decode(errors='replace').strip()[:200]}")
            names = [os.fsdecode(n) for n in res.stdout.split(b"\0") if n]    # raw: no strip of odd names
            self._reconcile_quarantine(path)
            if not names:
                return
            dest, want = self._open_archive_dest(path.name)
            if self._archive_hook:
                self._archive_hook()
            srcs = []
            for name in names:                         # copy everything first; sources stay until verified
                rel = Path(name.rstrip("/")).parts
                parent = self._ensure_dirs(dest, rel[:-1], want)
                try:
                    self._copy_entry(str(path / name.rstrip("/")), parent, rel[-1], want)
                    srcs.append((path / name.rstrip("/"), rel))
                finally:
                    os.close(parent)
            for src, rel in srcs:
                parent = self._ensure_dirs(dest, rel[:-1], want)
                try:
                    self._verify_entry(str(src), parent, rel[-1])
                finally:
                    os.close(parent)
            if self._verified_hook:
                self._verified_hook()
            self._quarantine(path, srcs, dest, want)
            done = True
        except (OSError, subprocess.SubprocessError) as e:
            raise WorkspaceError(f"archive untracked in {path}: {e}") from None
        finally:
            if not done and dest >= 0 and not self._moved_any:
                self._discard_archive_dest(dest)
            if dest >= 0:
                os.close(dest)
            if self._dest_parent >= 0:
                os.close(self._dest_parent)
                self._dest_parent = -1

    def _discard_archive_dest(self, dest: int) -> None:
        """A failed run removes the archive directory it created itself, so a held slot retried by every
        sweep does not leave one full copy per retry. Only called while no source entry has left the slot
        (the sources are intact, the copy is redundant). Everything is relative to the held fds; the entry
        is removed only if its parent still names the directory we created. Best effort: an error leaves
        the directory in place (a duplicate, never a loss)."""
        try:
            st = os.fstat(dest)
            now = os.stat(self._dest_name, dir_fd=self._dest_parent, follow_symlinks=False)
            if (now.st_dev, now.st_ino) != (st.st_dev, st.st_ino) or not stat.S_ISDIR(now.st_mode):
                return
            os.fchmod(dest, 0o700)
            for _r, dirs, files, dfd in os.fwalk(".", dir_fd=dest, topdown=False):
                progress.beat()
                os.fchmod(dfd, 0o700)                # copied directories keep the source mode (e.g. 0555)
                for f in files:
                    os.unlink(f, dir_fd=dfd)
                for d in dirs:
                    try:
                        os.rmdir(d, dir_fd=dfd)
                    except FileNotFoundError:
                        pass
                    except OSError:                  # a symlink to a directory is listed in dirs by fwalk
                        os.unlink(d, dir_fd=dfd)
            if self._same_entry(self._dest_parent, self._dest_name, dest):   # recheck after the walk
                os.rmdir(self._dest_name, dir_fd=self._dest_parent)
        except OSError:
            pass

    @staticmethod
    def _discard_dir(parent: int, name: str, fd: int) -> None:
        """Remove directory `name` of `parent` (open as `fd`) with its contents, fd-relative, only if the
        entry still is that directory. Best effort: an error leaves it in place."""
        try:
            st = os.fstat(fd)
            now = os.stat(name, dir_fd=parent, follow_symlinks=False)
            if (now.st_dev, now.st_ino) != (st.st_dev, st.st_ino) or not stat.S_ISDIR(now.st_mode):
                return
            for _r, dirs, files, dfd in os.fwalk(".", dir_fd=fd, topdown=False):
                progress.beat()
                for f in files:
                    os.unlink(f, dir_fd=dfd)
                for d in dirs:
                    try:
                        os.rmdir(d, dir_fd=dfd)
                    except OSError:
                        os.unlink(d, dir_fd=dfd)
            if WorkspacePool._same_entry(parent, name, fd):          # recheck after the walk
                os.rmdir(name, dir_fd=parent)
        except OSError:
            pass

    @staticmethod
    def _same_entry(parent: int, name: str, fd: int) -> bool:
        """`name` in `parent` still is the directory open as `fd` (rmdir only ever removes an empty one)."""
        st, now = os.fstat(fd), os.stat(name, dir_fd=parent, follow_symlinks=False)
        return stat.S_ISDIR(now.st_mode) and (now.st_dev, now.st_ino) == (st.st_dev, st.st_ino)

    def _forget_restore(self, path: Path) -> None:
        """Drop the restore marker of a slot going back to the pool. Kept, it outlives the content it
        describes: the next restore of the same snapshot into this (now reset) slot was refused as
        "newer work" forever, and every such start paused the whole lane (live)."""
        marker = Path(self.run_git(path, "rev-parse", "--git-path", RESTORE_MARKER, env=self.env))
        marker = marker if marker.is_absolute() else path / marker
        marker.unlink(missing_ok=True)

    def _free(self, path: Path, repo: RepoSpec) -> None:
        self._archive_untracked(path)
        # Detach at the remote tip: frees any branch and pins no old commit.
        self.run_git(path, "checkout", "--quiet", "--detach", f"{repo.remote}/{repo.branch}", env=self.env)
        self._forget_restore(path)
        self._set(path, repo.name, "free")

    def _new_path(self, repo: RepoSpec, avoid=()) -> Path:
        base = self.root / repo.name
        base.mkdir(parents=True, exist_ok=True)
        taken = {Path(s["path"]).name for s in self._rows(repo.name)}
        taken |= {Path(p).name for p in avoid if Path(p).parent == base}
        n = 1
        while f"slot-{n}" in taken or (base / f"slot-{n}").exists():
            n += 1
        return base / f"slot-{n}"

    def _enable_worktree_config(self, path: Path) -> None:
        """Enable per-worktree config without changing existing worktrees' meaning.

        With the extension off, Git treats shared core.bare/core.worktree as
        main-only settings. Enabling it removes that exception. Move those keys
        to the main config.worktree before atomically publishing the extension.
        The caller holds base_lock; config.lock also excludes external Git writers.
        """
        common = Path(self.run_git(path, "rev-parse", "--path-format=absolute", "--git-common-dir", env=self.env))
        config, pending = common / "config", common / "config.lock"
        try:
            fd = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            raise WorkspaceError("worktree config: shared config lock already exists") from None
        published = False
        try:
            with os.fdopen(fd, "wb") as out:
                original = config.read_bytes()
                out.write(original)
            for key in ("core.bare", "core.worktree"):
                value = self.run_git(path, "config", "--file", str(config), "--get", key, check=False, env=self.env)
                if key == "core.bare":
                    value = self.run_git(path, "config", "--file", str(config), "--type=bool", "--get", key,
                                check=False, env=self.env)
                    if value != "true":
                        continue
                elif not value:
                    continue
                self.run_git(path, "config", "--file", str(common / "config.worktree"), key, value, env=self.env)
                self.run_git(path, "config", "--file", str(pending), "--unset-all", key, env=self.env)
            self.run_git(path, "config", "--file", str(pending), "extensions.worktreeConfig", "true", env=self.env)
            if config.read_bytes() != original:
                raise WorkspaceError("worktree config: shared config changed during migration")
            pending.chmod(stat.S_IMODE(config.stat().st_mode))
            os.replace(pending, config)
            published = True
        finally:
            if not published:
                pending.unlink(missing_ok=True)

    def _configure(self, path: Path) -> None:
        enabled = self.run_git(path, "config", "--type=bool", "--get", "extensions.worktreeConfig",
                      check=False, env=self.env) == "true"
        if not enabled:
            if not self.identity:
                return
            self._enable_worktree_config(path)
        # Legacy bases may already have the extension and shared core.bare=true.
        # Repair only this owned slot; the shared base and other slots stay untouched.
        self.run_git(path, "config", "--worktree", "core.bare", "false", env=self.env)
        if not self.identity:
            return
        self.run_git(path, "config", "--worktree", "user.name", self.identity[0], env=self.env)
        self.run_git(path, "config", "--worktree", "user.email", self.identity[1], env=self.env)
