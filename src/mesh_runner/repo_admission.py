"""Add configured repositories to an existing attempt.

The CLI only reads the fresh config and publishes a bounded one-shot request;
the owning Runner tick is the single writer. The request pins the exact
RepoSpec the operator reviewed, so a config edited after submission is refused.
"""
from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import subprocess
import time
import uuid
from contextlib import closing
from pathlib import Path

from . import workspace_requests as spool_io
from . import repo_access
from .adapters.base import group_alive
from .store import Attempt, Store
from .workspace import RepoSpec, WorkspaceError, WorkspacePool

log = logging.getLogger("mesh_runner")

SPOOL = 'repo-admission'
FIELDS = {'version', 'request_id', 'agent', 'task', 'attempt', 'generation', 'created', 'expires',
          'repo', 'spec'}


def configured_spec(cfg, agent, name: str) -> RepoSpec | None:
    """Pin the same source as the lane, without changing the registry or calling Mesh.

    Only a never-migrated lane uses legacy repos. An explicit cached permission, including
    deny-all, selects the allowed host inventory. The tick revalidates the live permission.
    An unreadable registry must not silently reopen legacy access.
    """
    path = cfg.state_dir / 'runner.sqlite'
    access = None
    if path.exists():
        try:
            with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as db:
                row = db.execute('SELECT value FROM marks WHERE agent=? AND task_id=? AND key=?',
                                 (agent.name, repo_access.STORE_TASK, repo_access.STORE_KEY)).fetchone()
            if row and row[0]:
                access = repo_access.parse(json.loads(row[0]))
        except (sqlite3.Error, ValueError, TypeError) as exc:
            raise ValueError('repository access registry unreadable') from exc
    specs = (agent.repos if access is None else
             [s for s in cfg.host_repositories if access.allows(s.project or None)])
    return next((s for s in specs if s.name == name), None)


def spec_digest(repo: RepoSpec) -> str:
    raw = json.dumps([repo.name, str(repo.base), repo.remote, repo.branch, repo.max_slots,
                      [list(x) for x in repo.fetch_url_overrides]], separators=(',', ':')).encode()
    return hashlib.sha256(raw).hexdigest()


def validate(r: dict, agent: str) -> None:
    if set(r) != FIELDS or type(r['version']) is not int or r['version'] != 1 or r['agent'] != agent:
        raise ValueError('request schema mismatch')
    for key in ('request_id', 'task', 'attempt'):
        if not isinstance(r[key], str) or str(uuid.UUID(r[key])) != r[key]:
            raise ValueError('invalid request identity')
    for key in ('generation', 'spec'):
        if not isinstance(r[key], str) or len(r[key]) != 64:
            raise ValueError('invalid digest')
        int(r[key], 16)
    if not isinstance(r['repo'], str) or not r['repo'] or len(r['repo']) > 128:
        raise ValueError('invalid repo')
    if any(type(r[k]) is not int for k in ('created', 'expires')):
        raise ValueError('invalid deadline')
    if not 0 < r['expires'] - r['created'] <= spool_io.MAX_TTL:
        raise ValueError('invalid deadline')


def submit(state: Path, agent: str, task: str, attempt: str, token: str, request_id: str,
           repo: RepoSpec, ttl: int) -> dict:
    moment = int(time.time())
    r = dict(version=1, request_id=request_id, agent=agent, task=task, attempt=attempt,
             generation=token, created=moment, expires=moment + ttl, repo=repo.name,
             spec=spec_digest(repo))
    validate(r, agent)
    root = spool_io.directory(state, agent, SPOOL)
    path = root / (request_id + '.request.json')
    if path.exists():
        old = spool_io._read(path)
        validate(old, agent)
        if any(old[k] != r[k] for k in ('agent', 'task', 'attempt', 'generation', 'repo', 'spec')):
            raise ValueError('request id already bound to another identity')
        r = old
    else:
        if root.exists():
            names = [e.name for e in root.iterdir()]
            if sum(n.endswith('.request.json') for n in names) >= spool_io.MAX_REQUESTS:
                raise ValueError('request directory full; archive receipts before retry')
        if not spool_io._publish(path, r):
            return submit(state, agent, task, attempt, token, request_id, repo, ttl)
    receipt = root / (request_id + '.receipt.json')
    return {'request': r, 'receipt': spool_io._read(receipt) if receipt.exists() else None}


def consume(state: Path, agent: str, handler) -> None:
    spool_io.consume(state, agent, handler, SPOOL, validate)


def workspace_plan(repos: list[RepoSpec], targets: set[str] | None, preserve: set[str]) -> list[RepoSpec]:
    if targets is None:
        return repos
    needed = targets | preserve
    return [repo for repo in repos if repo.name in needed]


def journal_unsafe(pool: WorkspacePool, store: Store, a: Attempt, repo: str | set[str]) -> bool:
    """True unless the attempt has no checkpoint journal, or only the restored ``active`` one.

    An ordinary suspend -> restore -> resume leaves one ``active`` row per repository whose
    target is the live lease. That journal is verified and read-only until the next suspend,
    which replaces it and journals any added repo afresh. Until then, a lease outside the
    checkpoint journal must match an already committed admission for this attempt, or be
    among the requested repositories whose leases the caller will verify."""
    adding = {repo} if isinstance(repo, str) else set(repo)
    rows = pool._checkpoint_rows(a.id)
    if not rows:
        return False
    names = [r['repo'] for r in rows]
    if len(set(names)) != len(names) or adding & set(names):
        return True
    leased = {r['path']: r['pool'].split('/', 1)[1] for r in pool.rows()
              if r['attempt'] == a.id and r['state'] == 'leased'}
    for r in rows:
        if (r['phase'] != 'active' or r['target'] not in a.workspaces
                or leased.get(r['target']) != r['repo']):
            return True
    for path, name in leased.items():
        if name in adding or name in names:
            continue
        saved = store.mark(a.agent, a.task_id, f"repo_admission:{a.id}:{name}")
        try:
            admitted = json.loads(saved[0]) if saved and saved[0] else None
        except ValueError:
            return True
        if path not in a.workspaces or admitted != {
            "phase": "done", "attempt": a.id, "repo": name, "path": path,
        }:
            return True
    return False


def resume_repositories(runner, a: Attempt, targets: set[str] | None = None, *,
                        previous: dict[str, str] | None = None,
                        inherit_from: frozenset[str] = frozenset()) -> list[str]:
    """Lease the lane's repositories this resuming attempt does not hold yet; return the new paths.

    An attempt's inventory was fixed at admission: a repository added to the lane later reached
    new attempts only, and every waiting one had to ask an operator for ``admit-workspace-repo``.
    A resume (after a checkpoint restore too: its journal is ``active`` by then) attaches each
    missing ``lane_repos`` entry by that command's path: intent mark, lease, then workspaces,
    done mark and the prompt notice in one commit; a crash between lease and commit leaves the
    intent, and the next resume adopts that lease. Existing leases, the session and the journal
    are untouched. Anything ambiguous (a lease that is not ``leased``, a duplicate, a workspace
    without its lease, a lease outside the inventory without our intent, a journal the admission
    refuses) adds nothing: the attempt resumes with the inventory it has. A full pool or a failed
    lease skips that repository for this turn. With explicit targets, attach the
    required fresh additions together or return those leases. A carried working copy
    with edits already belongs to this task and is committed separately."""
    if not a.workspaces or len(set(a.workspaces)) != len(a.workspaces):
        return []
    if a.pid and group_alive(a.pid, a.stamp):
        return []                                  # never under a live writer, as the request refuses
    leased: dict[str, str] = {}
    for r in runner.pool.rows():
        if r["attempt"] != a.id:
            continue
        name = r["pool"].split("/", 1)[1]
        if r["state"] != "leased" or name in leased:
            return []
        leased[name] = r["path"]
    if not set(a.workspaces) <= set(leased.values()):
        return []
    have = {n for n, p in leased.items() if p in a.workspaces}
    want = [s for s in workspace_plan(runner.lane_repos, targets, set())
            if s.name not in have and s.name in runner.pool.repos]
    stray = {n for n, p in leased.items() if p not in a.workspaces}
    if not want or stray - {s.name for s in want}:
        return []
    if journal_unsafe(runner.pool, runner.store, a, {s.name for s in want}):
        return []
    added: list[str] = []
    pending: dict[str, str] = {}
    for spec in want:
        repo = spec.name
        preferred_path = previous.get(repo) if previous else None
        can_inherit = runner.pool.inheritable(preferred_path, inherit_from)
        key = f"repo_admission:{a.id}:{repo}"     # the key admit-workspace-repo journals under
        saved = runner.store.mark(a.agent, a.task_id, key)
        try:
            journal = json.loads(saved[0]) if saved and saved[0] else None
        except ValueError:
            journal = None
        intent = isinstance(journal, dict) and journal.get("phase") == "intent" and journal.get("attempt") == a.id
        if repo in stray:
            if not intent:
                log.warning("%s: #%s lease of %s outside the attempt's workspaces has no admission intent; "
                            "not adopted", runner.agent.name, a.task8, repo)
                continue
            path = leased[repo]
        else:
            if runner.pool.full(repo) and not can_inherit:
                log.info("%s: #%s %s is configured for the lane but has no free worktree; added on a later "
                         "resume", runner.agent.name, a.task8, repo)
                continue
            runner.store.mark(a.agent, a.task_id, key, json.dumps({"phase": "intent", "attempt": a.id, "repo": repo}))
            try:
                path = str(runner.pool.lease(a.id, repo, preferred_path=preferred_path,
                                           inherit_from=inherit_from))
            except (WorkspaceError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
                if not any(r["attempt"] == a.id and r["pool"] == runner.pool._pool(repo) for r in runner.pool.rows()):
                    runner.store.mark(a.agent, a.task_id, key, "")
                log.warning("%s: #%s could not lease newly configured %s on resume: %s",
                            runner.agent.name, a.task8, repo, exc)
                continue
            runner.pool.between_repos()
        if targets is not None and not (can_inherit and path == preferred_path):
            pending[repo] = path
            continue
        if not _commit_resume_repos(runner, a, {repo: path}):
            break
        added.append(path)
    if targets is None:
        return added
    if len(pending) + len(added) != len(want):
        fresh = [path for repo, path in pending.items() if repo not in stray]
        if fresh:
            runner.pool.release(a.id, paths=fresh)
        return added
    if pending and _commit_resume_repos(runner, a, pending):
        added.extend(pending.values())
    return added

def _commit_resume_repos(runner, a: Attempt, added: dict[str, str]) -> bool:
    saved = runner.store.mark(a.agent, a.task_id, runner.ADMISSION_NOTICE)
    try:
        prior = json.loads(saved[0]) if saved and saved[0] else {}
    except ValueError:
        prior = {}
    items = (prior.get("added") or [{"repo": prior.get("repo"), "path": prior.get("path")}]
             if isinstance(prior, dict) and prior.get("attempt") == a.id else [])
    items = [x for x in items if isinstance(x, dict) and x.get("repo") not in added]
    items.extend({"repo": repo, "path": path} for repo, path in added.items())
    notice = {"attempt": a.id, **items[-1], "added": items}
    marks = {f"repo_admission:{a.id}:{repo}": json.dumps({"phase": "done", "attempt": a.id, "repo": repo, "path": path})
             for repo, path in added.items()}
    marks[runner.ADMISSION_NOTICE] = json.dumps(notice)
    if not runner.store.update_with_marks(a, marks, expect=a.state, workspaces=[*a.workspaces, *added.values()]):
        log.warning("%s: #%s attempt changed during repository admission; intents kept", runner.agent.name, a.task8)
        return False
    for repo, path in added.items():
        runner.store.event(a.id, "repo_admitted_on_resume", json.dumps({"repo": repo, "path": path}))
        runner.emit("workspace", a, event=f"repository {repo} admitted on resume")
        log.info("%s: #%s repository %s added to the waking attempt: %s", runner.agent.name, a.task8, repo, path)
    return True
