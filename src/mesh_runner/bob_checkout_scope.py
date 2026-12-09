"""Read operator attestations for ordinary admission to the registered Bob pool."""
from __future__ import annotations

from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import uuid

from . import lane_writer_lock, local_canon, repo_access
from .mesh import MeshError
from .workspace import WorkspaceError

POOL = 'riker-workspace'
LIMIT = 256 * 1024
# Branch and commit links cannot name a required MR checkout.
NON_MR_TYPES = ('branch', 'commit')
FIELDS = {'workspace', 'project', 'task', 'owner', 'stage', 'repo', 'source', 'revision', 'active'}


def _inode(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def _file_stamp(info: os.stat_result) -> tuple:
    return (_inode(info), info.st_uid, info.st_gid, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _read_policy(path: Path) -> bytes:
    """Keep every verified parent open and check that the policy is still named there."""
    if not path.is_absolute():
        raise ValueError('scope policy path must be absolute')
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
    with ExitStack() as stack:
        parent = None
        directories = []
        for part in path.parts[:-1]:
            fd = os.open(part, flags | os.O_DIRECTORY, dir_fd=parent)
            stack.callback(os.close, fd)
            info = os.fstat(fd)
            if info.st_uid != 0 or info.st_mode & 0o022:
                raise ValueError('unsafe scope policy directory')
            lane_writer_lock.require_no_acl(fd)
            directories.append((parent, part, fd))
            parent = fd
        fd = os.open(path.name, flags, dir_fd=parent)
        with os.fdopen(fd, 'rb') as stream:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_nlink != 1
                    or stat.S_IMODE(info.st_mode) != 0o444 or info.st_size > LIMIT):
                raise ValueError('unsafe scope policy file')
            lane_writer_lock.require_no_acl(fd)
            body = stream.read(LIMIT + 1)
            current = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
            if len(body) != info.st_size or _file_stamp(current) != _file_stamp(info):
                raise ValueError('scope policy changed during read')
        for parent, part, fd in reversed(directories):
            if _inode(os.stat(part, dir_fd=parent, follow_symlinks=False)) != _inode(os.fstat(fd)):
                raise ValueError('scope policy directory changed during read')
        return body


def _object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError('duplicate scope policy field')
    return result


def _binding(path: Path, task_id: str) -> dict | None:
    policy = json.loads(_read_policy(path), object_pairs_hook=_object)
    if (not isinstance(policy, dict) or set(policy) != {'version', 'bindings'}
            or type(policy['version']) is not int or policy['version'] != 1
            or not isinstance(policy['bindings'], list)):
        return None
    matches = []
    for row in policy['bindings']:
        if (not isinstance(row, dict) or set(row) != FIELDS
                or any(not isinstance(row[k], str) or str(uuid.UUID(row[k])) != row[k]
                       for k in ('workspace', 'project', 'task', 'owner'))
                or row['stage'] not in ('author', 'pre-change') or row['repo'] != POOL
                or not isinstance(row['source'], str) or not re.fullmatch(r'[0-9a-f]{64}', row['source'])
                or type(row['revision']) is not int or row['revision'] < 1
                or type(row['active']) is not bool):
            return None
        if row['task'] == task_id:
            matches.append(row)
    return matches[0] if len(matches) == 1 and matches[0]['active'] else None


def pin(runner, task: dict, mode: str, links: list[dict]) -> str | None:
    path = runner.cfg.bob_checkout_scope
    if (path is None or not runner._still_ours(task, mode)
            or any(link.get('link_type') not in NON_MR_TYPES for link in links)):
        return None
    stage = {'work': 'author', 'review': 'pre-change'}.get(mode)
    workspace = runner.me.get('workspace_id')
    try:
        row = _binding(path, task['id'])
        if (not row or row['stage'] != stage or row['owner'] != runner.agent_id
                or row['project'] != task.get('project_id') or row['workspace'] != workspace
                or task.get('workspace_id', workspace) != workspace):
            return None
        author = None
        if stage == 'pre-change':
            author = task.get('pre_review_assignee_id')
            if (not isinstance(author, str) or str(uuid.UUID(author)) != author or author == runner.agent_id
                    or runner._prechange_task_status(task['id'], mode, task=task)[0] != 'yes'):
                return None
        specs = [repo for repo in runner.lane_repos if repo.name == POOL]
        if len(specs) != 1:
            return None
        repo = specs[0]
        source = local_canon.configured_source(runner.cfg, POOL)
        registered = source.spec
        if (runner.pool.repos.get(POOL) != repo or repo.base != registered.base
                or repo.remote != registered.remote or repo.branch != registered.branch
                or repo.fetch_url_overrides != registered.fetch_url_overrides
                or local_canon.fingerprint(source, runner.pool.env) != row['source']):
            return None
        return hashlib.sha256(json.dumps([str(path), row, author], sort_keys=True).encode()).hexdigest()
    except (OSError, ValueError, RecursionError, lane_writer_lock.Refused, WorkspaceError):
        return None


def refresh_access(runner) -> bool:
    """Require a current authenticated response for this lane and workspace."""
    try:
        response = runner.mesh.me()
        me = response.get("agent", response) if isinstance(response, dict) else None
        if (not isinstance(me, dict) or me.get("id") != runner.agent_id
                or not me.get("workspace_id") or me["workspace_id"] != runner.me.get("workspace_id")):
            return False
        raw = me.get(repo_access.FIELD)
        observed = repo_access.parse(raw) if raw is not None else None
        if runner.access.observe(me):
            runner._apply_access()
        # A stale or incomplete response cannot authorize the optimized path.
        return observed == runner.access.current
    except (MeshError, OSError, ValueError):
        return False


def saved_pin(runner, attempt) -> str | None:
    mark = runner.store.mark(attempt.agent, attempt.task_id, f"bob_checkout_scope:{attempt.id}")
    return mark[0] if mark else None


def record(runner, attempt, pin: str) -> None:
    runner.store.mark(attempt.agent, attempt.task_id, f"bob_checkout_scope:{attempt.id}", pin)
    runner.store.event(attempt.id, "bob_checkout_scope", json.dumps({"repo": POOL, "pin": pin}))
