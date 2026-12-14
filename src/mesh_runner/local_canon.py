"""Operator-registered local canonical sources, admitted to one existing attempt.

This registry is separate from forge permissions. Only the owning tick writes leases
and bindings; the CLI publishes immutable, bounded requests in a private spool.
"""
from __future__ import annotations

import dataclasses
import hashlib
import json
import re
import time
import uuid
from pathlib import Path

from . import repo_admission, workspace_requests as spool
from .adapters.base import group_alive
from .checkpoint import manifest_digest
from .store import OPEN, iso
from .workspace import OwnershipAdmissionRefused, RepoSpec, WorkspaceError, git

SPOOL = 'local-canon-admission'
PREFIX = 'local_canon:'
HANDBACK = 'local_canon_handback:'
REVIEW_HANDBACK = 'local_canon_review_handback:'
FIELDS = spool.FIELDS | {'operation', 'repo', 'source', 'binding_id'}


class HandbackConfigDrift(WorkspaceError):
    """The running configuration cannot currently validate a handback."""


@dataclasses.dataclass(frozen=True)
class Source:
    spec: RepoSpec
    canonical: Path
    identity: str


def registry(raw) -> list[Source]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError('expected an array of tables')
    out, names, identities, paths = [], set(), set(), set()
    for row in raw:
        if (not isinstance(row, dict) or set(row) - {
                'name', 'base', 'canonical', 'identity', 'remote', 'branch', 'max_slots'}):
            raise ValueError('unknown source fields')
        name, ident = row.get('name'), row.get('identity')
        if (not isinstance(name, str) or not name or len(name) > 128
                or '/' in name or name in ('.', '..') or '\\' in name):
            raise ValueError('invalid repository name')
        if not isinstance(ident, str) or str(uuid.UUID(ident)) != ident:
            raise ValueError('identity must be a canonical UUID')
        base, canonical = Path(row['base']).expanduser(), Path(row['canonical']).expanduser()
        if not base.is_absolute() or not canonical.is_absolute():
            raise ValueError('base and canonical must be absolute local paths')
        slots = row.get('max_slots', 4)
        remote, branch = row.get('remote', 'origin'), row.get('branch', 'main')
        if (type(slots) is not int or slots < 1 or not isinstance(remote, str) or not remote
                or remote.startswith('-') or not isinstance(branch, str) or not branch
                or branch.startswith('-')):
            raise ValueError('invalid repository spec')
        if name in names or ident in identities or canonical.resolve() in paths:
            raise ValueError('duplicate repository name, identity or canonical source')
        names.add(name)
        identities.add(ident)
        paths.add(canonical.resolve())
        out.append(Source(RepoSpec(name, base, remote, branch, slots), canonical, ident))
    return out


def configured_source(cfg, name: str) -> Source:
    sources = [s for s in cfg.local_canon_repositories if s.spec.name == name]
    if len(sources) != 1 or any(s.name == name or s.base.resolve() == sources[0].spec.base.resolve()
                                for s in cfg.host_repositories):
        raise ValueError('repository is not an unambiguous registered local source')
    return sources[0]


def fingerprint(source: Source, env=None) -> str:
    """Verify identity and both effective/raw origin before any fetch or workspace write."""
    def inspect(cwd, *args):
        return git(cwd, *args, env=env, timeout=5, recover_locks=False)

    spec, canonical = source.spec, source.canonical
    if canonical.is_symlink() or spec.base.is_symlink():
        raise ValueError('local source must not be a symlink')
    canonical = canonical.resolve(strict=True)
    if inspect(canonical, 'rev-parse', '--is-bare-repository') != 'true':
        raise ValueError('canonical source must be bare')
    if inspect(canonical, 'config', '--local', '--get', 'mesh-runner.localCanonIdentity') != source.identity:
        raise ValueError('canonical identity mismatch')
    for args in (('config', '--get-all', f'remote.{spec.remote}.url'),
                 ('remote', 'get-url', '--all', spec.remote),
                 ('remote', 'get-url', '--push', '--all', spec.remote)):
        url = inspect(spec.base, *args)
        if not Path(url).is_absolute() or Path(url).resolve(strict=True) != canonical:
            raise ValueError('origin is not the registered canonical source')
    common = Path(inspect(spec.base, 'rev-parse', '--path-format=absolute', '--git-common-dir'))
    # Canonical identity and filesystem identity survive commits, but not source replacement.
    stats = [(str(p.resolve(strict=True)), p.stat().st_dev, p.stat().st_ino) for p in (canonical, common)]
    raw = json.dumps([repo_admission.spec_digest(spec), source.identity, stats], sort_keys=True).encode()
    return hashlib.sha256(raw).hexdigest()


def validate(request: dict, agent: str) -> None:
    if set(request) != FIELDS:
        raise ValueError('request schema mismatch')
    spool.validate({k: request[k] for k in spool.FIELDS}, agent)
    if request['operation'] not in ('admit', 'revoke', 'handback'):
        raise ValueError('invalid operation')
    if (not isinstance(request['repo'], str) or not request['repo'] or len(request['repo']) > 128
            or '/' in request['repo'] or '\\' in request['repo']):
        raise ValueError('invalid repository')
    if str(uuid.UUID(request['binding_id'])) != request['binding_id']:
        raise ValueError('invalid binding identity')
    if not isinstance(request['source'], str) or len(request['source']) != 64:
        raise ValueError('invalid source digest')
    int(request['source'], 16)


def submit(state: Path, agent: str, task: str, attempt: str, token: str, request_id: str,
           source: Source, ttl: int, *, operation='admit', binding_id=None) -> dict:
    moment = int(time.time())
    request = dict(version=1, request_id=request_id, agent=agent, task=task, attempt=attempt,
                   generation=token, created=moment, expires=moment + ttl, operation=operation,
                   repo=source.spec.name, source=fingerprint(source), binding_id=binding_id or request_id)
    validate(request, agent)
    root = spool.directory(state, agent, SPOOL)
    path = root / (request_id + '.request.json')
    if path.exists():
        old = spool._read(path)
        validate(old, agent)
        if any(old[k] != request[k] for k in FIELDS - {'created', 'expires'}):
            raise ValueError('request id already bound to another scope')
        request = old
    else:
        if root.exists() and sum(1 for _ in root.iterdir()) >= spool.MAX_REQUESTS * 2:
            raise ValueError('request directory full; archive receipts before retry')
        if not spool._publish(path, request):
            return submit(state, agent, task, attempt, token, request_id, source, ttl,
                          operation=operation, binding_id=binding_id)
    receipt = root / (request_id + '.receipt.json')
    return {'request': request, 'receipt': spool._read(receipt) if receipt.exists() else None}


def key(a, repo: str) -> str:
    return f'{PREFIX}{a.id}:{repo}'


def bindings(r, a) -> list[dict]:
    values = r.store.task_marks(a.agent, a.task_id, f'{PREFIX}{a.id}:')
    try:
        result = [json.loads(v) for v in values.values()]
        for b in result:
            if (not isinstance(b, dict) or b['agent'] != a.agent or b['task'] != a.task_id
                    or b['attempt'] != a.id or b['phase'] not in ('intent', 'active', 'revoked')
                    or not all(isinstance(b[k], str) and b[k] for k in (
                        'repo', 'binding_id', 'source', 'generation'))
                    or b['phase'] == 'active' and not Path(b['path']).is_absolute()):
                raise ValueError('invalid binding')
        return result
    except (KeyError, TypeError, ValueError) as exc:
        raise WorkspaceError('local canonical binding is unreadable') from exc


def attempt_specs(r, a) -> list[RepoSpec]:
    """No new lane-wide permission: only this attempt's active, revalidated bindings."""
    specs = []
    for binding in bindings(r, a):
        if binding['phase'] == 'revoked':
            continue
        if binding['phase'] != 'active':
            raise WorkspaceError('local canonical admission is incomplete; retry the request')
        try:
            reason, source = r._admission_drift(binding['repo'], local=True)
            if reason:
                raise ValueError('registered source config changed')
            if fingerprint(source, r.env) != binding['source'] or r.pool.repos.get(source.spec.name) != source.spec:
                raise ValueError('source or pool changed')
        except (ValueError, OSError, WorkspaceError) as exc:
            raise WorkspaceError('local canonical source drift; operator revalidation required') from exc
        specs.append(source.spec)
    return specs


def register_held(r) -> None:
    """Rehydrate pool metadata for existing slots after restart, never lane permissions."""
    names = {row['pool'].split('/', 1)[1] for row in r.pool.rows()}
    for source in r.cfg.local_canon_repositories:
        if source.spec.name in names and source.spec.name not in r.pool.repos:
            r.pool.repos[source.spec.name] = source.spec


def restored_marks(r, a, paths: list[str]) -> dict[str, str]:
    """Follow this binding through the pool's verified checkpoint restore only."""
    marks = {}
    for binding in bindings(r, a):
        if binding['phase'] != 'active':
            continue
        rows = [row for row in r.pool.rows() if row['attempt'] == a.id
                and row['pool'] == r.pool._pool(binding['repo']) and row['state'] == 'leased']
        if len(rows) != 1 or rows[0]['path'] not in paths:
            raise WorkspaceError('local canonical restored lease is ambiguous')
        binding.pop('handback_pin', None)
        marks[key(a, binding['repo'])] = json.dumps({**binding, 'path': rows[0]['path']})
    return marks


def handback_pins(r, a) -> dict[str, tuple[str, str]]:
    """Pins survive a parked or interrupted adoption until its restore is committed."""
    pins = {}
    for binding in bindings(r, a):
        if binding['phase'] != 'active' or 'handback_pin' not in binding:
            continue
        pin = binding['handback_pin']
        if (not isinstance(pin, list) or len(pin) != 2 or not isinstance(pin[0], str)
                or not isinstance(pin[1], str) or len(pin[1]) != 64):
            raise WorkspaceError('checkpoint: invalid local canonical handback pin')
        pins[binding['repo']] = tuple(pin)
    return pins


def validate_paths(r, a) -> None:
    attempt_specs(r, a)
    for binding in bindings(r, a):
        if binding['phase'] != 'active':
            continue
        rows = [row for row in r.pool.rows() if row['attempt'] == a.id
                and row['pool'] == r.pool._pool(binding['repo'])]
        if (len(rows) != 1 or rows[0]['state'] != 'leased'
                or rows[0]['path'] != binding['path'] or binding['path'] not in a.workspaces
                or r.pool._admin_reason(Path(binding['path']), r.pool.repos[binding['repo']])):
            raise WorkspaceError('local canonical binding does not match the issued inventory')


def handle(r, request: dict) -> dict:
    receipt = {k: request[k] for k in FIELDS - {'version', 'created', 'expires'}}
    receipt['at'] = int(time.time())
    try:
        receipt['status'] = (_authorize_handback(r, request) if request['operation'] == 'handback'
                             else _handle(r, request, receipt))
    except (ValueError, OSError, WorkspaceError):
        # Git output may contain credential URLs: never copy exceptions into receipts.
        receipt['status'] = 'failed_preserved'
    return receipt


def _handback_key(repo):
    return HANDBACK + repo


def pending_handbacks(r, task_id):
    return r.store.task_marks(r.agent.name, task_id, HANDBACK)


def review_handback_pins(r, a):
    """Seal the author snapshots at review departure, while the journal is still authoritative."""
    scoped = {b['repo']: b for b in bindings(r, a) if b['phase'] == 'active' and b.get('handback_from')}
    pins = {}
    if not scoped:
        return pins
    for row in r.pool._checkpoint_rows(a.id):
        repo = row['repo']
        binding = scoped.get(repo)
        if not binding or row['phase'] != 'released' or row['source'] != binding['path']:
            continue
        checkpoint = Path(row['checkpoint'])
        try:
            digest = manifest_digest(checkpoint)
            _source_manifest(r, a, row, digest)
        except (ValueError, OSError, WorkspaceError):
            continue                    # The ordinary manual recovery path still has the journal.
        pins[repo] = dict(request_id=str(uuid.uuid4()), binding_id=binding['binding_id'],
                          source=binding['source'], checkpoint=row['checkpoint'], generation=digest)
    return pins


def _review_handback_key(request):
    return REVIEW_HANDBACK + request['attempt'] + ':' + request['repo']


def _review_handback(r, a, task, source, row):
    _, note = r._ownership_checkpoint_note(a.task_id, task)
    repo = row['repo']
    pin = note.get('local_canon_review', {})[repo]
    if (source.mode != 'work' or note.get('observed_status') != 'review'
            or note.get('attempt') != source.id or pin['checkpoint'] != row['checkpoint']):
        raise ValueError('review checkpoint differs')
    request = {k: pin[k] for k in ('request_id', 'binding_id', 'source', 'generation')}
    if str(uuid.UUID(request['request_id'])) != request['request_id'] or len(request['generation']) != 64:
        raise ValueError('invalid review checkpoint pin')
    request.update(agent=a.agent, task=a.task_id, attempt=source.id, repo=repo)
    saved = r.store.mark(a.agent, a.task_id, _review_handback_key(request))
    if saved:
        consumed = json.loads(saved[0])
        if consumed['request'] != request or consumed['target'] != a.id:
            raise ValueError('review checkpoint already consumed')
        return consumed
    return {'request': request, 'review': True}


def _handback_config_source(r, repo):
    reason, source = r._admission_drift(repo, local=True)
    if reason in ('agent config drift', 'runner config drift', 'repository config drift', 'config unreadable'):
        raise HandbackConfigDrift(f'ownership checkpoint: {repo}: config drift (restart required): {reason}')
    if reason:
        raise ValueError('registered local source changed')
    return source


def _handback_source(r, request, task, *, destination=''):
    """Prove the old writer, original grant, registered clone and exact saved snapshot."""
    task_id, repo = request['task'], request['repo']
    if not task or task['id'] != task_id or not r._still_ours(task):
        raise ValueError('task owner changed')
    _, note = r._ownership_checkpoint_note(task_id, task)
    old = r.store.get(request['attempt'])
    if (not old or old.state != 'completed' or not old.turns
            or old.agent != r.agent.name or request['agent'] != old.agent or old.task_id != task_id
            or note.get('task') != task_id or note.get('lane') != old.agent
            or note.get('attempt') != old.id or sorted(note.get('workspaces', [])) != sorted(old.workspaces)):
        raise ValueError('owner or handback source changed')
    if (old.pid and group_alive(old.pid, old.stamp)
            or r.pool.leased_to(old.id)
            or any(a.agent == old.agent and a.state in OPEN and a.id != destination
                   for a in r.store.on_task(task_id))):
        raise ValueError('writer has not finished')
    binding = next((b for b in bindings(r, old) if b['repo'] == repo), None)
    if (not binding or binding['phase'] != 'active' or binding['binding_id'] != request['binding_id']
            or binding['source'] != request['source']):
        raise ValueError('historic admission does not match')
    source = _handback_config_source(r, repo)
    if (any(s.name == repo or s.base.resolve() == source.spec.base.resolve() for s in r.lane_repos)
            or r.pool.repos.get(repo, source.spec) != source.spec
            or fingerprint(source, r.env) != request['source']):
        raise ValueError('registered local source changed')
    rows = r.pool._checkpoint_rows(old.id)
    row = next((row for row in rows if row['repo'] == repo), None)
    if (not row or row['phase'] not in ('released', 'transferred') or row['source'] != binding['path']
            or sorted(i['source'] for i in rows) != sorted(old.workspaces)):
        raise ValueError('original snapshot journal differs')
    _source_manifest(r, old, row, request['generation'])
    return source.spec, row


def _source_manifest(r, old, row, generation=''):
    checkpoint = Path(row['checkpoint'])
    checkpoints = r.pool._checkpoints()
    if checkpoint.parent != checkpoints.root or checkpoint.is_symlink():
        raise ValueError('snapshot location differs')
    manifest = checkpoints.parse_manifest(checkpoint, expected_sha256=generation)
    metadata = manifest.get('metadata')
    if (not isinstance(metadata, dict) or metadata.get('task') != old.task_id
            or metadata.get('attempt') != old.id or metadata.get('repo') != row['repo']
            or manifest.get('source') != row['source']):
        raise ValueError('saved snapshot binding differs')


def _authorize_handback(r, request):
    task_id, repo = request['task'], request['repo']
    mark = _handback_key(repo)
    saved = pending_handbacks(r, task_id).get(mark)
    previous = json.loads(saved) if saved else {}
    if previous.get('request') == request:
        return 'handback_authorized'  # Immutable receipt retry, even after the grant is used.
    if request['expires'] <= int(time.time()):
        return 'expired'
    prior_request = previous.get('request')
    if (prior_request and not previous.get('target') and prior_request['expires'] > int(time.time())
            and prior_request['attempt'] == request['attempt']):
        return 'rejected_pending_handback'
    if prior_request and prior_request['created'] >= request['created']:
        return 'stale_handback'
    _handback_source(r, request, r._task(task_id))
    if r._maintenance_held(r.store.get(request['attempt'])):
        return 'rejected_maintenance'
    r.store.mark(r.agent.name, task_id, mark, json.dumps({'request': request}))
    return 'handback_authorized'


def _legacy_lane_source(r, a, task, old, row, registered):
    """Validate an ordinary lane grant for a snapshot that never had a scoped binding."""
    repo = row['repo']
    admitted = r.pool.repos.get(repo)
    if (r.access.mesh or not admitted or admitted not in r.lane_repos
            or dataclasses.replace(admitted, max_slots=registered.spec.max_slots) != registered.spec):
        return None
    if (a.mode not in ('work', 'review') or not r._still_ours(task, a.mode)
            or old.state != 'completed' or not old.turns or old.pid and group_alive(old.pid, old.stamp)
            or row['phase'] not in ('released', 'transferred')
            or Path(row['source']).parent != r.pool.root / repo):
        raise ValueError('legacy checkpoint owner or source differs')
    if _handback_config_source(r, repo) != registered:
        raise ValueError('registered local source changed')
    _source_manifest(r, old, row)
    return fingerprint(registered, r.pool.env)


def prepare_handback(r, a, task, source, rows):
    """Resolve scoped handbacks and verify any already-admitted legacy local rows."""
    registered = {s.spec.name: s for s in r.cfg.local_canon_repositories}
    historic = set()
    if source and source.agent == a.agent and source.task_id == a.task_id:
        historic = {b['repo'] for b in bindings(r, source)}
    else:
        source = None
    local_names = registered.keys() | historic
    local_rows = {row['repo']: row for row in rows if row['repo'] in local_names}
    grants, specs, legacy = {}, {}, {}
    pending = pending_handbacks(r, a.task_id) if local_rows else {}
    for repo, row in local_rows.items():
        try:
            if source and repo not in historic:
                identity = _legacy_lane_source(r, a, task, source, row, registered[repo])
                if identity is not None:
                    legacy[repo] = identity
                    continue
            grant = json.loads(pending.get(_handback_key(repo), '{}'))
            if grant and (not grant.get('target') or grant['request']['attempt'] == source.id):
                request = grant['request']
                validate(request, a.agent)
                if (request['operation'] != 'handback'
                        or not grant.get('target') and request['expires'] <= int(time.time())):
                    raise ValueError('manual grant is stale')
            else:
                grant = _review_handback(r, a, task, source, row)
            request = grant['request']
            if (request['repo'] != repo or request['attempt'] != source.id
                    or request['task'] != a.task_id or a.mode != 'work'
                    or grant.get('target', a.id) != a.id):
                raise ValueError('grant is stale')
            spec, current = _handback_source(r, request, task, destination=a.id)
            if current != row:
                raise ValueError('source row changed')
        except HandbackConfigDrift:
            raise
        except (AttributeError, KeyError, TypeError, ValueError, OSError, WorkspaceError) as exc:
            raise OwnershipAdmissionRefused(
                f'ownership checkpoint: {repo}: local canonical handback requires a fresh exact admission') from exc
        grants[repo] = grant
        specs[repo] = spec
    return grants, specs, legacy


def bind_handback(r, a, grants, rows):
    """Commit the one-shot grant and attempt binding in the journal adoption transaction."""
    destination = r.store.get(a.id)
    if (not destination or destination.state not in ('starting', 'ready')
            or destination.agent != a.agent or destination.task_id != a.task_id
            or destination.mode != 'work'):
        raise OwnershipAdmissionRefused('ownership checkpoint: handback destination changed')
    journals = {row['repo']: row for row in rows}
    for repo, grant in grants.items():
        if grant.get('target') == a.id:
            continue
        request = grant['request']
        row = journals[repo]
        binding = dict(phase='active', agent=a.agent, task=a.task_id, attempt=a.id, repo=repo,
                       binding_id=request['request_id'], source=request['source'], generation=spool.generation(a),
                       path=row['source'], handback_from=request['binding_id'],
                       handback_pin=[row['checkpoint'], request['generation']])
        receipt = json.dumps({**grant, 'target': a.id})
        if grant.get('review'):
            if not r.store.add_mark(a.agent, a.task_id, _review_handback_key(request), receipt):
                raise OwnershipAdmissionRefused('ownership checkpoint: review checkpoint already consumed')
        else:
            r.store.mark(a.agent, a.task_id, _handback_key(repo), receipt)
        r.store.mark(a.agent, a.task_id, key(a, repo), json.dumps(binding))


def _commit(r, a, request: dict, marks: dict, paths: list[str], validate=None, **changes) -> bool:
    """Generation and workspace CAS under the same short write transaction as the binding.

    Fetch/lease happens outside this transaction; a race preserves its intent and slot,
    but can never publish them to a changed waiting attempt.
    """
    owned = not r.store.db.in_transaction
    if owned:
        r.store.db.execute('BEGIN IMMEDIATE')
    try:
        current = r.store.get(a.id)
        if (current is None or current.state != 'waiting' or current.agent != a.agent
                or current.task_id != a.task_id or spool.generation(current) != request['generation']
                or current.workspaces != a.workspaces or (current.pid, current.stamp) != (a.pid, a.stamp)):
            return False
        return r.store.update_with_marks(current, marks, expect='waiting', expect_wait=a.wait,
                                         validate=validate, workspaces=paths, **changes)
    except BaseException:
        if owned and r.store.db.in_transaction:
            r.store.db.execute('ROLLBACK')
        raise
    finally:
        if owned and r.store.db.in_transaction:
            r.store.db.execute('COMMIT')


def _restore_key(a) -> str:
    return 'local_canon_restore:' + a.id


def _restore_scope(request: dict) -> dict:
    return {k: request[k] for k in ('agent', 'task', 'attempt', 'generation', 'repo', 'source', 'binding_id')}


def _journal_inventory(rows: list[dict]) -> list[dict]:
    return [{k: row[k] for k in ('repo', 'source', 'checkpoint')} for row in rows]


def _restore_waiting(r, a, request: dict):
    """Restore a suspended WAIT through the ordinary checkpoint protocol, without waking it.

    The durable intent permits only this scope to finish an interrupted restore. Journal
    inventory, source paths and original permissions must still agree; arbitrary partial
    journals or foreign leases never become admission authority.
    """
    journal = r.pool._checkpoint_rows(a.id)
    names = {row['repo'] for row in journal}
    if (not journal or len(names) != len(journal)
            or any(row['phase'] not in ('released', 'restoring', 'restored') for row in journal)
            or sorted(row['source'] for row in journal) != sorted(a.workspaces)
            or names - {s.name for s in r._attempt_repos(a)}):
        return 'rejected_inventory'
    intent = {'scope': _restore_scope(request), 'journal': _journal_inventory(journal)}
    raw = r.store.mark(a.agent, a.task_id, _restore_key(a))
    if raw and raw[0]:
        if json.loads(raw[0]) != intent:
            return 'rejected_inventory'
    else:
        if any(row['phase'] != 'released' or row['target'] for row in journal) or any(
                row['attempt'] == a.id for row in r.pool.rows()):
            return 'rejected_inventory'
        r.store.mark(a.agent, a.task_id, _restore_key(a), json.dumps(intent))
    paths, restored = r.pool.restore(a.id, expected_repos=names)
    keep, reason = r._restore_session_verdict(a, paths, restored)
    if r.cfg.runtime_identity is not None and a.session_id and not keep:
        return 'rejected_session_restore'
    # Between-repository hooks may have refreshed permissions/config or observed a new owner.
    drift, source = r._admission_drift(request['repo'], local=True)
    if drift or fingerprint(source, r.env) != request['source']:
        return 'rejected_source'
    if not r._still_ours(r._task(a.task_id), a.mode):
        return 'rejected_ownership'
    if names - {s.name for s in r._attempt_repos(a)}:
        return 'rejected_inventory'
    marks = {_restore_key(a): '', **restored_marks(r, a, paths)}
    if reason == 'workspace_restore_moved':
        moved, _ = r._moved_marks(a, paths)
        marks.update(moved)

    def activate():
        rows = r.pool._checkpoint_rows(a.id)
        leased = [row for row in r.pool.rows() if row['attempt'] == a.id]
        if (len(rows) != len(names) or {row['repo'] for row in rows} != names
                or _journal_inventory(rows) != intent['journal']
                or any(row['phase'] != 'restored' for row in rows)
                or sorted(row['target'] for row in rows) != sorted(paths)
                or any(row['state'] != 'leased' for row in leased)
                or sorted((row['path'], row['pool']) for row in leased) != sorted(
                    (row['target'], r.pool._pool(row['repo'])) for row in rows)):
            return False
        r.store.db.execute("UPDATE workspace_checkpoints SET phase='active' WHERE owner=? AND attempt=? "
                           "AND phase<>'detached'",
                           (r.pool.owner, a.id))
        return True

    if not _commit(r, a, request, marks, paths, validate=activate,
                   session_id=a.session_id if keep else '', pid=0, stamp=''):
        return 'failed_preserved'
    r.store.event(a.id, 'restore_session', json.dumps({
        'task': a.task_id, 'lane': a.agent, 'attempt': a.id, 'turn': a.turns + 1,
        'intent': 'resume' if keep else 'start', 'reason': reason, 'workspaces': len(paths)}))
    return r.store.get(a.id)


def _clean_wait_inventory(r, a) -> dict[str, str] | None:
    from . import waiting_worktrees

    # These are preferred paths for ordinary wake, where they may be reissued
    # or replaced. Admission must neither reclaim nor inspect their checkouts.
    released = waiting_worktrees.released(r, a)
    if (not isinstance(released, dict) or not released or r.pool._checkpoint_rows(a.id)
            or released.keys() - {spec.name for spec in r.lane_repos}):
        return None
    for repo, path in released.items():
        if not isinstance(path, str):
            return None
        slot = Path(path)
        if slot.parent != r.pool.root / repo or not re.fullmatch(r'slot-[1-9]\d*', slot.name):
            return None
    return released


def _handle(r, request: dict, receipt: dict) -> str:
    a = r.store.get(request['attempt'])
    if (a is None or request['agent'] != r.agent.name or a.agent != r.agent.name
            or a.task_id != request['task'] or a.state != 'waiting'):
        return 'rejected_identity_or_state'
    if spool.generation(a) != request['generation']:
        return 'rejected_wait_generation'
    existing = next((b for b in bindings(r, a) if b['repo'] == request['repo']), None)
    continuing = (existing and existing['binding_id'] == request['binding_id']
                  and existing['generation'] == request['generation']
                  and existing['source'] == request['source'])
    if request['expires'] <= int(time.time()) and not continuing:
        return 'expired'
    if r._maintenance_held(a) or a.pid and group_alive(a.pid, a.stamp):
        return 'rejected_active_writer'
    if not r._still_ours(r._task(a.task_id), a.mode):
        return 'rejected_ownership'
    repo = request['repo']
    if any(s.name == repo for s in r.lane_repos):
        return 'rejected_inventory'
    released = None if a.workspaces else _clean_wait_inventory(r, a)
    if (not a.workspaces and released is None) or len(set(a.workspaces)) != len(a.workspaces):
        return 'rejected_inventory'
    reason, source = r._admission_drift(repo, local=True)
    if reason:
        return 'rejected_config'
    try:
        if fingerprint(source, r.env) != request['source']:
            return 'rejected_source'
    except (ValueError, OSError, WorkspaceError):
        return 'rejected_source'
    spec = source.spec
    receipt.update(identity=source.identity, canonical=str(source.canonical.resolve()),
                   base=str(spec.base.resolve()), pool=r.pool._pool(repo))
    if repo in r.pool.repos and r.pool.repos[repo] != spec:
        return 'rejected_pool'
    # Reject foreign/reused bindings before a restore can lease or replay anything.
    if request['operation'] == 'revoke':
        if (not existing or existing['binding_id'] != request['binding_id']
                or existing['source'] != request['source']):
            return 'rejected_binding'
        if existing['phase'] == 'revoked':
            return 'revoked'
    elif existing and (not continuing or existing['phase'] == 'revoked'):
        return 'rejected_binding'
    elif existing is None and request['binding_id'] != request['request_id']:
        raw = r.store.mark(a.agent, a.task_id, _restore_key(a))
        intent = json.loads(raw[0]) if raw and raw[0] else None
        if not isinstance(intent, dict) or intent.get('scope') != _restore_scope(request):
            return 'rejected_binding'
    adding = set() if request['operation'] == 'revoke' or existing and existing['phase'] == 'active' else repo
    if repo_admission.journal_unsafe(r.pool, r.store, a, adding):
        restored = _restore_waiting(r, a, request)
        if isinstance(restored, str):
            return restored
        a = restored
        existing = next((b for b in bindings(r, a) if b['repo'] == repo), None)
        if repo_admission.journal_unsafe(r.pool, r.store, a, adding):
            return 'rejected_inventory'
    rows = [row for row in r.pool.rows() if row['attempt'] == a.id]
    target = [row for row in rows if row['pool'] == r.pool._pool(repo)]
    others = [row for row in rows if row['pool'] != r.pool._pool(repo)]
    if (any(row['state'] != 'leased' for row in rows) or len(target) > 1
            or len(set(a.workspaces)) != len(a.workspaces)):
        return 'rejected_inventory'
    binding_key = key(a, repo)
    if request['operation'] == 'revoke':
        if (not existing or existing['binding_id'] != request['binding_id']
                or existing['source'] != request['source']):
            return 'rejected_binding'
        if existing['phase'] == 'revoked':
            return 'revoked'
        active = existing['phase'] == 'active'
        expected = a.workspaces if active else [*a.workspaces, *(row['path'] for row in target)]
        if (existing['phase'] not in ('active', 'intent') or len(target) > 1
                or active and (len(target) != 1 or target[0]['path'] != existing['path'])
                or sorted(row['path'] for row in rows) != sorted(expected)):
            return 'rejected_inventory'
        path = target[0]['path'] if target else ''
        detached = {**existing, 'phase': 'revoked', 'revoked_by': request['request_id']}

        def detach():
            if not target:
                return True
            changed = r.store.db.execute(
                "UPDATE slots SET state='held', attempt='', note=?, updated_at=? "
                "WHERE path=? AND pool=? AND attempt=? AND state='leased' AND updated_at=?",
                ('local canonical binding revoked: ' + request['binding_id'], iso(), path,
                 r.pool._pool(repo), a.id, target[0]['updated_at'])).rowcount == 1
            if changed:
                r.store.db.execute("DELETE FROM workspace_checkpoints WHERE owner=? AND attempt=? "
                                   "AND repo=? AND target=? AND phase='active'",
                                   (r.pool.owner, a.id, repo, path))
            return changed

        ok = _commit(r, a, request, {binding_key: json.dumps(detached), r.ADMISSION_NOTICE: ''},
                     [p for p in a.workspaces if p != path], validate=detach)
        receipt['path'] = path
        return 'revoked' if ok else 'failed_preserved'
    if existing and (existing['binding_id'] != request['binding_id']
                     or existing['source'] != request['source']
                     or existing['generation'] != request['generation'] or existing['phase'] == 'revoked'):
        return 'rejected_binding'
    if existing and existing['phase'] == 'active':
        if len(target) == 1 and sorted(row['path'] for row in rows) == sorted(a.workspaces):
            receipt['path'] = target[0]['path']
            return 'admitted'
        return 'rejected_inventory'
    if (sorted(row['path'] for row in others) != sorted(a.workspaces)
            or target and existing is None):
        return 'rejected_inventory'
    if r.pool.disk_hold():
        return 'rejected_disk'
    registered = repo not in r.pool.repos
    r.pool.repos[repo] = spec
    if not target and r.pool.full(repo):
        if registered:
            r.pool.repos.pop(repo)
        return 'rejected_pool_full'
    binding = {**(existing or receipt), 'phase': 'intent'}
    r.store.mark(a.agent, a.task_id, binding_key, json.dumps(binding))
    path = target[0]['path'] if target else str(r.pool.lease(a.id, repo))
    if fingerprint(source, r.env) != request['source']:
        return 'rejected_source'
    if r.pool._admin_reason(Path(path), spec):
        return 'rejected_pool'
    binding.update(phase='active', path=path)
    notice = json.dumps({'attempt': a.id, 'repo': repo, 'path': path})

    def validate_lease():
        owned = [(row['path'], row['pool'], row['state']) for row in r.pool.rows() if row['attempt'] == a.id]
        expected = [(row['path'], row['pool'], 'leased') for row in others]
        expected.append((path, r.pool._pool(repo), 'leased'))
        return sorted(owned) == sorted(expected) and (
            released is None or released == _clean_wait_inventory(r, a))

    ok = _commit(r, a, request, {binding_key: json.dumps(binding), r.ADMISSION_NOTICE: notice},
                 [*a.workspaces, path], validate=validate_lease)
    receipt['path'] = path
    return 'admitted' if ok else 'failed_preserved'


def consume(r) -> None:
    spool.consume(r.cfg.state_dir, r.agent.name, lambda request: handle(r, request), SPOOL, validate)
