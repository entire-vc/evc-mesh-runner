"""Preserve stopped, clean withdrawn leases without issuing or modifying their worktrees."""
import hashlib
import json
from contextlib import ExitStack
from pathlib import Path

from . import repo_access
from .adapters.base import group_alive
from .checkpoint import _IO_LOCK, fingerprint, manifest_digest, submodule_plan
from .checkpoint_admission import (_legacy_names, _validate_legacy_config, clone_identity,
                                   prove_detachable, required_repositories)
from .mesh import MeshError
from .workspace import InventoryError, MaintenanceHeld, WorkspaceError, base_lock, git


def capture(runner, attempt, slots):
    names = ', '.join(sorted(slot['pool'].split('/', 1)[1] for slot in slots))
    try:
        return _capture(runner, attempt, slots)
    except MaintenanceHeld:
        raise
    except (WorkspaceError, OSError, ValueError, KeyError, TypeError) as exc:
        raise InventoryError(f'checkpoint: {names}: {exc}; leases retained; '
                             'recover the original binding or preserve work with its authorized owner') from exc


def _capture(runner, attempt, slots):
    pool, store = runner.pool, runner.store
    checkpoints = pool._checkpoints()
    expected = runner.access.current
    sources = [{'repo': slot['pool'].split('/', 1)[1], 'source': slot['path']} for slot in slots]
    specs = {spec.name: spec for spec in runner.cfg.host_repositories}
    original_rows = pool._checkpoint_rows(attempt.id)
    original_attempt = store.get(attempt.id)
    if (original_attempt is None or original_attempt.agent != pool.owner
            or original_attempt.task_id != attempt.task_id
            or original_attempt.workspaces != attempt.workspaces
            or any(slot['attempt'] != attempt.id or slot['state'] != 'leased'
                   or slot['path'] not in attempt.workspaces for slot in slots)
            or len({row['repo'] for row in sources}) != len(sources)):
        raise InventoryError('source task/owner/lease binding differs')
    task_binding = None

    def validate():
        nonlocal task_binding
        try:
            fresh = runner.mesh.me()
            fresh = fresh.get('agent', fresh)
            value = fresh.get('repository_access')
            grant = repo_access.parse(value) if value is not None else None
            if fresh.get('id') != runner.agent_id or grant != expected or runner.access.current != expected:
                raise InventoryError('admission changed; refresh the current grant and retry')
            saved = store.mark(pool.owner, repo_access.STORE_TASK, repo_access.STORE_KEY)
            if expected is None:
                if saved and saved[0]:
                    raise InventoryError('persisted admission changed')
                _validate_legacy_config(runner)
            elif not saved or repo_access.parse(json.loads(saved[0])) != expected:
                raise InventoryError('persisted admission changed')
            if any(target is not None for target in _legacy_names(runner, sources).values()):
                raise InventoryError('repository still admitted; refresh the pool before retrying')
            if grant is not None and any(grant.allows(specs[row['repo']].project) for row in sources):
                raise InventoryError('repository still admitted; refresh the pool before retrying')
            task = runner._task(attempt.task_id)
            if not task or task.get('id') != attempt.task_id:
                raise InventoryError('source task unavailable')
            binding = [task.get(k) for k in ('id', 'assignee_id', 'status_id', 'updated_at')]
            if task_binding is not None and binding != task_binding:
                raise InventoryError('task owner/status changed; retry from its current owner')
            task_binding = binding
            required = required_repositories(runner.mesh.vcs_links(attempt.task_id))
            for row in sources:
                if clone_identity(specs[row['repo']], pool.env) in required:
                    raise InventoryError(f"{row['repo']}: required by a live VCS link")
            if group_alive(attempt.pid, attempt.stamp):
                raise InventoryError('writer group still alive; stop the original writer before retrying')
        except (MeshError, OSError, ValueError, KeyError, TypeError) as exc:
            raise InventoryError('fresh admission/VCS proof unavailable') from exc

    # Resolve before taking locks, then repeat under them before reading any source bytes.
    _legacy_names(runner, sources)
    with ExitStack() as locks:
        for name in sorted({row['repo'] for row in sources}):
            locks.enter_context(base_lock(specs[name].base))
        locks.enter_context(_IO_LOCK)
        pool._maintenance_guard(attempt.id)
        validate()
        live = {}
        for row in sources:
            name, path = row['repo'], Path(row['source'])
            spec = specs[name]
            if why := pool._admin_reason(path, spec):
                raise InventoryError(f'{name}: source admin binding differs: {why}')
            fp = fingerprint(path, submodule_plan(path))
            base = git(path, 'rev-parse', f'{spec.remote}/{spec.branch}', env=pool.env)
            prove_detachable({'fingerprint': fp, 'base_sha': base})
            if git(path, 'ls-files', '--others', '--ignored', '--exclude-standard', env=pool.env):
                raise InventoryError(f'{name}: ignored work prevents proving cleanliness')
            live[name] = fp, base
        captures = []
        metadata = runner._suspend_metadata(attempt)
        for row in sources:
            name, path = row['repo'], Path(row['source'])
            old = next((r for r in original_rows if r['repo'] == name), None)
            key = 'withdrawn-' + hashlib.sha256(
                json.dumps([pool.owner, attempt.id, name, str(path)], separators=(',', ':')).encode()).hexdigest()
            cp = Path(old['checkpoint']) if old else checkpoints.root / key
            if old and (old['phase'] not in ('verified', 'releasing') or old['source'] != str(path)):
                raise InventoryError(f'{name}: existing journal binding differs')
            if cp.parent != checkpoints.root or cp.is_symlink():
                raise InventoryError(f'{name}: snapshot owner/path differs')
            if not cp.exists():
                cp = checkpoints.create(key, path, {**metadata, 'repo': name, 'attempt': attempt.id,
                    'base_sha': live[name][1], 'branch': git(path, 'symbolic-ref', '-q', 'HEAD',
                                                          check=False, env=pool.env)})
            manifest = checkpoints.read(cp)
            meta = manifest.get('metadata', {})
            if (manifest.get('source') != str(path) or meta.get('task') != attempt.task_id
                    or meta.get('attempt') != attempt.id or meta.get('repo') != name
                    or sorted(meta.get('workspaces', [])) != sorted(attempt.workspaces)):
                raise InventoryError(f'{name}: snapshot task/owner/source binding differs')
            checkpoints.preflight(cp)
            prove_detachable(manifest)
            if manifest['fingerprint'] != live[name][0]:
                raise InventoryError(f'{name}: snapshot differs from the original source')
            captures.append((name, cp, path, manifest_digest(cp)))
        store.db.execute('BEGIN IMMEDIATE')
        try:
            pool._assert_admitted()
            if store.db.execute("SELECT 1 FROM maintenance_windows WHERE state='held' AND attempt=?",
                                (attempt.id,)).fetchone():
                raise MaintenanceHeld('maintenance window held; workspace untouched')
            if store.get(attempt.id) != original_attempt:
                raise InventoryError('attempt binding changed during capture')
            current_rows = [dict(r) for r in store.db.execute(
                'SELECT * FROM workspace_checkpoints WHERE owner=? AND attempt=? ORDER BY repo',
                (pool.owner, attempt.id))]
            if current_rows != original_rows:
                raise InventoryError('source journal changed during capture')
            for slot in slots:
                current = store.db.execute('SELECT * FROM slots WHERE path=?', (slot['path'],)).fetchone()
                if current is None or dict(current) != slot:
                    raise InventoryError('source lease changed during capture')
            validate()
            for name, cp, path, digest in captures:
                if (manifest_digest(cp) != digest
                        or fingerprint(path, submodule_plan(path)) != live[name][0]):
                    raise InventoryError(f'{name}: source/snapshot changed during capture')
                store.db.execute('INSERT OR REPLACE INTO workspace_checkpoints VALUES(?,?,?,?,?,?,?)',
                                 (pool.owner, attempt.id, name, str(cp), str(path), 'released', ''))
                # The withdrawn worktree is preserved byte for byte and is never offered as a fresh lease.
                pool._set(path, name, 'held', note=f'withdrawn repository; preserved checkpoint {cp.name}')
            receipt = {'version': 1, 'owner': pool.owner, 'task': attempt.task_id, 'attempt': attempt.id,
                       'access': runner.access.stamp(), 'sources': [[n, str(c), str(p), d]
                                                                  for n, c, p, d in captures]}
            store.mark(pool.owner, attempt.task_id, f'withdrawn_capture:{attempt.id}',
                       json.dumps(receipt, sort_keys=True))
            store.event(attempt.id, 'withdrawn_lease_preserved', json.dumps(receipt, sort_keys=True))
            store.db.execute('COMMIT')
        except BaseException:
            if store.db.in_transaction:
                store.db.execute('ROLLBACK')
            raise
    return [str(cp) for _, cp, _, _ in captures]
