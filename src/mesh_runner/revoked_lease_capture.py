"""Preserve stopped, clean withdrawn leases without issuing or modifying their worktrees."""
import hashlib
import json
from contextlib import ExitStack
from pathlib import Path

from . import repo_access
from .adapters.base import group_alive
from .checkpoint import _IO_LOCK, fingerprint, manifest_digest, submodule_plan
from .checkpoint_admission import _legacy_names, _validate_legacy_config, prove_detachable, read_required_repositories
from .mesh import MeshError
from .workspace import CheckpointSuspendError, InventoryError, MaintenanceHeld, WorkspaceError, base_lock, git


def _validate_withdrawn(runner, attempt, sources, expected):
    pool, store = runner.pool, runner.store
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
    specs = {spec.name: spec for spec in runner.cfg.host_repositories}
    required = read_required_repositories(runner.mesh, attempt.task_id)
    for row in sources:
        name = row['repo']
        project = specs[name].project  # _legacy_names bound this project to the original clone.
        if grant is not None and grant.allows(project):
            raise InventoryError(f'{name}: repository still admitted; refresh the pool before retrying')
        if project in required:
            raise InventoryError(f'{name}: required by a live VCS link')
    if group_alive(attempt.pid, attempt.stamp):
        raise InventoryError('writer group still alive; stop the original writer before retrying')
    task = runner._task(attempt.task_id)
    if not task or task.get('id') != attempt.task_id:
        raise InventoryError('source task unavailable')
    return task


def capture(runner, attempt, slots):
    names = ', '.join(sorted(slot['pool'].split('/', 1)[1] for slot in slots))
    try:
        return _capture(runner, attempt, slots)
    except MaintenanceHeld:
        raise
    except (WorkspaceError, OSError, ValueError, KeyError, TypeError) as exc:
        raise InventoryError(f'checkpoint: {names}: {exc}; leases retained; '
                             'recover the original binding or preserve work with its authorized owner') from exc


def _separation_source(checkpoints, attempt, row, archive):
    name = row['repo']
    cp = Path(row['checkpoint'])
    if cp.parent != checkpoints.root or cp.is_symlink():
        raise InventoryError(f'{name}: snapshot owner/path differs')
    try:
        digest = manifest_digest(cp)
    except OSError as exc:
        raise InventoryError(f'{name}: snapshot manifest unavailable') from exc
    source = [str(cp), row['source'], digest]
    if name in archive and archive[name] != source:
        raise InventoryError(f'{name}: archive snapshot path, source or manifest digest differs')
    manifest = checkpoints.read(cp, expected_sha256=digest)
    metadata = manifest.get('metadata', {})
    if (not isinstance(metadata, dict) or metadata.get('task') != attempt.task_id
            or metadata.get('attempt') != attempt.id or metadata.get('repo') != name
            or manifest.get('source') != row['source']
            or (name not in archive and sorted(metadata.get('workspaces', [])) != sorted(attempt.workspaces))):
        raise InventoryError(f'{name}: snapshot task/attempt/source differs')
    checkpoints.preflight(cp)
    prove_detachable(manifest)
    return source


def separate_for_resume(runner, attempt):
    """Keep the verified archive and resume this attempt with its admitted workspaces."""
    pool, store = runner.pool, runner.store
    journal = pool._checkpoint_rows(attempt.id, include_archived=True)
    archived = [row for row in journal if row['phase'] == 'detached' and row['target'] == attempt.id]
    archived_names = {row['repo'] for row in archived}
    readmitted = archived_names & pool.repos.keys()
    if readmitted:
        raise InventoryError(f"checkpoint: {', '.join(sorted(readmitted))}: archived for this attempt; "
                             'return the task through a new ownership handback to lease it again')
    rows = [row for row in journal if row not in archived]
    excluded = {row['repo'] for row in rows if row['repo'] not in pool.repos}
    leased = {Path(path).parent.name for path in pool.leased_paths(attempt.id)}
    names = excluded | (leased - pool.repos.keys())
    if leased & archived_names:
        raise InventoryError(f"checkpoint: {', '.join(sorted(leased & archived_names))}: archived source still leased; "
                             'reconcile the original lease before retrying')
    archive_key = f'withdrawn_archive:{attempt.id}'
    if not names and not archived and not store.mark(pool.owner, attempt.task_id, archive_key):
        return
    try:
        if names and (leased & names or leased - {row['repo'] for row in rows}
                      or any(row['phase'] in ('verified', 'releasing') for row in rows)):
            if group_alive(attempt.pid, attempt.stamp):
                raise InventoryError('writer group still alive; stop the original writer before retrying')
            runner._suspend_workspaces(attempt, 'resume')
        checkpoints = pool._checkpoints()
        expected = runner.access.current
        key = f'withdrawn_capture:{attempt.id}'
        with _IO_LOCK:
            pool._maintenance_guard(attempt.id)
            store.db.execute('BEGIN IMMEDIATE')
            try:
                pool._assert_admitted()
                if store.db.execute("SELECT 1 FROM maintenance_windows WHERE state='held' AND attempt=?",
                                    (attempt.id,)).fetchone():
                    raise MaintenanceHeld('maintenance window held; workspace untouched')
                current = store.get(attempt.id)
                if (current != attempt or attempt.state != 'ready'
                        or attempt.agent != pool.owner or (names and pool.leased_to(attempt.id))):
                    raise InventoryError('source attempt/owner/lease changed')
                journal = pool._checkpoint_rows(attempt.id, include_archived=True)
                if archived != [row for row in journal if row['phase'] == 'detached'
                                and row['target'] == attempt.id]:
                    raise InventoryError('archive journal changed; recover the original journal')
                raw = store.mark(pool.owner, attempt.task_id, archive_key)
                archive = json.loads(raw[0]) if raw else {}
                if not isinstance(archive, dict):
                    raise InventoryError('archive receipt differs; recover the original journal and snapshot')
                if mismatch := set(archive) ^ archived_names:
                    raise InventoryError(f"{', '.join(sorted(mismatch))}: archive receipt differs; "
                                         'recover the original journal and snapshot')
                if archived:
                    paths = set(attempt.workspaces) | set(pool.leased_paths(attempt.id))
                    if archived_names & {Path(path).parent.name for path in paths}:
                        raise InventoryError('archive source is still attached to this attempt')
                rows = [row for row in journal if row not in archived]
                withdrawn = [row for row in rows if row['repo'] in names]
                if names and (names != {row['repo'] for row in withdrawn} or len(withdrawn) == len(rows)
                        or sorted(row['source'] for row in rows) != sorted(attempt.workspaces)
                        or any(row['phase'] != 'released' for row in rows)):
                    raise InventoryError('suspended inventory differs; recover the original journal')
                checked = {row['repo']: _separation_source(checkpoints, attempt, row, archive)
                           for row in archived + withdrawn}
                if withdrawn:
                    raw = store.mark(pool.owner, attempt.task_id, key)
                    receipt = {'version': 1, 'owner': pool.owner, 'task': attempt.task_id,
                               'attempt': attempt.id, 'access': runner.access.stamp(),
                               'sources': [[row['repo'], *checked[row['repo']]] for row in withdrawn]}
                    if not raw or json.loads(raw[0]) != receipt:
                        raise InventoryError('capture receipt differs; recover the original lease binding')
                task = _validate_withdrawn(runner, attempt, archived + withdrawn, expected)
                if not runner._still_ours(task, attempt.mode):
                    raise InventoryError('task owner/status changed; return the task to its owner before retrying')
                for name, (cp, _, digest) in checked.items():
                    if manifest_digest(Path(cp)) != digest:
                        raise InventoryError(f'{name}: snapshot changed during validation')
                if withdrawn:
                    _commit_separation(runner, current, withdrawn, checked, archive_key, receipt)
                store.db.execute('COMMIT')
                attempt.workspaces = current.workspaces
                attempt.updated_at = current.updated_at
            except BaseException:
                if store.db.in_transaction:
                    store.db.execute('ROLLBACK')
                raise
    except (CheckpointSuspendError, MaintenanceHeld):
        raise
    except (WorkspaceError, MeshError, OSError, ValueError, KeyError, TypeError) as exc:
        repositories = ', '.join(sorted(names | archived_names))
        site = f'checkpoint: {repositories}' if repositories else 'checkpoint'
        raise InventoryError(f'{site}: {exc}; '
                             'recover the original binding or preserve work with its authorized owner') from exc


def _commit_separation(runner, attempt, withdrawn, checked, archive_key, receipt):
    pool, store = runner.pool, runner.store
    for row in withdrawn:
        store.db.execute("UPDATE workspace_checkpoints SET phase='detached', target=? "
                         'WHERE owner=? AND attempt=? AND repo=?',
                         (attempt.id, pool.owner, attempt.id, row['repo']))
    excluded_paths = {row['source'] for row in withdrawn}
    paths = [path for path in attempt.workspaces if path not in excluded_paths]
    if not store.update(attempt, expect='ready', workspaces=paths):
        raise InventoryError('attempt changed before publishing the admitted inventory')
    # Diagnostic events can be truncated. Keep the complete pins with the journal transaction.
    store.mark(pool.owner, attempt.task_id, archive_key, json.dumps(checked, sort_keys=True))
    store.event(attempt.id, 'withdrawn_lease_detached', json.dumps(receipt, sort_keys=True))


def _capture_base(path, spec, head, *, owner_ready, env):
    base = git(path, 'rev-parse', f'{spec.remote}/{spec.branch}', env=env)
    if head == base or not owner_ready:
        return base
    if git(path, 'rev-parse', '--abbrev-ref', 'HEAD', env=env) != 'HEAD':
        return base
    # A local branch or symbolic alias cannot establish that this detached commit was published.
    refs = git(path, '--no-replace-objects', 'for-each-ref', '--format=%(refname) %(symref)',
               f'--contains={head}', f'refs/remotes/{spec.remote}/', env=env)
    if any(not ref.partition(' ')[2] for ref in refs.splitlines()):
        return head
    return base


def _capture(runner, attempt, slots):
    pool, store = runner.pool, runner.store
    checkpoints = pool._checkpoints()
    expected = runner.access.current
    sources = [{'repo': slot['pool'].split('/', 1)[1], 'source': slot['path']} for slot in slots]
    specs = {spec.name: spec for spec in runner.cfg.host_repositories}
    original_rows = pool._checkpoint_rows(attempt.id, include_archived=True)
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
            task = _validate_withdrawn(runner, attempt, sources, expected)
            binding = [task.get(k) for k in ('id', 'assignee_id', 'status_id', 'updated_at')]
            if task_binding is not None and binding != task_binding:
                raise InventoryError('task owner/status changed; retry from its current owner')
            task_binding = binding
            return task
        except (MeshError, OSError, ValueError, KeyError, TypeError) as exc:
            raise InventoryError('fresh admission/VCS proof unavailable') from exc

    # Resolve before taking locks, then repeat under them before reading any source bytes.
    _legacy_names(runner, sources)
    with ExitStack() as locks:
        for name in sorted({row['repo'] for row in sources}):
            locks.enter_context(base_lock(specs[name].base))
        locks.enter_context(_IO_LOCK)
        pool._maintenance_guard(attempt.id)
        task = validate()
        owner_ready = (original_attempt.state == 'ready' and original_attempt.mode == 'work'
                       and runner._still_ours(task, original_attempt.mode))
        live = {}
        for row in sources:
            name, path = row['repo'], Path(row['source'])
            spec = specs[name]
            if why := pool._admin_reason(path, spec):
                raise InventoryError(f'{name}: source admin binding differs: {why}')
            fp = fingerprint(path, submodule_plan(path))
            base = _capture_base(path, spec, fp['head'], owner_ready=owner_ready, env=pool.env)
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
            if (not isinstance(meta, dict) or manifest.get('source') != str(path)
                    or meta.get('task') != attempt.task_id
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
            current_rows = pool._checkpoint_rows(attempt.id, include_archived=True)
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
                       'access': runner.access.stamp(), 'sources': sorted([n, str(c), str(p), d]
                                                                         for n, c, p, d in captures)}
            store.mark(pool.owner, attempt.task_id, f'withdrawn_capture:{attempt.id}',
                       json.dumps(receipt, sort_keys=True))
            store.event(attempt.id, 'withdrawn_lease_preserved', json.dumps(receipt, sort_keys=True))
            store.db.execute('COMMIT')
        except BaseException:
            if store.db.in_transaction:
                store.db.execute('ROLLBACK')
            raise
    return [str(cp) for _, cp, _, _ in captures]
