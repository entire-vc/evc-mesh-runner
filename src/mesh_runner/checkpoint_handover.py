"""Adopt snapshots after an owner returns and preserve those outside the current grant."""
import json
from pathlib import Path

from . import checkpoint_archive, local_canon, repo_access
from .checkpoint import _IO_LOCK, manifest_digest
from .checkpoint_admission import (
    clone_identity, _legacy_names, prove_detachable, repository_names, read_required_repositories,
    _validate_legacy_config,
)
from .mesh import MeshError
from .store import OPEN
from .workspace import InventoryError, OwnershipAdmissionRefused, MaintenanceHeld, WorkspaceError


def adopt_ownership(r, a, task, raw, note, source, source_rows):
    """Resolve the current forge inventory and commit any scoped local binding with the journal."""
    grants, local_specs, legacy = local_canon.prepare_handback(r, a, task, source, source_rows)
    forge_rows = [row for row in source_rows if row['repo'] not in local_specs]
    local_names = {name: name for name in local_specs}
    def configured():
        return [*r.cfg.host_repositories, *r.agent.repos]

    def resolve_forge(access):
        if access is not None:
            return repository_names(forge_rows, configured(), r.lane_repos, r.pool._checkpoints(),
                                    r.pool.repos, r.pool.env, access=access)
        if {row['repo'] for row in forge_rows} - {spec.name for spec in r.lane_repos}:
            return _legacy_names(r, forge_rows)
        return {}

    expected = r.access.current
    names = resolve_forge(expected)
    if set(local_names) & set(names.values()):
        raise OwnershipAdmissionRefused('ownership checkpoint: local canonical checkout conflicts with forge inventory')
    names.update(local_names)

    def bind_local(fresh_task):
        old = r.store.get(source.id) if legacy else source
        fresh = local_canon.prepare_handback(r, a, fresh_task, old, source_rows)
        if fresh != (grants, local_specs, legacy):
            raise OwnershipAdmissionRefused('ownership checkpoint: local canonical grant changed')
        if grants:
            local_canon.bind_handback(r, a, grants, source_rows)

    def fresh_access():
        fresh = r.mesh.me()
        fresh = fresh.get('agent', fresh)
        value = fresh.get('repository_access')
        grant = repo_access.parse(value) if value is not None else None
        if fresh.get('id') != r.agent_id or grant != expected or r.access.current != expected:
            raise InventoryError('admission changed; refresh the current grant and retry')
        saved = r.store.mark(r.agent.name, repo_access.STORE_TASK, repo_access.STORE_KEY)
        if expected is None:
            if saved and saved[0]:
                raise InventoryError('persisted admission changed; refresh the current grant and retry')
            _validate_legacy_config(r)
        elif not saved or repo_access.parse(json.loads(saved[0])) != expected:
            raise InventoryError('persisted admission changed; refresh the current grant and retry')
        return grant

    def fresh_task():
        current = r._task(a.task_id)
        if not r._still_ours(current, a.mode):
            raise InventoryError('task owner/status changed; return the task to its owner before retrying')
        if r.store.mark(r.agent.name, a.task_id, r.OWNERSHIP_LOSS) != raw:
            raise InventoryError('ownership note changed; retry from the current source')
        return current

    if legacy and (note.get('task') != a.task_id or note.get('lane') != r.agent.name
                   or sorted(note.get('workspaces', [])) != sorted(source.workspaces)):
        raise InventoryError('ownership checkpoint: loss note task/owner/snapshot binding differs')

    def recheck_legacy():
        if r.pool._checkpoint_rows(source.id) != source_rows:
            raise InventoryError('ownership checkpoint: source snapshot journal changed during adoption')

    adopt = None
    if any(name is None for name in names.values()):
        if (note.get('task') != a.task_id or note.get('lane') != r.agent.name or not source
                or sorted(note.get('workspaces', [])) != sorted(source.workspaces)):
            raise InventoryError('ownership checkpoint: loss note task/owner/snapshot binding differs; '
                                 'recover the original ownership note before retrying')
        def validate(commit=False):
            separated = ', '.join(sorted(k for k, v in names.items() if v is None))
            try:
                grant = fresh_access()
                current = fresh_task()
                required = read_required_repositories(r.mesh, a.task_id)
                specs = {spec.name: spec for spec in configured()}
                for name, target in names.items():
                    if target is not None:
                        continue
                    project = clone_identity(specs[name], r.pool.env)
                    if project is None:
                        raise InventoryError(f'{name}: source clone binding unavailable; '
                                             'recover the original canonical worktree binding before retrying')
                    if project in required:
                        raise OwnershipAdmissionRefused(
                            f'{name}: required by a live VCS link; '
                            'an authorized owner must recover the required repository', required=required)
                if {**resolve_forge(grant), **local_names} != names:
                    raise InventoryError('inventory binding changed; retry with the current inventory')
                if commit and (grants or legacy):
                    if legacy:
                        recheck_legacy()
                    bind_local(current)
                return r.access.stamp()
            except OwnershipAdmissionRefused as e:
                raise OwnershipAdmissionRefused(
                    f'ownership checkpoint: {separated}: {e}', required=e.required) from e
            except InventoryError as e:
                raise InventoryError(f'ownership checkpoint: {separated}: {e}') from e
            except (MeshError, OSError, ValueError, KeyError, TypeError) as e:
                raise InventoryError(f'ownership checkpoint: {separated}: fresh admission/VCS '
                                     f'proof unavailable; restore that evidence before retrying ({type(e).__name__})') from e
        validate()
        def adopt():
            return validate(commit=True)
    elif legacy:
        def adopt():
            try:
                fresh_access()
                recheck_legacy()
                bind_local(fresh_task())
            except (MeshError, OSError, ValueError, KeyError, TypeError) as e:
                raise InventoryError('ownership checkpoint: legacy admission proof unavailable') from e
    elif grants:
        def adopt():
            bind_local(fresh_task())
    r.pool.repos.update(local_specs)  # Pool metadata only. Adoption consumes the scoped grant.
    return r.pool.adopt_checkpoints(note['attempt'], a.id, repo_names=names, validate=adopt,
                                    detached_inventory=r.cfg.host_repositories)


def adopt_reduced(pool, previous_id, attempt_id, names, validate, detached_inventory, *, archive=None):
    # Compaction/cleanup share this lock. The selected bytes stay fixed through journal commit.
    with _IO_LOCK:
        canonical = {spec.name: spec for spec in detached_inventory}
        return _adopt_reduced_locked(pool, previous_id, attempt_id, names, validate, canonical, archive)


def _adopt_reduced_locked(pool, previous_id, attempt_id, names, validate, canonical, archive):
    if validate is None:
        raise InventoryError('ownership checkpoint: fresh admission validation required')
    checkpoints = pool._checkpoints()
    pool._maintenance_guard(previous_id)
    pool._maintenance_guard(attempt_id)
    pool.store.db.execute('BEGIN IMMEDIATE')
    try:
        pool._assert_admitted()
        # _maintenance_guard bootstraps its schema with executescript (an implicit commit).
        # Bootstrap above, then recheck the actual fence under this transaction without DDL.
        if pool.store.db.execute("SELECT 1 FROM maintenance_windows WHERE state='held' "
                                 'AND attempt IN (?,?)', (previous_id, attempt_id)).fetchone():
            raise MaintenanceHeld('maintenance window held; workspace untouched')
        previous, current = pool.store.get(previous_id), pool.store.get(attempt_id)
        if (not previous or not current or previous.id == current.id or previous.state != 'completed'
                or current.state not in ('starting', 'ready')
                or previous.agent != pool.owner or current.agent != pool.owner
                or previous.task_id != current.task_id or pool.leased_to(previous_id)):
            raise InventoryError('ownership checkpoint: source task/owner not completed; '
                                 'finish the original owner before retrying')
        original = pool._checkpoint_rows(previous_id)
        if (not original or set(names) != {r['repo'] for r in original}
                or len({r['checkpoint'] for r in original}) != len(original)
                or len(set(previous.workspaces)) != len(original)
                or sorted(r['source'] for r in original) != sorted(previous.workspaces)):
            raise InventoryError('ownership checkpoint: ' + ', '.join(sorted(names)) +
                                 ': incomplete source snapshot inventory; '
                                 'recover the original journal before retrying')
        if archive and any(name is not None for name in names.values()):
            raise InventoryError('ownership checkpoint: archive must seal the entire source generation')
        rows, sources = [], []
        for row in original:
            repo = row['repo']
            path = Path(row['checkpoint'])
            try:
                if path.parent != checkpoints.root or path.is_symlink():
                    raise InventoryError('snapshot owner/path differs')
                digest = manifest_digest(path)
                manifest = checkpoints.read(path)
                metadata = manifest.get('metadata', {})
                if (not isinstance(metadata, dict)
                        or metadata.get('task') != current.task_id or metadata.get('attempt') != previous_id
                        or metadata.get('repo') != repo or manifest.get('source') != row['source']):
                    raise InventoryError('snapshot task/attempt/repository binding differs')
                if row['phase'] not in ('released', 'transferred', 'detached'):
                    raise InventoryError('source snapshot not released')
                checkpoints.preflight(path)
                archived = None
                if archive:
                    archived = checkpoint_archive.entry(checkpoints.root, row, current.task_id, previous_id,
                                                        canonical.get(repo), archive[1], pool.env)
                elif names[repo] is None:
                    prove_detachable(manifest, canonical=canonical.get(repo), env=pool.env)
                else:
                    if row['phase'] == 'detached' or names[repo] not in pool.repos:
                        raise InventoryError('detached snapshot cannot regain admission through a retry')
                    rows.append({**row, 'repo': names[repo]})
                if manifest_digest(path) != digest:
                    raise InventoryError('snapshot changed during validation')
                sources.append([repo, str(path), row['source'], digest] if archived is None else archived)
            except OwnershipAdmissionRefused as e:
                raise OwnershipAdmissionRefused(f'ownership checkpoint: {repo}: {e}') from e
            except (WorkspaceError, OSError, ValueError, KeyError, TypeError) as e:
                raise InventoryError(f'ownership checkpoint: {repo}: {e}; '
                                     'recover the bound original snapshot before retrying') from e
        if archive and checkpoint_archive.digest(sources) != archive[0]:
            raise InventoryError('ownership checkpoint: archive generation digest differs')
        if len({r['repo'] for r in rows}) != len(rows):
            raise InventoryError('ownership checkpoint: ambiguous retained repositories')
        key = f'ownership_handover:{previous_id}'
        saved = pool.store.mark(pool.owner, current.task_id, key)
        try:
            receipt = json.loads(saved[0]) if saved and saved[0] else None
            if saved and (not isinstance(receipt, dict) or receipt.get('version') != 1
                          or not isinstance(receipt.get('target'), str)):
                raise ValueError()
        except (ValueError, TypeError):
            raise InventoryError('ownership checkpoint: transition receipt unreadable; '
                                 'recover its recorded binding before retrying') from None
        if receipt:
            if (receipt.get('names') != names or receipt.get('sources') != sources
                    or receipt.get('owner') != pool.owner or receipt.get('task') != current.task_id
                    or receipt.get('previous') != previous_id):
                raise InventoryError('ownership checkpoint: transition differs; '
                                     'restore its recorded admission and snapshots before retrying')
            if receipt['target'] != attempt_id:
                target = pool.store.get(receipt['target'])
                if target is None or target.state in OPEN or pool.leased_to(target.id):
                    raise InventoryError(f"ownership checkpoint: transition owned by {receipt['target']}; "
                                         'finish that attempt before retrying')
        elif any(row['phase'] == 'detached' for row in original):
            raise InventoryError('ownership checkpoint: detached snapshot has no transition receipt; '
                                 'recover its recorded binding before retrying')
        existing = pool._checkpoint_rows(attempt_id)
        signature = lambda items: sorted((r['repo'], r['checkpoint'], r['source']) for r in items)
        if existing and signature(existing) != signature(rows):
            raise InventoryError('ownership checkpoint: target journal differs; recover the recorded transition')
        # This second fresh observation occurs inside the write transaction, after all byte checks.
        # Concurrent journal writers cannot change the source/target binding between it and commit.
        access = validate()
        if not existing:
            for row in rows:
                pool.store.db.execute('INSERT INTO workspace_checkpoints VALUES(?,?,?,?,?,?,?)',
                    (pool.owner, attempt_id, row['repo'], row['checkpoint'], row['source'], 'released', ''))
            if not pool.store.update(current, workspaces=[r['source'] for r in rows]):
                raise InventoryError('ownership checkpoint: target attempt disappeared')
        for row in original:
            pool.store.db.execute('UPDATE workspace_checkpoints SET phase=? '
                                  'WHERE owner=? AND attempt=? AND repo=?',
                ('detached' if names[row['repo']] is None else 'transferred',
                 pool.owner, previous_id, row['repo']))
        receipt = {'version': 1, 'owner': pool.owner, 'task': current.task_id, 'previous': previous_id,
                   'target': attempt_id, 'names': names, 'sources': sources, 'access': access}
        if archive:
            receipt['archive_sha256'] = archive[0]
        pool.store.mark(pool.owner, current.task_id, key, json.dumps(receipt, sort_keys=True))
        if not saved:
            pool.store.event(attempt_id, 'ownership_checkpoint_separated', json.dumps(receipt, sort_keys=True))
        pool.store.db.execute('COMMIT')
    except BaseException:
        if pool.store.db.in_transaction:
            pool.store.db.execute('ROLLBACK')
        raise
    return pool._checkpoint_rows(attempt_id)
