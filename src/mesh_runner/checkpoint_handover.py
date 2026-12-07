"""Serialized, retryable separation of clean snapshots outside the current grant."""
import json
from pathlib import Path

from .checkpoint import _IO_LOCK, manifest_digest
from .checkpoint_admission import prove_detachable
from .store import OPEN
from .workspace import InventoryError, OwnershipAdmissionRefused, MaintenanceHeld, WorkspaceError


def adopt_reduced(pool, previous_id, attempt_id, names, validate):
    # Compaction/cleanup share this lock. The selected bytes stay fixed through journal commit.
    with _IO_LOCK:
        return _adopt_reduced_locked(pool, previous_id, attempt_id, names, validate)


def _adopt_reduced_locked(pool, previous_id, attempt_id, names, validate):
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
                if names[repo] is None:
                    prove_detachable(manifest)
                else:
                    if row['phase'] == 'detached' or names[repo] not in pool.repos:
                        raise InventoryError('detached snapshot cannot regain admission through a retry')
                    rows.append({**row, 'repo': names[repo]})
                if manifest_digest(path) != digest:
                    raise InventoryError('snapshot changed during validation')
                sources.append([repo, str(path), row['source'], digest])
            except OwnershipAdmissionRefused as e:
                raise OwnershipAdmissionRefused(f'ownership checkpoint: {repo}: {e}') from e
            except (WorkspaceError, OSError, ValueError, KeyError, TypeError) as e:
                raise InventoryError(f'ownership checkpoint: {repo}: {e}; '
                                     'recover the bound original snapshot before retrying') from e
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
        pool.store.mark(pool.owner, current.task_id, key, json.dumps(receipt, sort_keys=True))
        if not saved:
            pool.store.event(attempt_id, 'ownership_checkpoint_separated', json.dumps(receipt, sort_keys=True))
        pool.store.db.execute('COMMIT')
    except BaseException:
        if pool.store.db.in_transaction:
            pool.store.db.execute('ROLLBACK')
        raise
    return pool._checkpoint_rows(attempt_id)
