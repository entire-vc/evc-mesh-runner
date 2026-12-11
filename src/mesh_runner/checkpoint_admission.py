"""Resolve ownership snapshots into the currently granted host inventory before adoption."""
import hashlib
import os
import re
import stat
from pathlib import Path
from urllib.parse import urlsplit

from . import repo_access
from .workspace import InventoryError, OwnershipAdmissionRefused, WorkspaceError, git


def clone_identity(spec, env=None):
    """Observe the selected remote, including its host; never fall back to origin or a showcase."""
    try:
        url = git(spec.base, 'remote', 'get-url', spec.remote, env=env)
        if '://' not in url:
            match = re.fullmatch(r'(?:[^@/]+@)?([^:/]+):([^/].*)', url)
            if not match or url.startswith('/'):
                return None
            url = 'ssh://' + match[1] + '/' + match[2]
        parts = urlsplit(url)
        if parts.scheme not in ('http', 'https', 'ssh') or parts.query or parts.fragment:
            return None
        # Host inventory identities omit Git transport ports (SSH and HTTPS reach one forge).
        host = parts.hostname or ''
        return repo_access.identity('github' if host == 'github.com' else 'gitlab', host, parts.path)
    except (WorkspaceError, ValueError):
        return None


def repository_names(rows, configured, admitted, checkpoints, registered, env=None, *, access=None):
    """A one-to-one binding, with no snapshot, journal, slot or permission changes.

    Only configured clones supply old identities. A matching remote is evidence of identity,
    never a grant: every destination must already be in the admitted host inventory.
    """
    sources = {spec.name: spec for spec in configured}
    names = {row['repo'] for row in rows}
    for row in rows:
        try:
            metadata = checkpoints.read(Path(row['checkpoint'])).get('metadata', {})
            name = metadata.get('repo') if isinstance(metadata, dict) else None
        except WorkspaceError as e:
            raise InventoryError(f"ownership checkpoint: {row['repo']}: snapshot unreadable; "
                                 'recover the original snapshot before retrying') from e
        if not isinstance(name, str) or not name:
            raise InventoryError(f"ownership checkpoint: {row['repo']}: missing snapshot repository identity; "
                                 'recover the original snapshot before retrying')
        if name != row['repo']:
            raise InventoryError(f"ownership checkpoint: {row['repo']}: snapshot repository binding differs; "
                                 'recover the original journal/manifest binding before retrying')
        names.add(name)
    bindings, observed = {}, {}
    def identity(spec):
        if spec not in observed:
            observed[spec] = clone_identity(spec, env)
        return observed[spec]
    for name in sorted(names):
        source = sources.get(name)
        ident = identity(source) if source else None
        declared = {spec.project for spec in configured if spec.name == name and spec.project}
        if declared and declared != {ident}:
            raise InventoryError(f'ownership checkpoint: {name}: configured repository identity differs; '
                                 'restore the canonical inventory binding before retrying')
        candidates = [spec for spec in admitted if ident is not None and spec.project == ident]
        if not candidates:
            if (access is not None and ident is not None and not access.allows(ident)
                    and (not source.project or source.project == ident)):
                # This is a proposed separation, not permission to drop a journal row.
                # The handover must prove the snapshot clean and ancillary before committing it.
                bindings[name] = None
                continue
            raise OwnershipAdmissionRefused(
                f'ownership checkpoint: {name}: repository no longer admitted; '
                'restore an admitted inventory binding before retrying')
        primaries = [spec for spec in candidates if not spec.pool_alias_of]
        if (len(primaries) != 1 or any(spec.pool_alias_of and spec.pool_alias_of != primaries[0].name
                                      for spec in candidates)):
            raise InventoryError(f'ownership checkpoint: {name}: ambiguous repository identity; '
                                 'restore one canonical inventory binding before retrying')
        target = next((spec for spec in candidates if spec.name == name), primaries[0])
        actual = registered.get(target.name)
        if identity(target) != ident or actual is None or identity(actual) != ident:
            raise InventoryError(f'ownership checkpoint: {name}: inventory clone identity differs; '
                                 'restore the admitted clone binding before retrying')
        bindings[name] = target.name
    retained = [bindings[row['repo']] for row in rows if bindings[row['repo']] is not None]
    if len(set(retained)) != len(retained):
        raise InventoryError('ownership checkpoint: ' + ', '.join(sorted(names)) +
                             ': multiple source pools resolve to one repository; '
                             'restore an unambiguous inventory before retrying')
    clones = {}
    for name in set(retained):
        spec = registered[name]
        common = Path(git(spec.base, 'rev-parse', '--path-format=absolute', '--git-common-dir', env=env)).resolve()
        if common in clones:
            raise InventoryError(f'ownership checkpoint: {clones[common]}, {name}: '
                                 'separate pools share one Git clone; restore independent clones before retrying')
        clones[common] = name
    return bindings


def read_required_repositories(mesh, task_id):
    links, complete = mesh.vcs_links_for_checkout(task_id)
    if not complete:
        raise InventoryError('VCS scope incomplete; restore the full typed VCS link response before retrying')
    return required_repositories(links)


def required_repositories(links):
    """Live typed VCS links are requirements, including links on another forge."""
    result = set()
    for link in links:
        if link.get('link_type') not in ('pr', 'pull_request', 'mr', 'merge_request'):
            continue
        if str(link.get('status') or '').lower() in ('merged', 'closed'):
            continue
        parts = urlsplit(str(link.get('url') or ''))
        match = re.fullmatch(r'/(.+?)/-/merge_requests/\d+/?', parts.path)
        provider = 'gitlab'
        if not match and parts.hostname == 'github.com':
            match = re.fullmatch(r'/(.+?)/pull/\d+/?', parts.path)
            provider = 'github'
        if not match or parts.scheme not in ('http', 'https'):
            raise InventoryError('ownership checkpoint: VCS requirement unknown; repair typed VCS links')
        result.add(repo_access.identity(provider, parts.netloc, match[1]))
    return result


def _slim_ancestor(manifest, head, base, canonical, env):
    bundle = manifest.get('bundle')
    stored = manifest.get('stored_bytes')
    if (canonical is None or not canonical.project
            or not isinstance(base, str) or not re.fullmatch(r'(?:[0-9a-f]{40}|[0-9a-f]{64})', base)
            or not isinstance(head, str) or len(head) != len(base) or not re.fullmatch(r'[0-9a-f]+', head)
            or not isinstance(bundle, dict) or bundle.get('mode') != 'none'
            or bundle.get('base') != base or bundle.get('has_head') is not False
            or type(stored) is not int or stored != 0
            or manifest.get('delta') != {'files': [], 'deleted': [], 'dirs': []}
            or manifest.get('submodules')):
        return False
    if clone_identity(canonical, env) != canonical.project:
        return False
    # Read only the operator clone's local commit graph, without replacement commits,
    # grafted parents, or a fetch for missing objects.
    proof_env = dict(os.environ if env is None else env, GIT_GRAFT_FILE=os.devnull,
                     GIT_NO_LAZY_FETCH='1', GIT_ALLOW_PROTOCOL='')
    try:
        git(canonical.base, '--no-replace-objects', 'merge-base', '--is-ancestor', head, base,
            env=proof_env, recover_locks=False, timeout=5)
    except WorkspaceError:
        return False
    return True


def prove_detachable(manifest, *, canonical=None, env=None):
    """No fresh lease is allowed to hide work in the separated snapshot.

    A slim snapshot without payload may lag behind the captured base if the canonical
    host clone proves the captured head is its ancestor.
    Full and slim snapshots use the same captured Git fingerprint; preflight verifies stored bytes.
    Excluded/ignored payload and populated submodules cannot prove this narrower contract.
    """
    fp = manifest['fingerprint']
    empty = hashlib.sha256(b'').hexdigest()
    head = fp.get('head')
    base = manifest.get('base_sha')
    if (not isinstance(head, str) or not re.fullmatch(r'[0-9a-f]{40,64}', head)
            or any(fp.get(k) != empty for k in ('status', 'staged', 'unstaged'))
            or manifest.get('excludes') or manifest.get('ignored')
            or fp.get('submodules')
            or any(s.get('populated') is not False for s in manifest.get('submodules', []))
            or any(len(v) > 2 and v[0] == 'dir' and v[2] == 'repo' for v in fp['tree'].values())
            or (head != base and not _slim_ancestor(manifest, head, base, canonical, env))):
        raise OwnershipAdmissionRefused(
            'snapshot cleanliness unproven; recover its work under an authorized repository grant before retrying')
    delta = manifest.get('delta')
    if delta is not None and (not isinstance(delta, dict)
                             or any(delta.get(k) != [] for k in ('files', 'deleted', 'dirs'))):
        raise OwnershipAdmissionRefused(
            'snapshot contains work; recover it under an authorized repository grant before retrying')


def _legacy_source_bound(pool, row, spec):
    source = Path(row['source'])
    if source.parent != pool.root / row['repo']:
        return False
    try:
        mode = source.lstat().st_mode
    except FileNotFoundError:
        # A detached row is a retry of the same handover. Adoption validates its
        # receipt, manifest bindings and stored bytes before updating the journal.
        if row.get('phase') not in ('released', 'detached'):
            raise
        checkpoints = pool._checkpoints()
        path = Path(row['checkpoint'])
        if path.parent != checkpoints.root or path.is_symlink():
            return False
        manifest = checkpoints.read(path)
        if _slim_ancestor(manifest, manifest['fingerprint'].get('head'),
                          manifest.get('base_sha'), spec, pool.env):
            return True
        raise
    return (not stat.S_ISLNK(mode)
            and _git_common_dir(spec.base, pool.env) == _git_common_dir(source, pool.env))


def _legacy_names(runner, rows):
    """Use legacy lane names for retained clones, canonical inventory for a removed clone."""
    admitted = {spec.name: spec for spec in runner.lane_repos}
    inventory = {spec.name: spec for spec in runner.cfg.host_repositories}
    pool = runner.pool
    retained_projects = {clone_identity(spec, pool.env) for spec in admitted.values()}
    names = {}
    for row in rows:
        name = row['repo']
        if name in admitted and pool.repos.get(name) == admitted[name]:
            names[name] = name
            continue
        spec = inventory.get(name)
        identity = clone_identity(spec, pool.env) if spec else None
        if (name in admitted or name in pool.repos or identity is None or spec.project != identity
                or identity in retained_projects):
            raise OwnershipAdmissionRefused(
                f'ownership checkpoint: {name}: repository no longer admitted; '
                'recover an unambiguous canonical inventory binding')
        try:
            bound = _legacy_source_bound(pool, row, spec)
        except (OSError, WorkspaceError) as e:
            raise InventoryError(f'ownership checkpoint: {name}: source clone binding unavailable; '
                                 'recover the original canonical worktree binding before retrying') from e
        if not bound:
            raise InventoryError(f'ownership checkpoint: {name}: source clone binding differs; '
                                 'recover the original canonical worktree binding before retrying')
        names[name] = None
    return names


def _git_common_dir(path, env):
    return Path(git(path, 'rev-parse', '--path-format=absolute', '--git-common-dir', env=env)).resolve()


def _validate_legacy_config(runner):
    from .config import ConfigError, load

    if runner.cfg.source is None:
        raise InventoryError('legacy repository config unavailable')
    try:
        fresh = load(runner.cfg.source)
    except (ConfigError, OSError, ValueError) as e:
        raise InventoryError('legacy repository config unreadable') from e
    lanes = [agent for agent in fresh.agents if agent.name == runner.agent.name]
    if (len(lanes) != 1 or lanes[0].repos != runner.lane_repos
            or fresh.host_repositories != runner.cfg.host_repositories):
        raise InventoryError('legacy repository config changed; refresh the current configuration and retry')
