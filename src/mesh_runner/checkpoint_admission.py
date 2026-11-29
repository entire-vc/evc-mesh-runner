"""Resolve ownership snapshots into the currently granted host inventory before adoption."""
import re
from pathlib import Path
from urllib.parse import urlsplit

from . import repo_access
from .workspace import InventoryError, WorkspaceError, git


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


def repository_names(rows, configured, admitted, checkpoints, registered, env=None):
    """A one-to-one binding, with no snapshot, journal, slot or permission changes.

    Only configured clones supply old identities. A matching remote is evidence of identity,
    never a grant: every destination must already be in the admitted host inventory.
    """
    sources = {spec.name: spec for spec in configured}
    names = {row['repo'] for row in rows}
    for row in rows:
        name = checkpoints.read(Path(row['checkpoint'])).get('metadata', {}).get('repo')
        if not isinstance(name, str) or not name:
            raise InventoryError('ownership checkpoint: missing repository identity')
        names.add(name)
    bindings, observed = {}, {}
    def identity(spec):
        if spec not in observed:
            observed[spec] = clone_identity(spec, env)
        return observed[spec]
    for name in sorted(names):
        source = sources.get(name)
        ident = identity(source) if source else None
        candidates = [spec for spec in admitted if ident is not None and spec.project == ident]
        if not candidates:
            raise InventoryError('ownership checkpoint: repository no longer admitted')
        primaries = [spec for spec in candidates if not spec.pool_alias_of]
        if (len(primaries) != 1 or any(spec.pool_alias_of and spec.pool_alias_of != primaries[0].name
                                      for spec in candidates)):
            raise InventoryError('ownership checkpoint: ambiguous repository identity')
        target = next((spec for spec in candidates if spec.name == name), primaries[0])
        actual = registered.get(target.name)
        if identity(target) != ident or actual is None or identity(actual) != ident:
            raise InventoryError('ownership checkpoint: inventory clone identity differs')
        bindings[name] = target.name
    if len({bindings[row['repo']] for row in rows}) != len(rows):
        raise InventoryError('ownership checkpoint: multiple source pools resolve to one repository')
    clones = {}
    for name in {bindings[row['repo']] for row in rows}:
        spec = registered[name]
        common = Path(git(spec.base, 'rev-parse', '--path-format=absolute', '--git-common-dir', env=env)).resolve()
        if common in clones:
            raise InventoryError('ownership checkpoint: separate pools share one Git clone')
        clones[common] = name
    return bindings
