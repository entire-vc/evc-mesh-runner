"""Supported release launch/rollback boundary; direct old-code invocation bypasses it.

The guard owns the existing singleton through exec. Same exact activated target
may restart to reconcile pending delivery. A changed target or config may enter with
pending intent or UNKNOWN rows when the entering target reads the delivery journal as the
previous one wrote it (`journal_compatible`: the target's own guard, same state, same
CAPABILITY); the rows stay pending and are reconciled by the target's ordinary tick.
Bump CAPABILITY when the journal contract changes: such a target then needs the rows
settled first. No registry/schema/lease mutation is performed here.

`--previous-config` is accepted and ignored: the additive-config proof it fed is covered
by the rule above.
"""
from __future__ import annotations

import argparse
import ast
import fcntl
import hashlib
import json
import os
import re
import sqlite3
import stat
import sys
import tempfile
import tomllib
from pathlib import Path

if __package__:
    from . import (artifact_peer, config_reload_admission, headless_enrollment, host_bridge_admission, isolated_operation,
                   lane_write_policy, lane_writer_lock, limit_router_activation, native_cli_admission, runtime_identity)
else:  # the installed launcher is invoked by its absolute script path
    import artifact_peer
    import config_reload_admission
    import headless_enrollment
    import host_bridge_admission
    import isolated_operation
    import lane_write_policy
    import lane_writer_lock
    import limit_router_activation
    import native_cli_admission
    import runtime_identity

CAPABILITY = 1
HANDOFF = '_MESH_RUNNER_GUARDED_LOCK'
LOADED_CONFIG_SHA256 = 'loaded_config_sha256'
MARKER = 'activated-release.json'
DISPATCH_UNVERIFIED = 'lane-write-boundary-dispatch-unverified'
DISPATCH_PLAN_SHA256 = 'lane_write_boundary_install_plan_sha256'
DISPATCH_ADMISSION = Path('/private/var/db/mesh-runner/dispatch-admission.json')
CONFIG_RELOAD_ADMISSION = DISPATCH_ADMISSION.with_name('config-reload-admission.json')


class GuardRefused(RuntimeError):
    pass


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def target_identity(release: Path) -> str:
    return _target_inputs(release)[0]


def _target_inputs(release: Path) -> tuple[str, bytes | None]:
    source = release / 'src' / 'mesh_runner'
    module = source / 'launch_guard.py'
    try:
        tree = ast.parse(module.read_text())
        capabilities = [ast.literal_eval(n.value) for n in tree.body if isinstance(n, ast.Assign)
                        and any(isinstance(t, ast.Name) and t.id == 'CAPABILITY' for t in n.targets)]
    except (OSError, ValueError, SyntaxError):
        raise GuardRefused('target-capability-unavailable') from None
    if capabilities != [CAPABILITY]:
        raise GuardRefused('target-capability-unsupported')
    paths = sorted(source.rglob('*.py'))
    if not paths or len(paths) > 2048 or not (source / 'runner.py').is_file():
        raise GuardRefused('target-tree-invalid')
    entries, size, adapter_pin = [], 0, None
    for path in paths:
        if path.is_symlink() or not path.is_file():
            raise GuardRefused('target-tree-invalid')
        raw = path.read_bytes()
        if path == source / limit_router_activation.PIN_FILE:
            adapter_pin = raw
        size += len(raw)
        if size > 16 * 1024 * 1024:
            raise GuardRefused('target-tree-too-large')
        entries.append([str(path.relative_to(release)), digest(raw)])
    return digest(json.dumps(entries, separators=(',', ':')).encode()), adapter_pin


def configured_state(config: Path) -> tuple[Path, str]:
    return configured_snapshot(config.read_bytes())


def configured_snapshot(raw: bytes) -> tuple[Path, str]:
    runner = tomllib.loads(raw.decode())['runner']
    if not isinstance(runner, dict):
        raise GuardRefused('runner-config-invalid')
    try:
        runtime_identity.check(runtime_identity.parse(runner.get('runtime_identity')), os.environ)
    except ValueError as exc:
        raise GuardRefused(str(exc)) from None
    setting = runner.get('state_dir')
    # Supported activation must name its exact state; no HOME/default discovery.
    if not isinstance(setting, str) or not setting:
        raise GuardRefused('explicit-state-dir-required')
    state = Path(setting).expanduser()
    if not state.is_absolute() or state.is_symlink():
        raise GuardRefused('state-dir-invalid')
    return state.resolve(), digest(raw)


TERMINAL_STATES = ('completed', 'aborted', 'failed', 'cancelled')


def _settled(state: Path, key: str, agent: str, status: str, pid: int, intent, others: frozenset) -> bool:
    """An intent that can no longer block a drain, proven by the target's own journal reader: the row is
    (READY and runner-marked retryable) or terminal, has no process, and the journal proves the native send
    never began. A live, ambiguous or unproven intent is never settled; a terminal state alone proves nothing."""
    if not isinstance(intent, dict) or intent.get('kind') != 'interactive' or pid:
        return False
    if not (status == 'ready' and intent.get('retryable') is True) and status not in TERMINAL_STATES:
        return False
    try:
        src = str(Path(__file__).resolve().parents[1])
        if src not in sys.path:
            sys.path.insert(0, src)
        from mesh_runner import delivery_recovery, interactive
        return delivery_recovery.proven_unsent(interactive.agent_dir(state, agent), key, intent, others)
    except (ImportError, OSError, ValueError, TypeError, KeyError):
        return False


def pending_agents(state: Path) -> frozenset:
    """Lanes owning at least one pending (unknown / send-intent, not proven unsent) row."""
    db = state / 'runner.sqlite'
    if not db.exists():
        return frozenset()
    if db.is_symlink():
        raise GuardRefused('registry-invalid')
    try:
        connection = sqlite3.connect(db.as_uri() + '?mode=ro', uri=True)
        try:
            rows = connection.execute('SELECT id, agent, state, pid, wait, session_id FROM attempts').fetchall()
        finally:
            connection.close()
        bound: dict[str, set] = {}
        for key, *_, sid in rows:
            if sid:
                bound.setdefault(sid, set()).add(key)
        found = set()
        for key, agent, status, pid, raw, _sid in rows:
            value = json.loads(raw)
            if not isinstance(value, dict):
                raise ValueError()
            if status == 'unknown' or 'interactive_prompt_intent' in value:
                if _settled(state, key, agent, status, pid, value.get('interactive_prompt_intent'),
                            frozenset(s for s, owners in bound.items() if key not in owners)):
                    continue
                found.add(agent)
    except (sqlite3.Error, ValueError, TypeError):
        raise GuardRefused('registry-unreadable') from None
    return frozenset(found)


def pending(state: Path) -> bool:
    return bool(pending_agents(state))


def publish_marker(state: Path, value: dict, *, filename: str = MARKER) -> None:
    fd, name = tempfile.mkstemp(prefix='.activated-', dir=state)
    try:
        with os.fdopen(fd, 'w') as stream:
            json.dump(value, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, state / filename)
        dfd = os.open(state, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def activation_marker(binding: dict, loaded_sha256: str) -> dict:
    """Expose the current headless proof while retaining the signed dispatch anchor."""
    proof = headless_enrollment.VERIFIED_CONFIG
    if proof in binding:
        return {**binding, proof: loaded_sha256}
    return binding


def release_capability(release: Path) -> int | None:
    """The delivery-journal contract version a release's guard declares; None when it cannot be read."""
    try:
        tree = ast.parse((release / 'src' / 'mesh_runner' / 'launch_guard.py').read_text())
        found = [ast.literal_eval(n.value) for n in tree.body if isinstance(n, ast.Assign)
                 and any(isinstance(t, ast.Name) and t.id == 'CAPABILITY' for t in n.targets)]
    except (OSError, ValueError, SyntaxError):
        return None
    return found[0] if len(found) == 1 and type(found[0]) is int else None


def journal_compatible(state: Path, binding: dict, previous, release: Path | None) -> bool:
    """Pending rows may cross a target or config change when the entering target reads the journal as written.

    A pending row (UNKNOWN, or an unproven prompt-delivery intent) is reconciled by the ordinary tick from the
    delivery journal. That reconciliation depends on the journal contract, which CAPABILITY versions, and not on
    the release tree or the config bytes. So the guard that IS the target takes the rows over when the previously
    activated release, on this same state, declared the same CAPABILITY. The rows are not inspected, altered or
    declared safe here: they stay pending and stay fenced by the target's own tick, exactly as on a same-target
    restart. A state never activated before, a previous release that is gone or unreadable, another state, or a
    different CAPABILITY keeps the refusal.
    """
    if release is None or not isinstance(previous, dict) or previous.get('version') != 1:
        return False
    if Path(__file__).resolve().parents[2] != release.resolve():
        return False                                       # only the target's own guard vouches for its reader
    if previous.get('state') != binding['state']:
        return False
    try:
        was = release_capability(Path(str(previous.get('release') or '')))
    except (TypeError, ValueError):
        return False
    return was is not None and was == CAPABILITY


def validate_pending_binding(state: Path, binding: dict, release: Path | None = None) -> None:
    marker = state / MARKER
    previous = None
    if marker.exists():
        if marker.is_symlink():
            raise GuardRefused('activation-binding-invalid')
        try:
            previous = json.loads(marker.read_text())
        except (OSError, ValueError):
            raise GuardRefused('activation-binding-unreadable') from None
    if pending(state) and previous != binding and not journal_compatible(state, binding, previous, release):
        raise GuardRefused('pending-delivery-target-change')


def assert_held(fd: int, path: Path):
    info, actual = os.fstat(fd), path.stat()
    if not stat.S_ISREG(info.st_mode) or (info.st_dev, info.st_ino) != (actual.st_dev, actual.st_ino):
        raise GuardRefused('singleton-file-changed')
    probe = os.open(path, os.O_RDWR | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            fcntl.flock(probe, fcntl.LOCK_UN)
            raise GuardRefused('singleton-not-held')
    finally:
        os.close(probe)
    # If a different open description owns the lock, this fd cannot adopt it.
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return info


def verify_activation_inputs(release: Path, config: Path, binding: dict) -> bytes:
    snapshot = config.read_bytes()
    expected = Path(binding['state']), binding['config_sha256']
    identity, adapter_pin = _target_inputs(release)
    if configured_snapshot(snapshot) != expected or identity != binding['tree']:
        raise GuardRefused('activation-input-changed')
    try:
        raw = tomllib.loads(snapshot.decode())
        runner = raw['runner']
        settings = lane_write_policy.parse_settings(runner.get("lane_write_boundary"))
        isolated = runner.get("isolated_operation")
        if settings is None and isolated is not None:
            isolated_operation.parse_settings(isolated, raw.get("agents", []), None)
        bridge_settings = runner.get("host_bridge_admission")
        native_settings = runner.get("native_cli_admission")
        if bridge_settings is not None and settings is None:
            raise ValueError(host_bridge_admission.UNVERIFIED)
        if native_settings is not None and settings is None:
            raise ValueError(native_cli_admission.UNVERIFIED)
        if settings is not None:
            pool_root = runner.get("workspace_pool_root")
            if not isinstance(pool_root, str) or Path(pool_root).as_posix() != pool_root:
                raise ValueError("lane write boundary requires explicit workspace_pool_root")
            agents, owners = [], {}
            admission = runner.get("artifact_peer_admission")
            if (settings.workspace_pool_aliases or settings.lane_unix_sockets or admission is not None
                    or isolated is not None or native_settings is not None):
                agents = raw.get("agents", [])
                if not isinstance(agents, list) or not all(
                    isinstance(agent, dict) and isinstance(agent.get("name"), str) for agent in agents
                ):
                    raise ValueError("lane write boundary lane inventory is invalid")
                owners = {agent["name"]: bool(agent.get("repos")) for agent in agents}
            state = Path(binding["state"])
            artifact = artifact_peer.parse_settings(admission, agents, boundary=settings, state=state)
            operation = isolated_operation.parse_settings(isolated, raw.get("agents", []), settings,
                                                          artifact=artifact, state=state)
            if operation is not None:
                settings = operation.protect(settings)
            binding.update(settings.profile_digests(release, config, state, Path(pool_root), pool_owners=owners))
            bridge_proof = host_bridge_admission.verify_inputs(
                bridge_settings, raw.get("agents", []), settings, state,
                binding=binding, pool_root=Path(pool_root), read_projection=read_root_projection,
                unique_pairs=_unique_pairs)
            if bridge_proof is not None:
                binding[host_bridge_admission.PROOF] = bridge_proof
            native_proof = native_cli_admission.verify_inputs(
                native_settings, agents, settings, binding, Path(pool_root), owners)
            if native_proof is not None:
                binding[native_cli_admission.PROOF] = native_proof
        verified = headless_enrollment.verify_enrollment(snapshot, config)
        if verified is not None:
            binding[headless_enrollment.VERIFIED_CONFIG], binding[headless_enrollment.VERIFIED_ROUTES] = verified
        pin = limit_router_activation.parse_pin(adapter_pin)
        if pin is not None:
            agents = raw.get('agents', [])
            if not isinstance(agents, list) or not all(isinstance(agent, dict) for agent in agents):
                raise GuardRefused('limit-router-adapter-lane-mismatch')
            lanes = [agent.get('name') for agent in agents]
            limit_router_activation.verify(release, pin, lanes)
            binding[limit_router_activation.RECEIPT] = pin
    except (OSError, ValueError, limit_router_activation.AdapterRefused, lane_writer_lock.Refused) as exc:
        raise GuardRefused(str(exc)) from None
    return snapshot


def inspect_lane_boundary(release: Path, config: Path) -> dict:
    """Describe the target guard's exact inputs before host admission."""
    release, config = release.resolve(strict=True), config.resolve(strict=True)
    if Path(__file__).resolve().parents[2] != release:
        raise GuardRefused('lane-write-boundary-target-guard-required')
    state, config_sha = configured_state(config)
    binding = {'version': 1, 'release': str(release), 'tree': target_identity(release),
               'config': str(config), 'config_sha256': config_sha, 'state': str(state)}
    verify_activation_inputs(release, config, binding)
    if lane_write_policy.VERIFIED_PROFILE not in binding:
        raise GuardRefused('lane-write-boundary-not-configured')
    return binding


def read_root_projection(path: Path, *, max_size: int = 256 * 1024, mode: int = 0o444) -> bytes:
    """Read the authorized installer's projection through root-owned directories."""
    dir_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    directory = os.open(path.anchor, dir_flags)
    try:
        for component in (*path.parts[1:-1], None):
            info = os.fstat(directory)
            if info.st_uid != 0 or info.st_mode & 0o022:
                raise GuardRefused(DISPATCH_UNVERIFIED)
            lane_writer_lock.require_no_acl(directory)
            if component is not None:
                child = os.open(component, dir_flags, dir_fd=directory)
                os.close(directory)
                directory = child
        name = path.name
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        with os.fdopen(fd, 'rb') as stream:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_nlink != 1
                    or stat.S_IMODE(info.st_mode) != mode or not 0 < info.st_size <= max_size):
                raise GuardRefused(DISPATCH_UNVERIFIED)
            lane_writer_lock.require_no_acl(fd)
            content = stream.read(info.st_size + 1)
            observed = os.fstat(fd)
            current = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if (len(content) != info.st_size or observed != info or current != info
                    or observed.st_ctime_ns != info.st_ctime_ns or current.st_ctime_ns != info.st_ctime_ns):
                raise GuardRefused(DISPATCH_UNVERIFIED)
            return content
    finally:
        os.close(directory)


def read_dispatch_admission() -> bytes:
    return read_root_projection(DISPATCH_ADMISSION)


def read_config_reload_admission() -> bytes:
    return read_root_projection(CONFIG_RELOAD_ADMISSION)


def _unique_pairs(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError('duplicate admission field')
    return value


def verify_config_reload_admission(plan: str, from_sha256: str, to_sha256: str) -> None:
    try:
        delta = json.loads(read_config_reload_admission(), object_pairs_hook=_unique_pairs)
        if (not isinstance(delta, dict) or type(delta.get('version')) is not int
                or delta != {'version': 1, 'install_plan_sha256': plan,
                             'from_config_sha256': from_sha256, 'to_config_sha256': to_sha256}):
            raise ValueError('config reload admission mismatch')
    except (OSError, ValueError, lane_writer_lock.Refused):
        raise GuardRefused('config-reload-admission-unverified') from None


def verify_dispatch_admission(release: Path, binding: dict, *, snapshot: bytes | None = None
                              ) -> config_reload_admission.AcceptedReload | None:
    has_boundary = lane_write_policy.VERIFIED_PROFILE in binding
    try:
        raw = read_dispatch_admission()
    except FileNotFoundError:
        if not has_boundary:
            return
        raise GuardRefused(DISPATCH_UNVERIFIED) from None
    except (OSError, lane_writer_lock.Refused):
        raise GuardRefused(DISPATCH_UNVERIFIED) from None
    if not has_boundary or Path(__file__).resolve().parents[2] != release:
        raise GuardRefused(DISPATCH_UNVERIFIED)
    expected = {key: value for key, value in binding.items() if key != DISPATCH_PLAN_SHA256}
    try:
        admission = json.loads(raw, object_pairs_hook=_unique_pairs)
        if (not isinstance(admission, dict) or admission.keys() != {'version', 'install_plan_sha256', 'binding'}
                or type(admission['version']) is not int or admission['version'] != 1
                or not isinstance(admission['binding'], dict)):
            raise GuardRefused(DISPATCH_UNVERIFIED)
        plan = admission['install_plan_sha256']
        if not isinstance(plan, str) or not re.fullmatch(r'[0-9a-f]{64}', plan):
            raise GuardRefused(DISPATCH_UNVERIFIED)
        if binding.get(DISPATCH_PLAN_SHA256, plan) != plan:
            raise GuardRefused(DISPATCH_UNVERIFIED)
        signed = admission['binding'].get('config_sha256')
        observed = expected['config_sha256']
        proof = headless_enrollment.VERIFIED_CONFIG
        if snapshot is not None:
            expected['config_sha256'] = signed
            if proof in expected:
                if expected[proof] != observed:
                    raise GuardRefused(DISPATCH_UNVERIFIED)
                expected[proof] = signed
        if json.dumps(admission['binding'], sort_keys=True) != json.dumps(expected, sort_keys=True):
            raise GuardRefused(DISPATCH_UNVERIFIED)
        accepted = None
        if observed != signed:
            accepted = config_reload_admission.AcceptedReload.read(Path(binding['state']), plan, observed)
            verify_config_reload_admission(plan, digest(accepted.previous), observed)
            # The private record proves that a live process accepted this exact
            # update. Both input snapshots are authenticated by the root projections.
            if (digest(snapshot) != observed or digest(accepted.signed) != signed
                    or config_reload_admission.protected_changes(accepted.signed, snapshot)
                    or config_reload_admission.protected_changes(accepted.previous, snapshot, rollback=True)):
                raise GuardRefused(DISPATCH_UNVERIFIED)
        binding['config_sha256'] = signed
        if proof in binding:
            binding[proof] = signed
        binding[DISPATCH_PLAN_SHA256] = plan
        return accepted
    except (OSError, ValueError, TypeError, KeyError, AttributeError, GuardRefused):
        raise GuardRefused(DISPATCH_UNVERIFIED) from None


def check_locked(release: Path, config: Path, fd: int, previous_config: Path | None = None) -> dict:  # noqa: ARG001
    """Activation preflight under the operator's existing singleton; no binding write."""
    release, config = release.resolve(strict=True), config.resolve(strict=True)
    state, config_sha = configured_state(config)
    assert_held(fd, state / 'runner.lock')
    identity = target_identity(release)
    binding = {'version': 1, 'release': str(release), 'tree': identity,
               'config': str(config), 'config_sha256': config_sha, 'state': str(state)}
    snapshot = verify_activation_inputs(release, config, binding)
    verify_dispatch_admission(release, binding, snapshot=snapshot)
    validate_pending_binding(state, activation_marker(binding, config_sha), release)
    return binding


def prepare(release: Path, config: Path, *, bind: bool = True, previous_config: Path | None = None):
    release, config = release.resolve(strict=True), config.resolve(strict=True)
    identity = target_identity(release)
    state, config_sha = configured_state(config)
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = state / 'runner.lock'
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    lock = os.fdopen(fd, 'r+')
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or (info.st_dev, info.st_ino) != (path.stat().st_dev, path.stat().st_ino):
            raise GuardRefused('singleton-file-changed')
        binding = {'version': 1, 'release': str(release), 'tree': identity,
                   'config': str(config), 'config_sha256': config_sha, 'state': str(state)}
        # Both config and complete target tree are checked again under singleton.
        snapshot = verify_activation_inputs(release, config, binding)
        accepted = verify_dispatch_admission(release, binding, snapshot=snapshot)
        marker = activation_marker(binding, config_sha)
        validate_pending_binding(state, marker, release)
        if bind:
            publish_marker(state, marker)
            if lane_write_policy.VERIFIED_PROFILE in binding and accepted is None:
                (state / config_reload_admission.ACCEPTED_RELOAD).unlink(missing_ok=True)
        os.set_inheritable(fd, True)
        handoff = {**binding, 'fd': fd, 'device': info.st_dev, 'inode': info.st_ino}
        if accepted is not None:
            handoff[LOADED_CONFIG_SHA256] = config_sha
        return lock, handoff
    except BaseException as exc:
        lock.close()
        if isinstance(exc, BlockingIOError):
            raise GuardRefused('runner-already-owns-state') from None
        raise


def service_handoff(cfg, lock) -> tuple[int, str]:
    """Pass an admitted Runner's lock to a service for its startup verification."""
    guarded = cfg.guarded_reload
    if guarded is None or lock is None:
        raise GuardRefused('lane-write-boundary-standalone-chat-unverified')
    binding = json.loads(guarded.startup_binding)
    fd = lock.fileno()
    info = os.fstat(fd)
    return fd, json.dumps({**binding, 'fd': fd, 'device': info.st_dev, 'inode': info.st_ino,
                           LOADED_CONFIG_SHA256: guarded.loaded_sha256})


def inherited_lock(cfg, *, require_if_enrolled: bool = False):
    """Adopt only a held fd for this inode/config/target; never unlock/relock it."""
    raw = os.environ.get(HANDOFF)
    lane_boundary = getattr(cfg, "lane_write_boundary", None)
    admission = getattr(cfg, "artifact_peer_admission", None)
    pinned = admission.headless_lanes if admission is not None else frozenset()
    if raw is None and lane_boundary is not None:
        raise GuardRefused('lane-write-boundary-unverified')
    if raw is None and not (require_if_enrolled and pinned):
        return None
    try:
        value = json.loads(raw) if raw is not None else {}
        if not isinstance(value, dict):
            raise ValueError()
        proof = headless_enrollment.VERIFIED_CONFIG
        lane_proof = lane_write_policy.VERIFIED_PROFILE
        os.environ.pop(HANDOFF, None)
        if pinned and proof not in value:
            raise GuardRefused('headless-enrollment-unverified')
        if lane_boundary is not None and (lane_proof not in value or DISPATCH_PLAN_SHA256 not in value):
            raise GuardRefused('lane-write-boundary-unverified')
        if lane_proof in value and lane_boundary is None:
            raise GuardRefused('lane-write-boundary-unverified')
        if proof in value and (value[proof] != value.get('config_sha256')
                               or (lane_boundary is None and value[proof] != cfg.native_config_preimage)):
            raise GuardRefused('verified-config-mismatch')
    except (ValueError, TypeError):
        os.environ.pop(HANDOFF, None)
        raise GuardRefused('inherited-singleton-invalid') from None
    try:
        fd = value['fd']
        if type(fd) is not int or fd < 3:
            raise ValueError()
        release = Path(__file__).resolve().parents[2]
        state = cfg.state_dir.resolve()
        loaded_sha = value.get('config_sha256')
        if lane_boundary is not None:
            loaded_sha = value.get(LOADED_CONFIG_SHA256, loaded_sha)
            profiles = lane_boundary.profile_digests(Path(value['release']), Path(cfg.config_path),
                                                     cfg.state_dir, cfg.pool_root, pool_owners=cfg.pool_owners)
            if (any(value.get(key) != expected for key, expected in profiles.items()) or
                    loaded_sha != cfg.native_config_preimage):
                raise ValueError()
        path = state / 'runner.lock'
        info, actual = os.fstat(fd), path.stat()
        binding = {key: item for key, item in value.items()
                   if key not in ('fd', 'device', 'inode', LOADED_CONFIG_SHA256)}
        snapshot = Path(cfg.config_path).read_bytes()
        if ((info.st_dev, info.st_ino) != (actual.st_dev, actual.st_ino)
                or (info.st_dev, info.st_ino) != (value['device'], value['inode'])
                or value['state'] != str(state) or not cfg.config_path
                or configured_snapshot(snapshot) != (state, loaded_sha)
                or str(Path(cfg.config_path).resolve()) != value['config']
                or str(release) != value['release']
                or json.loads((state / MARKER).read_text()) != activation_marker(binding, loaded_sha)):
            raise ValueError()
        # The same open description must actually own the existing singleton.
        assert_held(fd, path)
        identity, adapter_pin = _target_inputs(release)
        if identity != value['tree']:
            raise ValueError()
        if lane_boundary is not None:
            from .guarded_config_reload import GuardedConfig
            observed_binding = {**binding, 'config_sha256': loaded_sha}
            if proof in observed_binding:
                observed_binding[proof] = loaded_sha
            accepted = verify_dispatch_admission(release, observed_binding, snapshot=snapshot)
            if observed_binding != binding:
                raise GuardRefused(DISPATCH_UNVERIFIED)
            cfg.guarded_reload = GuardedConfig.start(binding, snapshot, accepted=accepted)
            if accepted is not None and cfg.guarded_reload.unsafe_repos(accepted.signed, cfg):
                raise GuardRefused(DISPATCH_UNVERIFIED)
        pin = limit_router_activation.parse_pin(adapter_pin)
        if value.get(limit_router_activation.RECEIPT) != pin:
            raise ValueError()
        if pin is not None:
            if cfg.native_config_preimage != loaded_sha:
                raise ValueError()
            cfg.guarded_limit_router = limit_router_activation.verify(
                release, pin, [agent.name for agent in cfg.agents])
        if pinned:
            routes = value[headless_enrollment.VERIFIED_ROUTES]
            if not isinstance(routes, dict) or routes.keys() != pinned:
                raise ValueError()
            cfg.headless_route_pins = routes
        os.set_inheritable(fd, False)
        return os.fdopen(fd, 'r+')
    except limit_router_activation.AdapterRefused as exc:
        raise GuardRefused(f'inherited-singleton-invalid: {exc}') from None
    except (OSError, ValueError, KeyError, TypeError, GuardRefused):
        raise GuardRefused('inherited-singleton-invalid') from None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--target-release', required=True, type=Path)
    parser.add_argument('--config', required=True, type=Path)
    parser.add_argument('--previous-config', type=Path, default=None,
                        help='accepted for compatibility; unused')
    preflight = parser.add_mutually_exclusive_group()
    preflight.add_argument('--check', action='store_true')
    preflight.add_argument('--inspect-lane-boundary', action='store_true',
                           help='print the target inputs for independent host admission')
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--log-level', default='INFO')
    args = parser.parse_args(argv)
    try:
        if args.inspect_lane_boundary:
            if args.once:
                parser.error('--once cannot be combined with --inspect-lane-boundary')
            print(json.dumps(inspect_lane_boundary(args.target_release, args.config), sort_keys=True))
            return 0
        lock, value = prepare(args.target_release, args.config, bind=not args.check,
                            previous_config=args.previous_config)
        if args.check:
            lock.close()
            print(json.dumps({'eligible': True, 'activated': False}))
            return 0
        env = dict(os.environ)
        env['PYTHONPATH'] = str(Path(value['release']) / 'src')
        env[HANDOFF] = json.dumps(value, sort_keys=True)
        python_flags = ['-P'] if limit_router_activation.RECEIPT in value else []
        # Existing interpreter and existing CLI; no service, worker or second owner.
        os.execve(sys.executable, [sys.executable, *python_flags, '-m', 'mesh_runner.cli',
                  'once' if args.once else 'run', '--config', value['config'],
                  '--log-level', args.log_level], env)
    except (GuardRefused, OSError, ValueError, KeyError) as exc:
        print(json.dumps({'eligible': False, 'reason': str(exc) if isinstance(exc, GuardRefused) else type(exc).__name__}), file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
