"""Signed dispatch inputs for the ACP and Pi host bridges."""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from dataclasses import replace
from pathlib import Path

if __package__:
    from . import lane_write_policy, lane_writer_lock
else:  # imported by the absolute-path launch guard
    import lane_write_policy
    import lane_writer_lock


PROOF = "lane_write_boundary_host_bridges"
HANDOFF = "MESH_RUNNER_NEUROHUB_PI_BOUNDARY"
UNVERIFIED = "lane-write-boundary-host-bridge-unverified"
BOOTSTRAP = (
    "import runpy,sys; p=sys.argv[1]; sys.argv=sys.argv[1:]; "
    "d=p.rsplit('/',2)[0]; sys.path[:0]=[d+'/scripts',d+'/vendor']; "
    "runpy.run_path(p,run_name='__main__')"
)


def _guard():
    if __package__:
        from . import launch_guard
    else:
        import launch_guard
    return launch_guard


def _fields(data, fields):
    if not isinstance(data, dict) or set(data) != set(fields.split()):
        raise ValueError(UNVERIFIED)


def _sha(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value):
        raise ValueError(UNVERIFIED)
    return value


def _path(raw, *, future_entry=False):
    if not isinstance(raw, str) or Path(raw).as_posix() != raw:
        raise ValueError(UNVERIFIED)
    path = Path(raw)
    if path == Path("/") or not raw.isprintable():
        raise ValueError(UNVERIFIED)
    return lane_write_policy._physical(path, socket_path=future_entry)


def _file_pin(pin, protected=()):
    _fields(pin, "path sha256")
    path = _path(pin["path"])
    protected_path = any(path.is_relative_to(root) for root in protected)
    if not protected_path:
        for parent in path.parents:
            info = parent.stat()
            if info.st_uid != 0 or info.st_mode & 0o022:
                raise ValueError(UNVERIFIED)
            fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                lane_writer_lock.require_no_acl(fd)
            finally:
                os.close(fd)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_mode & 0o022 or not info.st_mode & 0o111
                or not protected_path and info.st_uid != 0
                or hashlib.file_digest(stream, "sha256").hexdigest() != _sha(pin["sha256"])):
            raise ValueError(UNVERIFIED)
        lane_writer_lock.require_no_acl(fd)
    return path


def _pi_assets(pin, protected, read_projection, unique_pairs):
    _fields(pin, "manifest manifest_sha256")
    manifest = _path(pin["manifest"])
    root = manifest.parent
    manifest_sha = _sha(pin["manifest_sha256"])
    content = read_projection(manifest)
    if (manifest.name != "manifest.json" or root.name != manifest_sha
            or hashlib.sha256(content).hexdigest() != manifest_sha):
        raise ValueError(UNVERIFIED)
    package = json.loads(content, object_pairs_hook=unique_pairs)
    _fields(package, "contract entry files host pyyaml_wheel source_commit version")
    entry = "scripts/neurohub-cli"
    files = package["files"]
    if (type(package["version"]) is not int or package["version"] != 1
            or package["contract"] != "neurohub-pi-boundary-v1" or package["entry"] != entry
            or not isinstance(files, dict) or entry not in files or "manifest.json" in files):
        raise ValueError(UNVERIFIED)
    directories = set()
    for name, file in files.items():
        relative = Path(name)
        _fields(file, "mode sha256")
        if (relative.is_absolute() or relative.as_posix() != name or ".." in relative.parts
                or file["mode"] not in ("0444", "0555") or name == entry and file["mode"] != "0555"):
            raise ValueError(UNVERIFIED)
        raw = read_projection(root / relative, mode=int(file["mode"], 8), max_size=8 * 1024 * 1024)
        if hashlib.sha256(raw).hexdigest() != _sha(file["sha256"]):
            raise ValueError(UNVERIFIED)
        directories.update(str(parent) for parent in relative.parents if parent != Path("."))
    seen = {str(path.relative_to(root)) for path in root.rglob("*")}
    if seen != files.keys() | directories | {"manifest.json"}:
        raise ValueError(UNVERIFIED)
    host = package["host"]
    _fields(host, "python sandbox_exec")
    if _file_pin(host["sandbox_exec"]) != Path("/usr/bin/sandbox-exec"):
        raise ValueError(UNVERIFIED)
    return _file_pin(host["python"], protected), root / entry


def _acp_assets(pin, protected):
    binary = _file_pin(pin["binary"], protected)
    docker = _file_pin(pin["docker"], protected)
    socket = _path(pin["colima_socket"])
    info = socket.lstat()
    if (docker.name != "docker" or len(bytes(socket)) > 103 or not stat.S_ISSOCK(info.st_mode)
            or info.st_uid != os.geteuid() or info.st_mode & 0o077
            or not any(socket.parent.is_relative_to(root) for root in protected)):
        raise ValueError(UNVERIFIED)
    return binary, docker, socket


def acp_policy(policy, pin):
    """Keep the write fence on the host CLI and give it only its signed Unix endpoint."""
    journal = lane_write_policy._literal("subpath", Path(pin["journal"]))
    journal_root = lane_write_policy._literal("literal", Path(pin["journal"]))
    colima = lane_write_policy._literal("path-literal", Path(pin["colima_socket"]))
    rules = policy.profile + (
        f"(allow file-write* (require-all {journal} (require-not {journal_root})))\n"
        "(allow network-outbound (remote tcp) (remote udp))\n"
        "(deny network-bind (local unix-socket))\n"
        f"(allow network-outbound (remote unix-socket {colima}))\n"
    )
    return replace(policy, profile=rules)


def verify_inputs(raw, agents, boundary, state, *, binding, pool_root, read_projection, unique_pairs):
    if raw is None:
        return None
    if (boundary is None or not isinstance(raw, dict) or not raw or raw.keys() - {"acp", "pi"}
            or not isinstance(agents, list) or not all(isinstance(agent, dict) for agent in agents)):
        raise ValueError(UNVERIFIED)
    grants = dict(boundary.lane_unix_sockets)
    protected = (*boundary.protected_paths, state)
    controls = {boundary.tmux_socket, boundary.provenance_socket,
                boundary.runner_ingress, boundary.executor_socket, boundary.readback_socket}
    controls.update(endpoint for endpoints in grants.values() for endpoint in endpoints)
    proof = {}
    if "pi" in raw:
        _pi_assets(raw["pi"], protected, read_projection, unique_pairs)
        _pi_handoff(binding, boundary, pool_root, "00000000-0000-0000-0000-000000000000")
        proof["pi"] = raw["pi"]
    if "acp" in raw:
        acp = raw["acp"]
        if not isinstance(acp, dict) or not acp:
            raise ValueError(UNVERIFIED)
        proof["acp"] = {}
        for lane, pin in acp.items():
            matches = [agent for agent in agents if agent.get("name") == lane]
            fields = "binary docker colima_socket journal"
            if matches and isinstance(matches[0].get("acp"), dict) and matches[0]["acp"].get("gitlab_publish"):
                fields += " glab"
            _fields(pin, fields)
            binary, _, socket = _acp_assets(pin, protected)
            if "glab" in pin and _file_pin(pin["glab"], protected).name != "glab":
                raise ValueError(UNVERIFIED)
            journal = _path(pin["journal"])
            if (len(matches) != 1 or lane in grants or socket in controls
                    or socket.is_relative_to(state) or journal != state / "logs" / lane or not journal.is_dir()):
                raise ValueError(UNVERIFIED)
            agent = matches[0]
            if (agent.get("harness") != "acp" or agent.get("launch_mode") != "headless"
                    or agent.get("binary") != str(binary) or not isinstance(agent.get("acp"), dict)):
                raise ValueError(UNVERIFIED)
            images = {key: agent["acp"].get(key) for key in ("sidecar_image", "workspace_image")}
            for value in images.values():
                if not isinstance(value, str) or not value.startswith("sha256:"):
                    raise ValueError(UNVERIFIED)
                _sha(value.removeprefix("sha256:"))
            proof["acp"][lane] = {**pin, **images}
    return proof


def admitted(cfg, lane, harness):
    guarded = cfg.guarded_reload
    if guarded is None or harness not in {"acp", "pi"}:
        return None
    binding = json.loads(guarded.startup_binding)
    if harness == "pi":
        if lane in dict(cfg.lane_write_boundary.lane_unix_sockets):
            return None
        return binding.get(PROOF, {}).get("pi")
    return binding.get(PROOF, {}).get("acp", {}).get(lane)


def _verify_dispatch(cfg):
    guard = _guard()
    guarded = cfg.guarded_reload
    binding = json.loads(guarded.startup_binding)
    snapshot = Path(cfg.config_path).read_bytes()
    if snapshot != guarded.raw:
        raise ValueError(UNVERIFIED)
    observed = {**binding, "config_sha256": guarded.loaded_sha256}
    proof = guard.headless_enrollment.VERIFIED_CONFIG
    if proof in observed:
        observed[proof] = guarded.loaded_sha256
    guard.verify_dispatch_admission(Path(binding["release"]), observed, snapshot=snapshot)
    return binding


def _pi_handoff(binding, boundary, pool_root, attempt_id):
    sockets = [boundary.tmux_socket, boundary.provenance_socket, boundary.runner_ingress,
               boundary.executor_socket, boundary.readback_socket]
    sockets.extend(endpoint for _, endpoints in boundary.lane_unix_sockets for endpoint in endpoints)
    trees = {boundary.provenance_socket.parent}
    entries = {_path(str(path), future_entry=True) for path in sockets if path is not None}
    anchors = (pool_root, *(target for _, target in boundary.workspace_pool_aliases))
    entries.update(_path(str(path)) for path in anchors)
    for path in boundary.protected_paths:
        path = _path(str(path))
        (trees if path.is_dir() else entries).add(path)
    payload = json.dumps({
        "version": 1, "attempt_id": attempt_id, "release": binding["release"], "state": binding["state"],
        "config": binding["config"], "protected_trees": sorted(map(str, trees)),
        "protected_entries": sorted(map(str, entries)), "loopback_tcp": boundary.loopback_tcp,
    }, ensure_ascii=False)
    if (not attempt_id or trees & entries or len(trees) > 128 or len(entries) > 128
            or len(payload.encode()) > 32768):
        raise ValueError(UNVERIFIED)
    return payload


def prepare(cfg, harness, pin, argv, env, attempt_id, adapter):
    binding = _verify_dispatch(cfg)
    boundary = cfg.lane_write_boundary
    protected = (*boundary.protected_paths, Path(binding["state"]), Path(binding["release"]))
    clean = {key: value for key, value in env.items() if not key.startswith(("DYLD_", "LD_"))}
    if harness == "pi":
        guard = _guard()
        python, entry = _pi_assets(pin, protected, guard.read_root_projection, guard._unique_pairs)
        if (argv[0] != adapter.binary or "--runner-pi-boundary-v1" in argv
                or env.get("MESH_RUNNER_ATTEMPT") != attempt_id):
            raise ValueError(UNVERIFIED)
        clean[HANDOFF] = _pi_handoff(binding, boundary, cfg.pool_root, attempt_id)
        return [str(python), "-I", "-S", "-B", "-c", BOOTSTRAP, str(entry),
                *argv[1:], "--runner-pi-boundary-v1"], clean

    binary, docker, socket = _acp_assets(pin, protected)
    for flag, value in (("--acp-state-dir", str(_path(pin["journal"]))),
                        ("--sidecar-image", pin["sidecar_image"]), ("--agent-image", pin["workspace_image"])):
        if argv.count(flag) != 1 or argv[argv.index(flag) + 1:argv.index(flag) + 2] != [value]:
            raise ValueError(UNVERIFIED)
    if argv[0] != str(binary):
        raise ValueError(UNVERIFIED)
    clean = {key: value for key, value in clean.items()
             if not key.startswith(("DOCKER_", "COLIMA_", "GIT_CONFIG", "GIT_EXEC_PATH"))}
    path = ["/usr/bin", "/bin", "/usr/sbin", "/sbin", str(docker.parent)]
    if any((Path(directory) / "docker").exists() for directory in path[:-1]):
        raise ValueError(UNVERIFIED)
    if "glab" in pin:
        glab = _file_pin(pin["glab"], protected)
        path.append(str(glab.parent))
        if any((Path(directory) / "glab").exists() for directory in path[:-1] if directory != str(glab.parent)):
            raise ValueError(UNVERIFIED)
    clean.update(PATH=os.pathsep.join(path), DOCKER_HOST="unix://" + str(socket),
                 DOCKER_CONFIG="/private/var/empty")
    # Publication uses the lane's installed SSH identity. It must not be able to
    # redirect a host bridge connection through an arbitrary local socket.
    clean.pop("SSH_AUTH_SOCK", None)
    clean.pop("SSH_AGENT_PID", None)
    return argv, clean
