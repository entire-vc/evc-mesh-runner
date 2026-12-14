"""Optional provenance of the guarded supervisor's normal startup.

The private install-plan projection is provisioned by the authorized installer
from its independently verified signed plan. The observer compares the reported
plan digest and activation tree with that signed plan. Local files alone do not
establish a signature or protect against an actor with the service UID.
"""

from __future__ import annotations

import hashlib
import importlib.machinery
import json
import os
from pathlib import Path
import re
import socket
import stat
import sys
import tempfile
import threading
import time

from . import __version__

MODULES = ("workspace", "workspace_requests",
           "store", "runner", "config", "adapters/base")
PLAN = "supervisor-provenance-plan.json"
RECEIPT = "supervisor-startup-provenance.json"
OPERATION = "supervisor-startup-provenance-v1"
SOCKET = "observe.sock"
_PLAN_FIELDS = {"version", "release", "tree", "install_plan_sha256", "interpreter", "git"}
_RUNTIME_FIELDS = {"service_uid", "argv_sha256", "cwd", "launch_env_sha256",
                   "process_executable_sha256", "python_optimize"}
_LAUNCH_ENV = ("PYTHONPATH", "PYTHONHOME", "PYTHONSAFEPATH", "PYTHONNOUSERSITE",
               "PYTHONPYCACHEPREFIX", "PYTHONUSERBASE", "PYTHONPLATLIBDIR",
               "PYTHONEXECUTABLE", "PYTHONSTARTUP", "PYTHONWARNINGS", "PYTHONINSPECT", "PYTHONOPTIMIZE",
               "PYTHONBREAKPOINT", "__PYVENV_LAUNCHER__", "DYLD_INSERT_LIBRARIES",
               "DYLD_LIBRARY_PATH", "DYLD_FRAMEWORK_PATH", "LD_PRELOAD", "LD_LIBRARY_PATH")
_MAX_JSON = 32 * 1024
_MAX_BINARY = 64 * 1024 * 1024
_MAX_SOURCE = 4 * 1024 * 1024
_MACHINERY = importlib.machinery


class Refused(ValueError):
    def __init__(self):
        super().__init__("Supervisor provenance unavailable")


class ObservationRefused(ValueError):
    """A fixed protocol code, independent of request and file contents."""


def _require(condition):
    if not condition:
        raise Refused()


def encode(value) -> bytes:
    return json.dumps(value, sort_keys=True, allow_nan=False).encode("ascii")


def _digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _sha(value):
    return type(value) is str and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _keys(value, fields):
    return type(value) is dict and value.keys() == fields


def _path(value):
    _require(type(value) is str and 0 < len(value) <= 1024 and all(c.isprintable() for c in value))
    path = Path(value)
    _require(path.is_absolute() and path.resolve(strict=True) == path and str(path) == value)
    return path


def _identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_uid, info.st_nlink,
            info.st_ctime_ns, info.st_mtime_ns)


def _read(path: Path, size: int, *, private=False, executable=False) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(fd)
        _require(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= size
                 and (executable or before.st_nlink == 1))
        if private:
            _require(before.st_uid == os.getuid() and stat.S_IMODE(before.st_mode) == 0o600)
        if executable:
            _require(before.st_mode & 0o111 and not before.st_mode & 0o022)
        raw = stream.read(before.st_size + 1)
        _require(len(raw) == before.st_size and _identity(before) == _identity(os.fstat(fd))
                 and _identity(before) == _identity(path.stat(follow_symlinks=False)))
        return raw


def _unique_pairs(pairs):
    value = dict(pairs)
    _require(len(value) == len(pairs))
    return value


def _json(path: Path) -> dict:
    return json.loads(_read(path, _MAX_JSON, private=True), object_pairs_hook=_unique_pairs)


def _artifact(value, *, executable=False, expected=None):
    _require(_keys(value, {"path", "sha256"}) and _sha(value["sha256"]))
    path = _path(value["path"])
    _require(expected is None or path == expected)
    limit = _MAX_BINARY if executable else _MAX_SOURCE
    _require(_digest(_read(path, limit, executable=executable)) == value["sha256"])


def _check_state(state: Path):
    info = state.stat(follow_symlinks=False)
    _require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077)


def _plan(state, source, binding):
    from . import lane_write_policy, launch_guard

    value = _json(state / PLAN)
    release = str(source.parents[1])
    _require(_keys(value, _PLAN_FIELDS | {"runtime", "operator"})
             and type(value["version"]) is int and value["version"] == 2
             and value["release"] == binding["release"] == release
             and value["tree"] == binding["tree"] and _sha(value["tree"])
             and _sha(value["install_plan_sha256"]) and binding["state"] == str(state))
    if lane_write_policy.VERIFIED_PROFILE in binding:
        _require(value["install_plan_sha256"] == binding.get(launch_guard.DISPATCH_PLAN_SHA256))
    runtime = value["runtime"]
    _require(_keys(runtime, _RUNTIME_FIELDS) and type(runtime["service_uid"]) is int
             and runtime["service_uid"] >= 0 and _sha(runtime["argv_sha256"])
             and type(runtime["python_optimize"]) is int and runtime["python_optimize"] >= 0
             and _sha(runtime["launch_env_sha256"]) and _sha(runtime["process_executable_sha256"]))
    _path(runtime["cwd"])
    operator = value["operator"]
    _require(_keys(operator, {"uid", "gid", "directory"})
             and type(operator["uid"]) is int and operator["uid"] >= 0
             and operator["uid"] not in (os.getuid(), os.geteuid(), runtime["service_uid"])
             and type(operator["gid"]) is int and operator["gid"] >= 0)
    _path(operator["directory"])
    return value


def _launch_environment() -> str:
    # Hash only the fixed, non-secret Python launch controls. Never enumerate
    # the process environment or include any credential fields.
    return _digest(encode({name: os.getenv(name) for name in _LAUNCH_ENV}))


def _recheck(condition, code):
    if not condition:
        raise ObservationRefused(code)


class _RecordedLoader(_MACHINERY.SourceFileLoader):
    def __init__(self, name, path, recorder, key):
        super().__init__(name, path)
        self.recorder = recorder
        self.key = key
        self.digest = None

    def get_code(self, fullname):
        # Compile exactly the bytes hashed here. Cache headers do not authenticate bytecode.
        self.digest = None
        try:
            raw = _read(Path(self.path), _MAX_SOURCE)
        except (OSError, ValueError):
            return super().get_code(fullname)
        # Inherit the interpreter's startup optimization. An explicit compile
        # option would reject valid startup levels such as PYTHONOPTIMIZE=3.
        code = self.source_to_code(raw, self.path)
        self.digest = _digest(raw)
        return code

    def exec_module(self, module):
        super().exec_module(module)
        if self.digest is not None:
            self.recorder.loaded[self.key] = (module, self, self.digest)


class _Recorder:
    def __init__(self, state, source, plan):
        self.state, self.source, self.plan = state, source, plan
        self.python_optimize = sys.flags.optimize
        self.modules = {f"mesh_runner.{name.replace('/', '.')}": name for name in MODULES}
        self.loaded = {}

    def find_spec(self, fullname, path, target=None):
        key = self.modules.get(fullname)
        if key is None:
            return None
        spec = _MACHINERY.PathFinder.find_spec(fullname, path, target)
        expected = self.source / (key + ".py")
        if spec is not None and type(spec.loader) is _MACHINERY.SourceFileLoader and spec.origin == str(expected):
            spec.loader = _RecordedLoader(fullname, spec.origin, self, key)
        return spec

    def artifacts(self):
        _require(self.loaded.keys() == set(MODULES))
        result = {}
        for fullname, key in self.modules.items():
            module, loader, digest = self.loaded[key]
            expected = self.source / (key + ".py")
            spec = module.__spec__
            _require(sys.modules.get(fullname) is module and spec is not None
                     and spec.loader is loader and spec.origin == str(expected))
            entry = {"path": spec.origin, "sha256": digest}
            _artifact(entry, expected=expected)
            result[key] = entry
        return result


def arm(argv) -> _Recorder | None:
    """Run before the CLI imports Runner. The guarded handoff already owns its lock."""
    if argv[:1] != ["run"]:
        return None
    from . import launch_guard

    handoff = os.environ.get(launch_guard.HANDOFF)
    if not handoff:
        return None
    try:
        binding = json.loads(handoff)
        state = _path(binding["state"])
        if not (state / PLAN).exists():
            return None
        _check_state(state)
        fd = binding["fd"]
        _require(type(fd) is int and fd >= 3)
        launch_guard.assert_held(fd, state / "runner.lock")
        source = Path(__file__).resolve().parent
        recorder = _Recorder(state, source, _plan(state, source, binding))
        # Keep precedence for built-in or separately installed finders. A module
        # loaded through any other route cannot contribute to this receipt.
        sys.meta_path.insert(sys.meta_path.index(_MACHINERY.PathFinder), recorder)
        return recorder
    except (OSError, ValueError, TypeError, KeyError, RuntimeError):
        return None


def publish(recorder, runner) -> dict | None:
    from . import launch_guard, native_result_process
    from .adapters.base import precise_stamp

    state = recorder.state
    try:
        sys.meta_path.remove(recorder)
        _require(runner.cfg.state_dir.resolve() == state and runner._lock is not None)
        launch_guard.assert_held(runner._lock.fileno(), state / "runner.lock")
        binding = _json(state / launch_guard.MARKER)
        plan = _plan(state, recorder.source, binding)
        _require(plan == recorder.plan and plan["interpreter"]["path"] == str(Path(sys.executable).resolve()))
        _artifact(plan["interpreter"], executable=True)
        _artifact(plan["git"], executable=True)
        pid = os.getpid()
        start = precise_stamp(pid)
        _require(bool(start) and type(runner.cfg.source_preparation_enabled) is bool)
        executable = native_result_process.snapshot(pid)["executable_sha256"]
        receipt = {**{field: plan[field] for field in _PLAN_FIELDS},
                   "runner_version": __version__, "process": {"pid": pid, "start": start},
                   "argv_sha256": _digest(encode(sys.orig_argv)), "cwd": str(Path.cwd().resolve()),
                   "launch_env_sha256": _launch_environment(),
                   "process_executable_sha256": executable,
                   "python_optimize": recorder.python_optimize,
                   "modules": recorder.artifacts(), "source_preparation_enabled": runner.cfg.source_preparation_enabled}
        with tempfile.NamedTemporaryFile(dir=state, prefix=".startup-provenance-", delete=False) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(encode(receipt))
                stream.flush()
                os.fsync(stream.fileno())
                temporary.replace(state / RECEIPT)
            finally:
                temporary.unlink(missing_ok=True)
        return receipt
    except (OSError, ValueError, TypeError, KeyError, RuntimeError):
        return None


def _observe(recorder, runner, receipt, observer_uid) -> dict:
    from . import lane_write_policy, launch_guard, native_result_process
    from .adapters.base import precise_stamp

    state, source, plan = recorder.state, recorder.source, recorder.plan
    expected = plan["runtime"]

    def check_runtime():
        launch_guard.assert_held(runner._lock.fileno(), state / "runner.lock")
        pid = os.getpid()
        start = precise_stamp(pid)
        _recheck(bool(start) and receipt["process"] == {"pid": pid, "start": start}, "process_mismatch")
        _recheck(os.getuid() == os.geteuid() == expected["service_uid"], "uid_mismatch")
        executable = native_result_process.snapshot(pid)["executable_sha256"]
        _recheck(receipt["process_executable_sha256"] == expected["process_executable_sha256"] == executable,
                 "interpreter_mismatch")
        _recheck(receipt["argv_sha256"] == expected["argv_sha256"] == _digest(encode(sys.orig_argv)),
                 "argv_mismatch")
        _recheck(receipt["python_optimize"] == expected["python_optimize"] == sys.flags.optimize,
                 "python_optimization_mismatch")
        _recheck(receipt["cwd"] == expected["cwd"] == str(Path.cwd().resolve()), "cwd_mismatch")
        _recheck(receipt["launch_env_sha256"] == expected["launch_env_sha256"] == _launch_environment()
                 and os.getenv("PYTHONPATH") == str(source.parent), "env_mismatch")
        _recheck(runner.cfg.source_preparation_enabled is receipt["source_preparation_enabled"] is False,
                 "startup_flag_mismatch")

    cfg = runner.cfg

    def check_activation(binding):
        _recheck(runner.cfg is cfg and _plan(state, source, binding) == plan, "activation_mismatch")
        if cfg.lane_write_boundary is None:
            return None
        try:
            _recheck(cfg.guarded_reload is not None and lane_write_policy.VERIFIED_PROFILE in binding,
                     "activation_mismatch")
            return cfg.guarded_reload.readback(cfg, binding)
        except (OSError, ValueError, KeyError, launch_guard.GuardRefused) as exc:
            raise ObservationRefused("activation_mismatch") from exc

    check_runtime()
    _check_state(state)
    binding = _json(state / launch_guard.MARKER)
    loaded = check_activation(binding)
    _recheck(encode(_json(state / RECEIPT)) == encode(receipt), "receipt_mismatch")
    _recheck(launch_guard.target_identity(source.parents[1]) == plan["tree"], "release_mismatch")
    _recheck(str(Path(sys.executable).resolve()) == plan["interpreter"]["path"], "interpreter_mismatch")
    _artifact(plan["interpreter"], executable=True)
    _artifact(plan["git"], executable=True)
    _recheck(recorder.artifacts() == receipt["modules"], "modules_mismatch")
    _recheck(_json(state / launch_guard.MARKER) == binding, "activation_mismatch")
    _recheck(check_activation(binding) == loaded, "activation_mismatch")
    _recheck(encode(_json(state / RECEIPT)) == encode(receipt), "receipt_mismatch")
    check_runtime()
    observation = {"host": socket.gethostname(), "observer_uid": observer_uid,
                   "observed_unix": time.time(), "service_uid": expected["service_uid"]}
    if loaded is not None:
        observation["loaded_config_sha256"] = loaded
    return {"version": 1, "ok": True, "operation": OPERATION, "startup": receipt,
            "observation": observation}


def operator_reply(conn, operator_uid, observe, *, identify_peer) -> dict:
    try:
        _, peer_uid = identify_peer(conn)
        _recheck(peer_uid == operator_uid and peer_uid not in (os.getuid(), os.geteuid()), "peer_denied")
        _recheck(conn.recv(1) == b"", "invalid_request")
        return observe(peer_uid)
    except ObservationRefused as exc:
        return {"version": 1, "ok": False, "error": str(exc)}
    except (OSError, ValueError, TypeError, KeyError, RuntimeError):
        return {"version": 1, "ok": False, "error": "unavailable"}


def _remove_stale_operator_socket(endpoint: Path, group: int) -> None:
    try:
        info = endpoint.lstat()
    except FileNotFoundError:
        return
    _require(stat.S_ISSOCK(info.st_mode) and info.st_uid == os.geteuid()
             and info.st_gid == group and stat.S_IMODE(info.st_mode) == 0o660)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
        probe.settimeout(.2)
        try:
            probe.connect(str(endpoint))
        except ConnectionRefusedError:
            current = endpoint.lstat()
            _require((current.st_dev, current.st_ino) == (info.st_dev, info.st_ino))
            endpoint.unlink()
        else:
            raise Refused()


def start_operator(recorder, runner, stop: threading.Event) -> threading.Thread:
    from . import rendezvous

    operator = recorder.plan["operator"]
    directory = _path(operator["directory"])
    endpoint = directory / SOCKET
    boundary = runner.cfg.lane_write_boundary
    _require(boundary is None or endpoint == boundary.provenance_socket)
    receipt = publish(recorder, runner)
    _require(receipt is not None)
    info = directory.stat()
    _require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and info.st_gid == operator["gid"]
             and stat.S_IMODE(info.st_mode) == 0o710)
    _require(len(os.fsencode(endpoint)) <= 103)
    if boundary is not None:
        # publish() verified that this process holds the supervisor singleton.
        _remove_stale_operator_socket(endpoint, operator["gid"])
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    bound = None

    def cleanup():
        listener.close()
        if bound is not None:
            try:
                info = endpoint.lstat()
                if (info.st_dev, info.st_ino) == bound:
                    endpoint.unlink()
            except OSError:
                pass

    try:
        listener.bind(str(endpoint))
        info = endpoint.lstat()
        bound = info.st_dev, info.st_ino
        if info.st_gid != operator["gid"]:
            os.chown(endpoint, -1, operator["gid"], follow_symlinks=False)
        endpoint.chmod(0o660)
        listener.listen(4)
        listener.settimeout(.2)
    except OSError:
        cleanup()
        raise

    def serve():
        try:
            while not stop.is_set():
                try:
                    conn, _ = listener.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                try:
                    with conn:
                        conn.settimeout(.5)
                        reply = operator_reply(conn, operator["uid"],
                                               lambda uid: _observe(recorder, runner, receipt, uid),
                                               identify_peer=rendezvous.peer_identity)
                        if not stop.is_set():
                            conn.sendall(encode(reply) + b"\n")
                except OSError:
                    continue
        finally:
            cleanup()

    thread = threading.Thread(target=serve, daemon=True, name=OPERATION)
    try:
        thread.start()
    except RuntimeError:
        cleanup()
        raise
    return thread
