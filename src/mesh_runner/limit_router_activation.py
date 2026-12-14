"""Verify and load the release-pinned, private limit router package."""
from __future__ import annotations

import ast
import base64
import builtins
import hashlib
import importlib
import importlib.abc
import importlib.util
import io
import json
import os
import re
import socket
import stat
import subprocess
import sys
import threading
import time
import zipfile
from dataclasses import dataclass, fields
from pathlib import Path
PIN_FILE = '_limit_router_pin.py'
RECEIPT = 'limit_router_adapter'
_PACKAGE = '_mesh_runner_limit_adapter'
_MAX_BYTES = 8 * 1024 * 1024
_MAX_FRAME = 2 * _MAX_BYTES
_TIMEOUT = 30
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


class AdapterRefused(RuntimeError):
    pass


def parse_pin(raw: bytes | None) -> dict[str, str] | None:
    if raw is None:
        return None  # Releases predating this activation may still be rolled back to.
    try:
        assignment, = ast.parse(raw).body
        if not isinstance(assignment, ast.Assign):
            raise ValueError()
        name, = assignment.targets
        if not isinstance(name, ast.Name) or name.id != 'PIN':
            raise ValueError()
        pin = ast.literal_eval(assignment.value)
        if pin is None:
            return None
        if (type(pin) is not dict or pin.keys() != {'lane', 'sha256'}
                or not isinstance(pin['lane'], str) or not pin['lane']
                or not isinstance(pin['sha256'], str) or not re.fullmatch('[0-9a-f]{64}', pin['sha256'])):
            raise ValueError()
        return pin
    except (SyntaxError, ValueError, TypeError):
        raise AdapterRefused('limit-router-adapter-pin-invalid') from None


def _read_bundle(release: Path) -> bytes:
    try:
        release_fd = os.open(release, _DIR_FLAGS)
        try:
            directory_fd = os.open('activation', _DIR_FLAGS, dir_fd=release_fd)
            try:
                fd = os.open('limit-router.zip', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                             dir_fd=directory_fd)
                with os.fdopen(fd, 'rb') as stream:
                    if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                        raise OSError()
                    raw = stream.read(_MAX_BYTES + 1)
            finally:
                os.close(directory_fd)
        finally:
            os.close(release_fd)
    except OSError:
        raise AdapterRefused('limit-router-adapter-path-invalid') from None
    if len(raw) > _MAX_BYTES:
        raise AdapterRefused('limit-router-adapter-package-invalid')
    return raw


@dataclass(frozen=True)
class VerifiedAdapter:
    lane: str
    sources: dict[str, bytes]

    def build(self, config: Path):
        router = _Router({
            "lane": self.lane, "config": str(config),
            "sources": {name: base64.b64encode(code).decode("ascii")
                        for name, code in self.sources.items()},
        })
        try:
            router._start_worker(time.monotonic() + _TIMEOUT)
        except (OSError, ValueError, EOFError):
            router.close()
            raise AdapterRefused('limit-router-adapter-load-failed') from None
        return router


def verify(release: Path, pin: dict[str, str], lanes: list[str]) -> VerifiedAdapter:
    lane = pin['lane']
    if lanes.count(lane) != 1:
        raise AdapterRefused('limit-router-adapter-lane-mismatch')
    raw = _read_bundle(release)
    if hashlib.sha256(raw).hexdigest() != pin['sha256']:
        raise AdapterRefused('limit-router-adapter-digest-mismatch')
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            entries = archive.infolist()
            if len(entries) > 256 or sum(entry.file_size for entry in entries) > _MAX_BYTES:
                raise ValueError()
            sources = {}
            for entry in entries:
                stem, suffix = os.path.splitext(entry.filename)
                if suffix != '.py' or not stem.isidentifier() or entry.orig_filename != entry.filename:
                    raise ValueError()
                name = _PACKAGE if stem == '__init__' else _PACKAGE + '.' + stem
                if name in sources:
                    raise ValueError()
                path = release / 'activation' / 'limit-router.zip' / entry.filename
                code = archive.read(entry)
                compile(code, str(path), 'exec', dont_inherit=True)
                sources[name] = code
            if _PACKAGE not in sources:
                raise ValueError()
    except (OSError, EOFError, ValueError, SyntaxError, RuntimeError, zipfile.BadZipFile):
        raise AdapterRefused('limit-router-adapter-package-invalid') from None
    return VerifiedAdapter(lane, sources)


def _package_import(name, globals=None, locals=None, fromlist=(), level=0):
    # Private dependencies use relative imports from this verified package. The
    # signed component is trusted code, so this is a dependency rule, not a sandbox.
    if not level and name.partition('.')[0] not in sys.stdlib_module_names | {'mesh_runner'}:
        raise ImportError('limit router adapter dependency must be bundled')
    return builtins.__import__(name, globals, locals, fromlist, level)


class _PinnedPackage(importlib.abc.MetaPathFinder, importlib.abc.SourceLoader):
    def __init__(self, sources: dict[str, bytes]):
        self.sources = sources
        self.files = {self.get_filename(name): code for name, code in sources.items()}

    def find_spec(self, fullname, path=None, target=None):
        if fullname in self.sources:
            return importlib.util.spec_from_loader(fullname, self, is_package=fullname == _PACKAGE)
        if fullname.startswith(_PACKAGE + '.'):
            raise ModuleNotFoundError(fullname)
        return None

    def get_filename(self, fullname):
        suffix = '__init__' if fullname == _PACKAGE else fullname.rpartition('.')[2]
        return f'{_PACKAGE}/{suffix}.py'

    def get_data(self, path):
        if path not in self.files:
            raise OSError("unavailable adapter source")
        return self.files[path]

    def exec_module(self, module):
        module.__dict__['__builtins__'] = {**vars(builtins), '__import__': _package_import}
        super().exec_module(module)


def _timeout(channel, deadline):
    channel.settimeout(None if deadline is None else max(0.001, deadline - time.monotonic()))
    if deadline is not None and time.monotonic() >= deadline:
        raise TimeoutError()


def _send(channel, value, deadline=None):
    raw = json.dumps(value).encode("utf-8")
    if len(raw) > _MAX_FRAME:
        raise ValueError("adapter frame too large")
    _timeout(channel, deadline)
    channel.sendall(len(raw).to_bytes(4, "big") + raw)


def _read(channel, size, deadline):
    data = bytearray()
    while len(data) < size:
        _timeout(channel, deadline)
        chunk = channel.recv(size - len(data))
        if not chunk:
            raise EOFError()
        data.extend(chunk)
    return data


def _receive(channel, deadline=None):
    size = int.from_bytes(_read(channel, 4, deadline), "big")
    if size > _MAX_FRAME:
        raise ValueError("adapter frame too large")
    return json.loads(_read(channel, size, deadline))


class _Router:
    def __init__(self, setup):
        self.setup = setup
        self.channel = None
        self.process = None
        self.closed = False
        self.lock = threading.Lock()

    def _start_worker(self, deadline):
        self.channel, child = socket.socketpair()
        with child:
            self.process = subprocess.Popen(
                [sys.executable, "-P", "-m", "mesh_runner.limit_router_activation", str(child.fileno())],
                pass_fds=(child.fileno(),), stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        _send(self.channel, self.setup, deadline)
        if _receive(self.channel, deadline) != {"ready": True}:
            raise ValueError("adapter worker did not report readiness")

    def __call__(self, request):
        from .limit_routing import LimitRequest

        payload = {field.name: getattr(request, field.name) for field in fields(LimitRequest)
                   if field.name not in {"admission", "writer_stopped"}}
        if request.admission is not None:
            payload["admission"] = {"profile_id": request.admission.profile_id,
                                    "work_intake": request.admission.work_intake}
        with self.lock:
            if self.closed:
                return False
            deadline = time.monotonic() + _TIMEOUT
            completed = False
            try:
                if self.process is not None and self.process.poll() is not None:
                    self._stop_worker()
                if self.channel is None:
                    self._start_worker(deadline)
                _send(self.channel, payload, deadline)
                while True:
                    message = _receive(self.channel, deadline)
                    if message == {"writer": True}:
                        _send(self.channel, {"stopped": request.writer_stopped() is True}, deadline)
                    elif isinstance(message, dict) and type(message.get("result")) is bool:
                        completed = True
                        return message["result"]
                    else:
                        raise ValueError()
            except (OSError, ValueError, EOFError):
                return False
            finally:
                if not completed:
                    # The adapter may have committed before losing its reply.
                    # A later request can start a worker without replaying this one.
                    self._stop_worker()

    def close(self):
        with self.lock:
            self.closed = True
            self._stop_worker()

    def _stop_worker(self):
        channel, process = self.channel, self.process
        self.channel = self.process = None
        if channel is not None:
            channel.close()
        if process is None:
            return
        try:
            process.wait(timeout=1)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def _serve(channel):
    setup = _receive(channel)
    sources = {name: base64.b64decode(raw, validate=True) for name, raw in setup["sources"].items()}
    sys.meta_path.insert(0, _PinnedPackage(sources))
    package = importlib.import_module(_PACKAGE)
    router = package.build_limit_router(Path(setup["config"]), setup["lane"])
    if not callable(router):
        raise TypeError()
    _send(channel, {"ready": True})

    while True:
        try:
            payload = _receive(channel)
        except EOFError:
            return
        _route(channel, router, payload)


def _route(channel, router, payload):
    from .limit_routing import LimitRequest, ReleasedAdmission

    payload["evidence"] = tuple(tuple(item) for item in payload["evidence"])
    if "admission" in payload:
        payload["admission"] = ReleasedAdmission(**payload["admission"])
    owner = threading.get_ident()
    active = True

    def writer_stopped():
        if not active or threading.get_ident() != owner:
            return False
        _send(channel, {"writer": True})
        return _receive(channel) == {"stopped": True}

    try:
        result = router(LimitRequest(**payload, writer_stopped=writer_stopped)) is True
    except Exception:
        result = False
    finally:
        active = False
    _send(channel, {"result": result})


if __name__ == "__main__":
    with socket.socket(fileno=int(sys.argv[1])) as channel:
        _serve(channel)
