"""Verify and load the release-pinned, private limit router package."""
from __future__ import annotations

import ast
import builtins
import hashlib
import importlib
import importlib.abc
import importlib.util
import io
import os
import re
import stat
import sys
import zipfile
from dataclasses import dataclass
from pathlib import Path
from types import CodeType

PIN_FILE = '_limit_router_pin.py'
RECEIPT = 'limit_router_adapter'
_PACKAGE = '_mesh_runner_limit_adapter'
_MAX_BYTES = 8 * 1024 * 1024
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
    sources: dict[str, CodeType]

    def build(self, config: Path):
        if any(name == _PACKAGE or name.startswith(_PACKAGE + '.') for name in sys.modules):
            raise AdapterRefused('limit-router-adapter-already-loaded')
        loader = _PinnedPackage(self.sources)
        sys.meta_path.insert(0, loader)
        try:
            package = importlib.import_module(_PACKAGE)
            router = package.build_limit_router(config, self.lane)
            if not callable(router):
                raise TypeError()
            return router
        except Exception:
            sys.meta_path.remove(loader)
            for name in tuple(sys.modules):
                if name == _PACKAGE or name.startswith(_PACKAGE + '.'):
                    del sys.modules[name]
            raise AdapterRefused('limit-router-adapter-load-failed') from None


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
                sources[name] = compile(archive.read(entry), str(path), 'exec', dont_inherit=True)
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


class _PinnedPackage(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def __init__(self, sources: dict[str, CodeType]):
        self.sources = sources

    def find_spec(self, fullname, path=None, target=None):
        if fullname in self.sources:
            return importlib.util.spec_from_loader(fullname, self, is_package=fullname == _PACKAGE)
        if fullname.startswith(_PACKAGE + '.'):
            raise ModuleNotFoundError(fullname)
        return None

    def create_module(self, spec):
        return None

    def exec_module(self, module):
        module.__dict__['__builtins__'] = {**vars(builtins), '__import__': _package_import}
        exec(self.sources[module.__name__], module.__dict__)
