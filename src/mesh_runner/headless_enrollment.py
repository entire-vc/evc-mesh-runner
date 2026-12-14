"""Verify the approved wrapper and confinement for each enrolled headless route."""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import tomllib


PINS_SUFFIX = '.headless-wrapper-pins.json'
VERIFIED_CONFIG = 'verified_config_sha256'
VERIFIED_ROUTES = 'verified_headless_routes'
WRAPPER_HANDOFF = '_MESH_RUNNER_HEADLESS_WRAPPER'
ENROLLABLE = frozenset({'codex', 'zcode'})
SUPERVISOR = 'supervisor'


class EnrollmentRefused(ValueError):
    pass


def verify(config_raw: bytes, config_path: Path) -> str | None:
    """Return the SHA-256 of the verified TOML snapshot for an opted-in startup."""
    enrollment = verify_enrollment(config_raw, config_path)
    return enrollment[0] if enrollment is not None else None


def verify_enrollment(config_raw: bytes, config_path: Path) -> tuple[str, dict] | None:
    """Verify all reachable routes and return their pins tied to the TOML snapshot."""
    data = tomllib.loads(config_raw.decode())
    runner = data['runner']
    admission = runner.get('artifact_peer_admission')
    if admission is None:
        return None
    brokers = admission.get('broker_sockets') if isinstance(admission, dict) else None
    if not isinstance(brokers, dict) or not brokers:
        raise EnrollmentRefused('headless-enrollment-invalid')
    agents = data.get('agents')
    if not isinstance(agents, list) or any(not isinstance(lane, dict) for lane in agents):
        raise EnrollmentRefused('headless-enrollment-invalid')
    guarded = 'lane_write_boundary' in runner
    lanes = {}
    for name in brokers:
        matching = [lane for lane in agents if lane.get('name') == name]
        if len(matching) != 1:
            raise EnrollmentRefused('headless-route-mismatch')
        lane = matching[0]
        mode = lane.get('launch_mode', '')
        if guarded and mode in ('', 'interactive'):
            continue
        if mode != 'headless':
            raise EnrollmentRefused('headless-route-mismatch')
        lanes[name] = lane
    if not lanes:
        return None

    pins_path = config_path.with_name(config_path.name + PINS_SUFFIX)
    if pins_path.is_symlink() or not pins_path.is_file():
        raise EnrollmentRefused('headless-enrollment-unverified')
    try:
        pins = json.loads(pins_path.read_bytes())
    except (OSError, ValueError):
        raise EnrollmentRefused('headless-enrollment-unverified') from None
    if not isinstance(pins, dict) or not lanes.keys() <= pins.keys():
        raise EnrollmentRefused('headless-enrollment-unverified')

    enrolled = {}
    for name, lane in lanes.items():
        pin = pins[name]
        if not isinstance(pin, dict):
            raise EnrollmentRefused('headless-enrollment-unverified')
        alt = lane.get('alt', {})
        task_routes = lane.get('task_route_harnesses', [])
        primary = lane.get('harness')
        if (not isinstance(primary, str) or not isinstance(alt, dict) or primary in alt
                or not isinstance(task_routes, list)
                or any(not isinstance(h, str) or h not in alt for h in task_routes)
                or any(not isinstance(spec, dict) for spec in alt.values())):
            raise EnrollmentRefused('headless-route-mismatch')
        if pin.keys() == {'routes'}:
            routes = pin['routes']
            if not isinstance(routes, dict):
                raise EnrollmentRefused('headless-enrollment-unverified')
        else:
            if alt or task_routes:
                raise EnrollmentRefused('headless-route-mismatch')
            routes = {'codex': pin}
        configured = {primary: lane.get('binary'), **{h: spec.get('binary') for h, spec in alt.items()}}
        if configured.keys() != routes.keys() or not routes.keys() <= ENROLLABLE:
            raise EnrollmentRefused('headless-route-mismatch')
        for harness, route_pin in routes.items():
            path = configured[harness]
            if not _valid_pin(route_pin, guarded=guarded):
                raise EnrollmentRefused('headless-enrollment-unverified')
            if path != route_pin['path']:
                raise EnrollmentRefused('headless-route-mismatch')
            read_verified_wrapper(route_pin)
        enrolled[name] = routes
    return hashlib.sha256(config_raw).hexdigest(), enrolled


def _valid_pin(pin: dict, *, guarded: bool) -> bool:
    if not isinstance(pin, dict):
        return False
    if guarded:
        return pin.keys() == {'path', 'sha256', 'confinement'} and pin['confinement'] == SUPERVISOR
    return pin.keys() == {'path', 'sha256'}


def read_verified_wrapper(pin: dict) -> bytes:
    path, sha256 = pin['path'], pin['sha256']
    if not isinstance(path, str) or not isinstance(sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', sha256):
        raise EnrollmentRefused('headless-enrollment-unverified')
    wrapper = Path(path)
    try:
        physical = (wrapper.is_absolute() and str(wrapper) == path and wrapper.resolve() == wrapper
                    and wrapper.is_file() and os.access(wrapper, os.X_OK))
        contents = wrapper.read_bytes() if physical else None
    except (OSError, RuntimeError, ValueError):
        raise EnrollmentRefused('headless-wrapper-invalid') from None
    if contents is None:
        raise EnrollmentRefused('headless-wrapper-invalid')
    if hashlib.sha256(contents).hexdigest() != sha256:
        raise EnrollmentRefused('headless-wrapper-mismatch')

    return contents


@contextmanager
def snapshot_argv(argv: list[str], handoff: str, directory: Path, *, guarded: bool = False):
    """Run the verified bytes from a private file under the protected delivery directory."""
    try:
        index, pin = json.loads(handoff)
        if (type(index) is not int or not 0 <= index < len(argv)
                or not _valid_pin(pin, guarded=guarded)
                or argv[index] != pin['path']):
            raise ValueError()
    except (ValueError, TypeError):
        raise EnrollmentRefused('headless-route-mismatch') from None
    contents = read_verified_wrapper(pin)
    try:
        staging = tempfile.TemporaryDirectory(prefix='headless-wrapper-', dir=directory)
    except OSError:
        raise EnrollmentRefused('headless-wrapper-snapshot-failed') from None
    with staging as root:
        wrapper = Path(root) / Path(pin['path']).name
        try:
            with wrapper.open('xb') as stream:
                stream.write(contents)
                os.fchmod(stream.fileno(), 0o500)
        except OSError:
            raise EnrollmentRefused('headless-wrapper-snapshot-failed') from None
        yield [*argv[:index], str(wrapper), *argv[index + 1:]]
