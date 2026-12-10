"""Verify the approved Seatbelt wrapper for each enrolled headless route."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import tomllib


PINS_SUFFIX = '.headless-wrapper-pins.json'
VERIFIED_CONFIG = 'verified_config_sha256'


class EnrollmentRefused(ValueError):
    pass


def verify(config_raw: bytes, config_path: Path) -> str | None:
    """Return the SHA-256 of the verified TOML snapshot for an opted-in startup."""
    data = tomllib.loads(config_raw.decode())
    admission = data['runner'].get('artifact_peer_admission')
    if admission is None:
        return None
    brokers = admission.get('broker_sockets') if isinstance(admission, dict) else None
    if not isinstance(brokers, dict) or not brokers:
        raise EnrollmentRefused('headless-enrollment-invalid')
    pins_path = config_path.with_name(config_path.name + PINS_SUFFIX)
    if pins_path.is_symlink() or not pins_path.is_file():
        raise EnrollmentRefused('headless-enrollment-unverified')
    try:
        pins = json.loads(pins_path.read_bytes())
    except (OSError, ValueError):
        raise EnrollmentRefused('headless-enrollment-unverified') from None
    if not isinstance(pins, dict) or not brokers.keys() <= pins.keys():
        raise EnrollmentRefused('headless-enrollment-unverified')

    agents = data.get('agents')
    if not isinstance(agents, list) or any(not isinstance(lane, dict) for lane in agents):
        raise EnrollmentRefused('headless-enrollment-invalid')
    for name in brokers:
        pin = pins[name]
        if (not isinstance(pin, dict) or pin.keys() != {'path', 'sha256'}
                or not isinstance(pin['path'], str) or not isinstance(pin['sha256'], str)
                or not re.fullmatch(r'[0-9a-f]{64}', pin['sha256'])):
            raise EnrollmentRefused('headless-enrollment-unverified')

        lanes = [lane for lane in agents if lane.get('name') == name]
        required = {'harness': 'codex', 'launch_mode': 'headless', 'binary': pin['path']}
        if (len(lanes) != 1
                or any(lanes[0].get(key) != value for key, value in required.items())
                or any(lanes[0].get(key) for key in ('alt', 'task_route_harnesses'))):
            raise EnrollmentRefused('headless-route-mismatch')
        wrapper = Path(pin['path'])
        if (not wrapper.is_absolute() or str(wrapper) != pin['path']
                or wrapper.resolve() != wrapper or not wrapper.is_file()
                or not os.access(wrapper, os.X_OK)):
            raise EnrollmentRefused('headless-wrapper-invalid')
        if hashlib.sha256(wrapper.read_bytes()).hexdigest() != pin['sha256']:
            raise EnrollmentRefused('headless-wrapper-mismatch')
    return hashlib.sha256(config_raw).hexdigest()
