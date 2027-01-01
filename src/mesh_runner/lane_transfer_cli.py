"""Explicit offline handoff commands, without config loading or account helpers."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sqlite3

from .auth import codex_profile_id
from .lane_capsule import (_constant, _current, _pairs, _publish_private,
                           _read_private, validate_binding)
from .lane_transfer import Offline, Refused
from .lane_writer_lock import Refused as WriterLockRefused


def _control(path: Path, digest: str):
    raw = _read_private(path, digest)
    if len(raw) > 1024 * 1024:
        raise Refused('control_file_too_large')
    try:
        return json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)
    except (ValueError, UnicodeError, RecursionError):
        raise Refused('invalid_control_json') from None


def _parser():
    parser = argparse.ArgumentParser(prog='mesh-runner lane-transfer',
        description='Transfer scoped offline state. Native stop and OS changes require separate owner gates.')
    operations = parser.add_subparsers(dest='operation', required=True)
    for operation in ('fence-source', 'export-metadata', 'observe-source',
                      'export-native', 'stage-metadata', 'stage-native', 'verify-native-stage',
                      'retire-source', 'activate-target', 'restage-metadata', 'fence-active',
                      'restage-native'):
        sub = operations.add_parser(operation)
        sub.add_argument('--binding', type=Path, required=True)
        sub.add_argument('--binding-sha256', required=True)
        if operation in ('export-metadata', 'observe-source', 'export-native', 'retire-source'):
            sub.add_argument('--output', type=Path, required=True)
        if operation in ('stage-metadata', 'stage-native', 'restage-metadata', 'restage-native'):
            sub.add_argument('--capsule', type=Path, required=True)
            sub.add_argument('--capsule-sha256', required=True)
        if operation in ('export-native', 'stage-native', 'verify-native-stage', 'retire-source',
                         'activate-target', 'restage-native'):
            sub.add_argument('--manifest', type=Path, required=True)
            sub.add_argument('--manifest-sha256', required=True)
        if operation in ('stage-native', 'verify-native-stage', 'activate-target', 'restage-native'):
            sub.add_argument('--metadata', type=Path, required=True)
        if operation in ('verify-native-stage', 'retire-source', 'activate-target'):
            sub.add_argument('--native-sha256', required=True)
        if operation == 'activate-target':
            sub.add_argument('--source-seal', type=Path, required=True)
            sub.add_argument('--source-seal-sha256', required=True)
        if operation in ('restage-metadata', 'restage-native', 'fence-active'):
            names = ('previous-binding',) if operation == 'fence-active' else (
                'previous-binding', 'previous-manifest', 'previous-seal')
            for name in names:
                sub.add_argument('--' + name, type=Path, required=True)
                sub.add_argument('--' + name + '-sha256', required=True)
        if operation in ('restage-metadata', 'restage-native'):
            sub.add_argument('--previous-native-sha256', required=True)
        if operation == 'observe-source':
            sub.add_argument('--contexts', type=Path, required=True)
            sub.add_argument('--contexts-sha256', required=True)
    return parser


def _prepare(args):
    binding = _control(args.binding, args.binding_sha256)
    validate_binding(binding)
    endpoint = ('target' if args.operation.startswith('stage-')
                or args.operation in ('verify-native-stage', 'activate-target', 'restage-metadata',
                                      'restage-native')
                else 'source')
    _current(binding[endpoint])
    # Read all explicit control files before taking the state lock or writing.
    manifest = None
    contexts = None
    previous_binding = previous_manifest = None
    if args.operation in ('export-native', 'stage-native', 'verify-native-stage', 'retire-source',
                          'activate-target', 'restage-native'):
        manifest = _control(args.manifest, args.manifest_sha256)
    if args.operation in ('restage-metadata', 'restage-native', 'fence-active'):
        previous_binding = _control(args.previous_binding, args.previous_binding_sha256)
        validate_binding(previous_binding)
    if args.operation in ('restage-metadata', 'restage-native'):
        previous_manifest = _control(args.previous_manifest, args.previous_manifest_sha256)
    if args.operation == 'observe-source':
        contexts = _control(args.contexts, args.contexts_sha256)
        if (not isinstance(contexts, dict)
                or set(contexts) != {'version', 'tmux_binary', 'tmux_sha256',
                                    'tmux_socket', 'native_groups'}
                or type(contexts['version']) is not int or contexts['version'] != 1
                or not isinstance(contexts['tmux_binary'], str)
                or not isinstance(contexts['tmux_socket'], str)):
            raise Refused('invalid_context_inventory')
    result = dict(version=1, operation=args.operation, lane=binding['lane'],
                  transfer=binding['transfer'])
    with Offline(Path(binding[endpoint]['state_dir'])) as offline:
        if args.operation == 'fence-source':
            if binding.get('shared_endpoint') == 'target':
                raise Refused('active_export_source_required')
            offline.fence_source(binding['lane'], binding['transfer'])
            result['phase'] = 'exporting'
        elif args.operation == 'fence-active':
            result.update(offline.fence_active(binding, previous_binding=previous_binding))
        elif args.operation == 'export-metadata':
            profile = codex_profile_id({'CODEX_HOME': binding['source']['native_home']},
                                       binding['codex_profile'])
            result['sha256'] = offline.export_metadata(binding, args.output, auth_profiles={profile})
        elif args.operation == 'observe-source':
            observation = offline.check_source_quiescence(binding,
                tmux_binary=Path(contexts['tmux_binary']), tmux_sha256=contexts['tmux_sha256'],
                tmux_socket=Path(contexts['tmux_socket']), native_groups=contexts['native_groups'])
            raw = json.dumps(observation, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
            result.update(observation_only=True, sha256=_publish_private(raw, args.output))
        elif args.operation == 'export-native':
            result['sha256'] = offline.export_native(binding, manifest, args.output)
        elif args.operation == 'stage-metadata':
            offline.import_metadata(args.capsule, expected_sha256=args.capsule_sha256, binding=binding)
            result.update(phase='staged', metadata_sha256=args.capsule_sha256)
        elif args.operation == 'restage-metadata':
            result.update(offline.restage_metadata(args.capsule,
                expected_sha256=args.capsule_sha256, binding=binding,
                previous_binding=previous_binding, previous_manifest=previous_manifest,
                previous_native_sha256=args.previous_native_sha256,
                previous_seal_path=args.previous_seal,
                previous_seal_sha256=args.previous_seal_sha256))
        elif args.operation == 'stage-native':
            result.update(offline.stage_native(args.capsule, expected_sha256=args.capsule_sha256,
                binding=binding, manifest=manifest, metadata_path=args.metadata))
        elif args.operation == 'restage-native':
            result.update(offline.restage_native(args.capsule,
                expected_sha256=args.capsule_sha256, binding=binding, manifest=manifest,
                metadata_path=args.metadata, previous_binding=previous_binding,
                previous_manifest=previous_manifest, previous_native_sha256=args.previous_native_sha256,
                previous_seal_path=args.previous_seal, previous_seal_sha256=args.previous_seal_sha256))
        elif args.operation == 'verify-native-stage':
            result.update(offline.verify_native_stage(binding, manifest=manifest,
                metadata_path=args.metadata, expected_native_sha256=args.native_sha256))
        elif args.operation == 'retire-source':
            result.update(offline.retire_source(binding, manifest=manifest,
                expected_native_sha256=args.native_sha256, destination=args.output))
        elif args.operation == 'activate-target':
            result.update(offline.activate_target(binding, manifest=manifest,
                metadata_path=args.metadata, expected_native_sha256=args.native_sha256,
                source_seal_path=args.source_seal, source_seal_sha256=args.source_seal_sha256))
    return result


def command(argv=None):
    args = _parser().parse_args(argv)
    try:
        result = _prepare(args)
    except (Refused, WriterLockRefused) as exc:
        reason = str(exc)
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,79}', reason):
            reason = 'operation_refused'
        print(json.dumps(dict(refused=True, reason=reason), sort_keys=True))
        return 3
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, RecursionError):
        # Exception messages can contain private paths, malformed input or values.
        print(json.dumps(dict(refused=True, reason='invalid_state_or_input'), sort_keys=True))
        return 3
    print(json.dumps(result, sort_keys=True))
    return 0
