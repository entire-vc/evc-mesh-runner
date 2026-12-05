"""One-shot metadata windows on an existing ordinary native resume.

Submission only publishes a private immutable request. Arming records correlation
metadata without replacing its WAIT or acquiring a checkout. The owning Runner
may activate a metadata-only continuation, retaining the unsatisfied business
WAIT. Claim precedes process creation; no retry or recovery replays that window.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import shlex
import sys
import time
import uuid
from pathlib import Path

from . import workspace_requests as spool
from .rendezvous import Refused, _sha, _url, digest, exchange, validate as validate_binding

SPOOL = 'runtime-rendezvous-requests'
FIELDS = spool.FIELDS | {'session', 'checkout_generation', 'wait_sha256', 'owner_url'}


def key(a):
    return 'runtime_rendezvous:' + a.id


def validate(request, agent):
    if not isinstance(request, dict) or set(request) != FIELDS:
        raise Refused('invalid_request')
    spool.validate({k: request[k] for k in spool.FIELDS}, agent)
    import uuid
    try:
        if str(uuid.UUID(request['session'])) != request['session']:
            raise ValueError()
    except (ValueError, TypeError, AttributeError):
        raise Refused('invalid_session') from None
    if (not isinstance(agent, str) or not agent or len(agent) > 80
            or type(request['checkout_generation']) is not int or request['checkout_generation'] < 1
            or not _sha(request['generation']) or not _sha(request['wait_sha256'])
            or not _url(request['owner_url'])):
        raise Refused('invalid_request')


def submit(state, request):
    validate(request, request.get('agent'))
    root = spool.directory(state, request['agent'], SPOOL)
    path = root / (request['request_id'] + '.request.json')
    if path.exists():
        old = spool._read(path)
        validate(old, request['agent'])
        if any(old[k] != request[k] for k in FIELDS - {'created', 'expires'}):
            raise Refused('request_already_bound')
        request = old                  # Repeated submission never renews the lease.
    else:
        if root.exists():
            names = []
            with os.scandir(root) as entries:
                for entry in entries:
                    names.append(entry.name)
                    if len(names) > spool.MAX_REQUESTS * 2:
                        raise Refused('spool_full')
            if sum(n.endswith('.request.json') for n in names) >= spool.MAX_REQUESTS:
                raise Refused('spool_full')
        if not spool._publish(path, request):
            raise Refused('concurrent_submission')
    receipt = root / (request['request_id'] + '.receipt.json')
    return {'request': request, 'receipt': spool._read(receipt) if receipt.exists() else None}


def eligible(a, request, agent):
    validate(request, agent)
    now = time.time()
    if now >= request['expires']:
        return 'rejected_expired'
    if now < request['created']:
        return 'rejected_clock'
    if (a is None or a.agent != agent or a.task_id != request['task']
            or a.id != request['attempt'] or a.session_id != request['session']
            or a.mode != 'work' or a.harness != 'codex' or a.state not in ('waiting', 'ready')
            or spool.generation(a) != request['generation']
            or digest(a.wait) != request['wait_sha256']
            or type(a.checkout.get('generation')) is not int
            or a.checkout['generation'] != request['checkout_generation']
            or not a.wait.get('started')
            or any(a.wait.get(k) for k in ('pending_cleanup', 'retry', 'interactive_prompt_intent',
                                          'native_packet', 'runner_declared', 'unsent_scope_recovery'))):
        return 'rejected_identity'
    return ''


def _transaction(store, operation):
    owned = not store.db.in_transaction
    if owned:
        store.db.execute('BEGIN IMMEDIATE')
    try:
        value = operation()
        if owned:
            store.db.execute('COMMIT')
        return value
    except BaseException:
        if owned and store.db.in_transaction:
            store.db.execute('ROLLBACK')
        raise


def arm(store, agent, request):
    """Called by the owning tick; no wake, lease, WAIT or attempt writes."""
    try:
        validate(request, agent)
    except (ValueError, KeyError, TypeError):
        return 'rejected_schema'

    def operation():
        a = store.get(request['attempt'])
        used = key(a) + ':request:' + request['request_id'] if a else ''
        if a and store.mark(agent, request['task'], used):
            old = store.mark(agent, request['task'], key(a))
            saved = json.loads(old[0]) if old else None
            if (saved and saved['request'] == request and saved['phase'] == 'armed'
                    and not eligible(a, request, agent)):
                return 'armed'
            return 'rejected_used'
        refused = eligible(a, request, agent)
        if refused:
            return refused
        old = store.mark(agent, a.task_id, key(a))
        if old:
            saved = json.loads(old[0])
            if saved['request'] == request:
                return 'armed' if saved['phase'] == 'armed' else 'rejected_used'
            if saved['phase'] != 'closed':
                return 'rejected_busy'
        record = dict(phase='armed', request=copy.deepcopy(request), wait=copy.deepcopy(a.wait),
                      turns=a.turns, wake_text=a.wake_text, metadata_only=False)
        store.mark(agent, a.task_id, used, 'reserved')
        store.mark(agent, a.task_id, key(a), json.dumps(record, sort_keys=True))
        return 'armed'
    return _transaction(store, operation)


def active(store, a):
    old = store.mark(a.agent, a.task_id, key(a))
    record = json.loads(old[0]) if old else None
    return record if record and record['phase'] in ('armed', 'claimed') else None


def activate(store, agent, request, life):
    """Owner tick only: queue one metadata turn without satisfying its WAIT.

    This is not a business wake or an execution admission. All ordinary platform,
    human, native-session and writer gates still apply before a child can start.
    """
    def operation():
        result = arm(store, agent, request)
        if result != 'armed':
            return result
        a = store.get(request['attempt'])
        record = active(store, a)
        if record['metadata_only']:
            return 'armed'
        record['metadata_only'] = True
        if not life.to_ready(a, marks={key(a): json.dumps(record, sort_keys=True)},
                             expect=('waiting', 'ready'), expect_wait=record['wait']):
            raise Refused('activation_changed')
        return 'armed'
    return _transaction(store, operation)


def _same_attempt(a, record):
    """Identity check independent of expiry, so an expired window can close."""
    request = record['request']
    if (a is None or a.id != request['attempt'] or a.task_id != request['task']
            or a.agent != request['agent'] or a.session_id != request['session']
            or a.harness != 'codex' or a.mode != 'work'
            or type(a.checkout.get('generation')) is not int
            or a.checkout['generation'] != request['checkout_generation']):
        return False
    wait = copy.deepcopy(a.wait)
    intent = wait.pop('interactive_prompt_intent', None)
    if intent is not None and (not isinstance(intent, dict)
                               or a.state not in ('starting', 'running', 'unknown')
                               or intent.get('turn') != record['turns'] + 1):
        return False
    turns = record['turns'] + (1 if a.state == 'running' else 0)
    return (wait == record['wait'] and
            (a.turns == turns or a.state == 'unknown' and a.turns in (turns, turns + 1)))


def fresh(store, a, record, context_sha256):
    current = store.get(a.id)
    saved = active(store, a)
    return bool(current is not None and saved == record and record['phase'] == 'claimed'
                and current.state in ('ready', 'starting', 'running')
                and record['binding']['context_sha256'] == context_sha256
                and record['request']['created'] <= time.time() < record['request']['expires']
                and _same_attempt(current, record))


def complete(store, a, outcome, life):
    """After the concrete child ends, close once and restore the preserved WAIT.

    Context drift is quarantined rather than overwriting a newer session/WAIT.
    A terminal receipt is bookkeeping; it never completes the business task.
    """
    def operation():
        current = store.get(a.id)
        record = active(store, a)
        if current is None or record is None:
            return False
        closed = dict(record, phase='closed', outcome=outcome)
        marks = {key(a): json.dumps(closed, sort_keys=True)}
        if not record['metadata_only'] or current.state not in ('ready', 'starting', 'running', 'unknown'):
            store.mark(a.agent, a.task_id, key(a), marks[key(a)])
            return True
        if not _same_attempt(current, record):
            return life.to_unknown(current, marks=marks, expect=current.state,
                                   expect_wait=current.wait)
        if current.state == 'starting':
            if not life.to_ready(current, expect='starting'):
                return False
        return life.to_waiting(current, marks=marks, expect=current.state,
                               expect_wait=current.wait, wait=copy.deepcopy(record['wait']),
                               wake_text=record['wake_text'], pid=0, stamp='')
    return _transaction(store, operation)


def claim(store, a, context_sha256):
    """Consume once, after normal admission made this exact attempt READY.

    The returned metadata is not a shared-result/business or execution permit.
    It must be revalidated at the launch boundary; any subsequent failure closes
    this request rather than creating a different session or retrying it.
    """
    if not _sha(context_sha256):
        raise Refused('invalid_context')

    def operation():
        current = store.get(a.id)
        if current is None or current.state != 'ready':
            return None
        old = store.mark(a.agent, a.task_id, key(a))
        if not old:
            return None
        record = json.loads(old[0])
        request = record['request']
        if record['phase'] != 'armed' or eligible(current, request, a.agent):
            return None
        binding = dict(version=1, rendezvous_id=request['request_id'], agent=a.agent,
                       task=a.task_id, attempt=a.id, session=request['session'],
                       checkout_generation=str(request['checkout_generation']),
                       context_sha256=context_sha256, owner_url=request['owner_url'],
                       created=request['created'], expires=request['expires'])
        record.update(phase='claimed', binding=binding, wait=copy.deepcopy(current.wait),
                      turns=current.turns)
        if not store.compare_mark(a.agent, a.task_id, key(a), old[0], json.dumps(record, sort_keys=True)):
            return None
        return record
    return _transaction(store, operation)


def prompt(state_dir, record):
    """Prepare the fixed metadata join prompt and its private socket endpoint."""
    root = state_dir / "rv"
    root.mkdir(mode=0o700, exist_ok=True)
    stat = root.lstat()
    if root.is_symlink() or stat.st_uid != os.geteuid() or stat.st_mode & 0o777 != 0o700:
        raise Refused("unsafe_endpoint_directory")
    binding = record['binding']
    endpoint = str(root / (uuid.UUID(binding['rendezvous_id']).hex + ".sock"))
    if len(os.fsencode(endpoint)) >= 104:
        raise Refused("endpoint_too_long")
    spec = dict(endpoint=endpoint, binding=binding)
    join = shlex.join([sys.executable, "-m", "mesh_runner", "runtime-rendezvous", "join",
                       "--endpoint", endpoint, "--rendezvous-id", binding['rendezvous_id']])
    text = ("[runner] One metadata-only runtime rendezvous. The original task WAIT remains "
            "unsatisfied. Execute the exact join command once and keep this turn open while it "
            "waits for the supervisor. Do not retry, resume business work, read credentials, "
            "call APIs, or change Mesh state. An acknowledgment is metadata only. After the "
            "command ends, report its metadata outcome and end this native turn; Runner "
            "restores the original WAIT.\nRUNTIME_RENDEZVOUS " + json.dumps(dict(
                endpoint=endpoint, rendezvous_id=binding['rendezvous_id']), sort_keys=True)
            + "\n" + join)
    return spec, text


def checked_reply(operation, result, rendezvous_id):
    """Accept only the operation's bounded protocol response; never reflect errors."""
    if not isinstance(result, dict):
        raise Refused('invalid_reply')
    state = result.get('state')
    if operation in ('snapshot', 'observe') and state in ('pending', 'held'):
        if set(result) != {'state', 'identity'}:
            raise Refused('invalid_reply')
        identity = result['identity']
        if state == 'pending':
            if operation != 'snapshot' or identity is not None:
                raise Refused('invalid_reply')
        else:
            fields = {'binding', 'challenge', 'supervisor_pid', 'supervisor_stamp',
                      'native_pid', 'native_stamp', 'join_pid', 'join_stamp'}
            if not isinstance(identity, dict) or set(identity) != fields:
                raise Refused('invalid_reply')
            validate_binding(identity['binding'])
            if identity['binding']['rendezvous_id'] != rendezvous_id:
                raise Refused('invalid_reply')
            challenge = identity['challenge']
            if (not isinstance(challenge, str) or len(challenge) != 32
                    or any(c not in '0123456789abcdef' for c in challenge)):
                raise Refused('invalid_reply')
            for role in ('supervisor', 'native', 'join'):
                pid, stamp = identity[role + '_pid'], identity[role + '_stamp']
                if (type(pid) is not int or pid <= 0 or not isinstance(stamp, str)
                        or not stamp or len(stamp) > 128
                        or any(ord(c) < 32 or ord(c) > 126 for c in stamp)):
                    raise Refused('invalid_reply')
        return result
    if operation in ('join', 'admit') and state == 'admitted':
        if (set(result) != {'state', 'identity_sha256', 'decision_url', 'registration_sha256'}
                or not _sha(result['identity_sha256'])
                or not _sha(result['registration_sha256']) or not _url(result['decision_url'])):
            raise Refused('invalid_reply')
        return result
    if (operation, state) in (('reject', 'rejected'), ('cancel', 'cancelled')):
        if set(result) == {'state'}:
            return result
    raise Refused('invalid_reply')


def command(argv):
    parser = argparse.ArgumentParser(prog='mesh-runner runtime-rendezvous')
    actions = parser.add_subparsers(dest='operation', required=True)
    request_parser = actions.add_parser('request')
    request_parser.add_argument('--config', required=True)
    request_parser.add_argument('--request-file', required=True)
    request_parser.add_argument('--apply', action='store_true')
    for op in ('join', 'observe', 'snapshot', 'admit', 'reject', 'cancel'):
        p = actions.add_parser(op)
        p.add_argument('--endpoint', required=True)
        p.add_argument('--rendezvous-id', required=True)
        if op == 'admit':
            p.add_argument('--identity-sha256', required=True)
            p.add_argument('--decision-url', required=True)
            p.add_argument('--registration-sha256', required=True)
    args = parser.parse_args(argv)
    try:
        if args.operation == 'request':
            from . import config
            # Private bounded reader rejects symlinks, public modes and large files.
            request = spool._read(Path(args.request_file))
            cfg = config.load(args.config)
            if request.get('agent') not in {a.name for a in cfg.agents}:
                raise Refused('unknown_agent')
            validate(request, request['agent'])
            result = submit(cfg.state_dir, request) if args.apply else {}
            result = {'request_id': request['request_id'], 'submitted': args.apply,
                      'receipt': result.get('receipt')}
        else:
            import uuid
            if str(uuid.UUID(args.rendezvous_id)) != args.rendezvous_id:
                raise Refused('invalid_identity')
            request = dict(version=1, op=args.operation, rendezvous_id=args.rendezvous_id)
            if args.operation == 'admit':
                if (not _sha(args.identity_sha256) or not _sha(args.registration_sha256)
                        or not _url(args.decision_url)):
                    raise Refused('invalid_acknowledgment')
                request.update(identity_sha256=args.identity_sha256, decision_url=args.decision_url,
                               registration_sha256=args.registration_sha256)
            result = checked_reply(args.operation, exchange(args.endpoint, request),
                                   args.rendezvous_id)
            if args.operation == 'admit' and any(result[k] != request[k] for k in
                    ('identity_sha256', 'decision_url', 'registration_sha256')):
                raise Refused('invalid_reply')
    except (ValueError, OSError, TypeError, KeyError):
        print(json.dumps({'error': 'runtime_rendezvous_refused'}))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 2 if result.get('state') in ('rejected', 'cancelled') else 0
