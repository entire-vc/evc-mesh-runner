"""Bounded owner-tick pause of an exact received interactive prompt.

The CLI only publishes requests. The owner kills the registered driver group,
rechecks the durable evidence, then uses ordinary unsent reconciliation. A durable
pause survives restart until explicitly resumed; it never consumes a wake or ACK.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import sqlite3
import time
from pathlib import Path

from . import delivery_requests, interactive, workspace_requests as spool
from .adapters.base import group_alive, interrupt_group, proc_stamp
from .mesh import MeshError

SPOOL = 'unsent-owner-pauses'
FIELDS = delivery_requests.FIELDS | {'op', 'pid', 'stamp'}
CHECKOUT_FIELD = 'checkout_sha256'


def checkout_key(a):
    return 'unsent_owner_checkout:' + a.id


def checkout_sha(lease):
    if not lease.get('token'):
        return ''
    identity = {k: lease.get(k) for k in ('token', 'generation', 'session_id', 'request_id')}
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()


def key(a):
    return 'unsent_owner_pause:' + a.id


def held(runner, a):
    mark = runner.store.mark(a.agent, a.task_id, key(a))
    return bool(mark and mark[0])


def snapshot(state, agent, attempt):
    out = delivery_requests.snapshot(state, agent, attempt)
    db = sqlite3.connect((state / 'runner.sqlite').resolve(strict=True).as_uri() + '?mode=ro', uri=True)
    try:
        row = db.execute('SELECT pid,stamp,task_id,wake_text,wait,checkout FROM attempts WHERE id=? AND agent=?', (attempt, agent)).fetchone()
        if row is None:
            raise ValueError('attempt-not-owned-by-agent')
        pause = db.execute('SELECT value FROM marks WHERE agent=? AND task_id=? AND key=?',
                           (agent, row[2], 'unsent_owner_pause:' + attempt)).fetchone()
        released = db.execute('SELECT value FROM marks WHERE agent=? AND task_id=? AND key=?',
                              (agent, row[2], 'unsent_owner_checkout:' + attempt)).fetchone()
        binding = json.loads(released[0]) if released and released[0] else {}
        pending = {k: v for k, v in json.loads(row[4]).items() if k != 'interactive_prompt_intent'}
        return {**out, 'pid': row[0], 'stamp': row[1], 'paused': bool(pause and pause[0]),
                CHECKOUT_FIELD: checkout_sha(json.loads(row[5])) or binding.get(CHECKOUT_FIELD, ''),
                'wake_sha256': hashlib.sha256(row[3].encode()).hexdigest(),
                'pending_sha256': hashlib.sha256(json.dumps(pending, sort_keys=True).encode()).hexdigest()}
    finally:
        db.close()


def validate(request, agent):
    fields = FIELDS | {CHECKOUT_FIELD} if request.get('op') == 'release-checkout' else FIELDS
    if set(request) != fields or request['op'] not in ('pause', 'resume', 'release-checkout'):
        raise ValueError('request-schema-mismatch')
    if CHECKOUT_FIELD in fields:
        digest = request[CHECKOUT_FIELD]
        if not isinstance(digest, str) or len(digest) != 64:
            raise ValueError('invalid-checkout-identity')
        int(digest, 16)
    delivery_requests.validate({k: request[k] for k in delivery_requests.FIELDS}, agent)
    if type(request['pid']) is not int or request['pid'] < 0 or not isinstance(request['stamp'], str):
        raise ValueError('invalid-process-identity')


def submit(state, observed, op, request_id, ttl):
    moment = int(time.time())
    fields = FIELDS | {CHECKOUT_FIELD} if op == 'release-checkout' else FIELDS
    request = {k: observed[k] for k in fields - {'version', 'request_id', 'created', 'expires', 'op'}}
    request.update(version=1, request_id=request_id, created=moment, expires=moment+ttl, op=op)
    validate(request, request['agent'])
    root = spool.directory(state, request['agent'], SPOOL)
    path = root / (request_id + '.request.json')
    if path.exists():
        old = spool._read(path)
        validate(old, request['agent'])
        if set(old) != set(request) or any(old[k] != request[k] for k in fields - {'created', 'expires'}):
            raise ValueError('request-id-already-bound')
    else:
        if root.exists():
            for count, _ in enumerate(root.iterdir(), 1):
                if count >= spool.MAX_REQUESTS * 2:
                    raise ValueError('request-directory-full')
        if not spool._publish(path, request):
            return submit(state, observed, op, request_id, ttl)
    receipt = root / (request_id + '.receipt.json')
    return {'request_id': request_id, 'request': request,
            'receipt': spool._read(receipt) if receipt.exists() else None}


def release_checkout(runner, a, request, pause, result):
    """Transfer only the stopped paused owner's exact lease, never resume its prompt.

    The binding is durable before DELETE. Ordinary release_pending owns ambiguous
    transport outcomes; a fresh request after its retry performs another Mesh GET.
    Immutable receipts describe that request's observation, never promise a release.
    """
    failure = dict(checkout_released=False)
    intent = a.wait['interactive_prompt_intent']
    if (not pause or a.mode != 'work' or a.state != 'ready' or a.pid or a.stamp
            or not intent.get('retryable')):
        return result('rejected:not-paused-ready', **failure)
    original = pause['request']
    if any(original[k] != request[k] for k in delivery_requests.identity(a)):
        return result('rejected:pause-identity', **failure)
    if original['evidence_sha256'] != request['evidence_sha256']:
        return result('rejected:pause-evidence-changed', **failure)
    if not original['pid'] or not original['stamp'] or group_alive(original['pid'], original['stamp']):
        return result('rejected:original-group-not-dead', **failure)
    wake_sha = hashlib.sha256(a.wake_text.encode()).hexdigest()
    pending_sha = hashlib.sha256(json.dumps(
        {k: v for k, v in a.wait.items() if k != 'interactive_prompt_intent'}, sort_keys=True).encode()).hexdigest()
    if wake_sha != pause['wake_sha256'] or pending_sha != pause['pending_sha256']:
        return result('rejected:pending-state-changed', **failure)
    saved = runner.store.mark(a.agent, a.task_id, checkout_key(a))
    binding = json.loads(saved[0]) if saved and saved[0] else {}
    lease = a.checkout
    if lease:
        if (checkout_sha(lease) != request[CHECKOUT_FIELD] or lease.get('session_id') != a.id
                or type(lease.get('generation')) is not int or lease['generation'] < 1):
            return result('rejected:checkout-identity', **failure)
    elif not binding:
        return result('rejected:checkout-identity', **failure)
    if binding and binding[CHECKOUT_FIELD] != request[CHECKOUT_FIELD]:
        return result('rejected:checkout-identity', **failure)
    pending = runner._read_pending(a.task_id)
    if pending and (pending.get('attempt') != a.id or checkout_sha(pending) != request[CHECKOUT_FIELD]):
        return result('rejected:checkout-identity', **failure)

    def remote():
        task = runner.mesh.task(a.task_id)   # bypass the per-tick task cache
        if not isinstance(task, dict) or not {
                'checked_out_by', 'checkout_generation', 'checkout_session_id'} <= task.keys():
            raise ValueError('checkout-readback-incomplete')
        if task['checked_out_by'] and (not isinstance(task['checked_out_by'], str)
                or not isinstance(task['checkout_session_id'], str) or not task['checkout_session_id']
                or type(task['checkout_generation']) is not int or task['checkout_generation'] < 1):
            raise ValueError('checkout-readback-invalid')
        return {k: task[k] for k in ('checked_out_by', 'checkout_generation', 'checkout_session_id')}

    try:
        before = remote()
        if not binding:
            if before != dict(checked_out_by=runner.agent_id, checkout_generation=lease['generation'],
                              checkout_session_id=a.id):
                return result('rejected:checkout-identity', **failure)
            binding = dict(checkout_sha256=request[CHECKOUT_FIELD], generation=lease['generation'],
                           session_id=a.id, holder=runner.agent_id)
            runner.store.mark(a.agent, a.task_id, checkout_key(a), json.dumps(binding, sort_keys=True))
        if lease:
            runner._release_checkout(a)
        if runner._read_pending(a.task_id):
            return result('unresolved:checkout-release-pending', **failure)
        after = remote()
        old_live = (after['checked_out_by'] == binding['holder']
                    and after['checkout_generation'] == binding['generation']
                    and after['checkout_session_id'] == binding['session_id'])
        if old_live:
            return result('unresolved:checkout-still-held', **failure)
    except (MeshError, ValueError):
        return result('unresolved:checkout-readback', **failure)
    return result('released:owner-checkout', checkout_released=True, group_dead=True,
                  checkout_sha256=binding[CHECKOUT_FIELD], checkout_generation=binding['generation'],
                  checkout_session_id=binding['session_id'], mesh_readback=after,
                  paused=True, prompt_preserved=True, wake_preserved=True,
                  wake_sha256=wake_sha, pending_sha256=pending_sha,
                  evidence_sha256=request['evidence_sha256'])


def handle(runner, request):
    """Runs only under the existing owner's single-writer tick."""
    def result(status, **extra):
        return dict(status=status, at=int(time.time()), attempt=request['attempt'],
                    agent=request['agent'], task=request['task'], request_id=request['request_id'],
                    turn=request['turn'], token=request['token'], prompt_sha256=request['generation'], **extra)

    if request['expires'] <= int(time.time()):
        return result('rejected:expired')
    a = runner.store.get(request['attempt'])
    if not a or a.agent != runner.agent.name or request['agent'] != a.agent or request['task'] != a.task_id:
        return result('rejected:owner')
    try:
        receipt_key = 'unsent_owner_pause_receipt:' + request['request_id']
        saved = runner.store.mark(a.agent, a.task_id, receipt_key)
        if saved and saved[0]:
            recorded = json.loads(saved[0])
            if recorded['request'] != request:
                return result('rejected:request-id-already-bound')
            return recorded['receipt']
        expected = delivery_requests.identity(a)
        paused = runner.store.mark(a.agent, a.task_id, key(a))
        pause = json.loads(paused[0]) if paused and paused[0] else {}
        continuing = (request['op'] == 'pause' and pause.get('request') == request
                      and a.state == 'ready' and a.pid == 0)
        if (any(request[k] != v for k, v in expected.items())
                or (not continuing and (a.pid, a.stamp) != (request['pid'], request['stamp']))):
            return result('rejected:identity')
        if delivery_requests.evidence(runner.cfg.state_dir, a) != request['evidence_sha256']:
            return result('rejected:evidence-changed')
        intent = a.wait['interactive_prompt_intent']
        journal = interactive.read_delivery(interactive.agent_dir(runner.cfg.state_dir, a.agent), a.id)
        if (intent.get('kind') != 'interactive' or intent.get('harness') not in ('claude', 'codex')
                or set(journal) != {'version', 'token', 'sha256', 'phase'}
                or type(journal.get('version')) is not int or journal['version'] != 1
                or type(intent.get('version')) is not int or intent['version'] != 1
                or journal.get('phase') != 'received' or journal.get('token') != intent['token']
                or journal.get('sha256') != intent['sha256']
                or hashlib.sha256(intent['prompt'].encode()).hexdigest() != intent['sha256']):
            return result('rejected:not-exact-received')
        # A phase claiming "received" beside an ACK is contradictory, never unsent.
        log = Path(intent['log_path'])
        for path in (log, interactive.agent_dir(runner.cfg.state_dir, a.agent) / (a.id + '.events.jsonl')):
            if path.exists():
                with path.open() as stream:
                    for line in stream:
                        if not line.strip():
                            continue
                        event = json.loads(line)
                        if not isinstance(event, dict):
                            raise ValueError('native-event-not-object')
                        if event.get('type') == 'mesh_runner.prompt_ack':
                            return result('rejected:contradictory-ack')
        if request['op'] == 'release-checkout':
            receipt = release_checkout(runner, a, request, pause, result)
            runner.store.mark(a.agent, a.task_id, receipt_key, json.dumps({'request': request, 'receipt': receipt}))
            return receipt
        if request['op'] == 'resume':
            if (not held(runner, a) or a.state != 'ready' or a.pid or not intent.get('retryable')):
                return result('rejected:not-paused-ready')
            receipt = result('resumed:normal-admission', prompt_preserved=True)
            if not runner.store.update_with_marks(a, {
                    key(a): '', receipt_key: json.dumps({'request': request, 'receipt': receipt})},
                    expect='ready', expect_wait=a.wait):
                return result('rejected:owner-state-changed')
            return receipt
        if not continuing and (a.mode != 'work' or a.state != 'running' or a.turns != intent['turn']
                or a.log_path != intent['log_path'] or not a.pid or not a.stamp or a.pid == os.getpgrp()):
            return result('rejected:not-exact-running-turn')
        # Never signal a reused leader or an unidentified orphan group.
        if group_alive(a.pid, a.stamp) and proc_stamp(a.pid) != a.stamp:
            return result('rejected:process-identity-unproven')
        # Write the pause before killing: a crash cannot turn this into automatic replay.
        if not continuing:
            pause = dict(request=request, wake_sha256=hashlib.sha256(a.wake_text.encode()).hexdigest(),
                         pending_sha256=hashlib.sha256(json.dumps(
                             {k: v for k, v in a.wait.items() if k != 'interactive_prompt_intent'},
                             sort_keys=True).encode()).hexdigest())
            runner.store.mark(a.agent, a.task_id, key(a), json.dumps(pause, sort_keys=True))
        if group_alive(a.pid, a.stamp):
            interrupt_group(a.pid, signal.SIGKILL)
        deadline = time.monotonic() + 2
        while group_alive(a.pid, a.stamp) and time.monotonic() < deadline:
            proc = runner.procs.get(a.id)
            if proc:
                proc.poll()
            time.sleep(.02)
        if group_alive(a.pid, a.stamp):
            return result('unresolved:whole-process-group-live', writer_released=False)
        # A send may have crossed the journal fence between initial read and kill.
        # Keep the writer and pending intent on ANY changed evidence.
        if delivery_requests.evidence(runner.cfg.state_dir, a) != request['evidence_sha256']:
            return result('unresolved:evidence-changed-after-stop', group_dead=True, writer_released=False)
        if not continuing:
            runner._reconcile_interactive_prompt(a)
        current = runner.store.get(a.id)
        if (current.state != 'ready' or not current.wait.get('interactive_prompt_intent', {}).get('retryable')):
            return result('unresolved:normal-reconcile-incomplete', group_dead=True, writer_released=False)
        pending = runner._pending_releases(a.task_id, a.agent)
        gate = runner._gate_of(current)
        released = not pending and not gate.get('RES_ID')
        wake_sha = hashlib.sha256(current.wake_text.encode()).hexdigest()
        pending_sha = hashlib.sha256(json.dumps(
            {k: v for k, v in current.wait.items() if k != 'interactive_prompt_intent'}, sort_keys=True).encode()).hexdigest()
        if wake_sha != pause['wake_sha256'] or pending_sha != pause['pending_sha256']:
            return result('unresolved:pending-state-changed', group_dead=True, writer_released=released)
        receipt = result('paused:proven-unsent' if released else 'unresolved:writer-release-pending',
                      group_dead=True, pid=request['pid'], stamp=request['stamp'],
                      writer_released=released, prompt_preserved=True, wake_preserved=True,
                      wake_sha256=wake_sha, pending_sha256=pending_sha,
                      evidence_sha256=request['evidence_sha256'])
        runner.store.mark(a.agent, a.task_id, receipt_key, json.dumps({'request': request, 'receipt': receipt}))
        return receipt
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return result('rejected:evidence-unreadable', error=type(exc).__name__)


def command(argv=None):
    from .config import load
    parser = argparse.ArgumentParser(prog='mesh-runner unsent-owner-pause')
    parser.add_argument('--config', required=True, type=Path)
    parser.add_argument('--agent', required=True)
    parser.add_argument('--attempt', required=True)
    parser.add_argument('--op', choices=('pause', 'resume', 'release-checkout'), default='pause')
    parser.add_argument('--task')
    parser.add_argument('--token')
    parser.add_argument('--turn', type=int)
    parser.add_argument('--pid', type=int)
    parser.add_argument('--stamp')
    parser.add_argument('--evidence-sha256')
    parser.add_argument('--checkout-sha256')
    parser.add_argument('--request-id')
    parser.add_argument('--ttl-seconds', type=int, default=300)
    parser.add_argument('--submit', action='store_true')
    args = parser.parse_args(argv)
    try:
        cfg = load(args.config)
        if args.agent not in {a.name for a in cfg.agents}:
            raise ValueError('agent-not-configured')
        if args.request_id and not args.submit:
            root = spool.directory(cfg.state_dir, args.agent, SPOOL)
            import uuid
            if str(uuid.UUID(args.request_id)) != args.request_id:
                raise ValueError('invalid-request-id')
            out = spool._read(root / (args.request_id + '.receipt.json'))
            if out.get('agent') != args.agent or out.get('attempt') != args.attempt:
                raise ValueError('receipt-identity-mismatch')
        elif args.submit:
            observed = snapshot(cfg.state_dir, args.agent, args.attempt)
            keys = ('task', 'token', 'turn', 'pid', 'stamp', 'evidence_sha256')
            if args.op == 'release-checkout':
                keys += (CHECKOUT_FIELD,)
            if any(getattr(args, k) != observed[k] for k in keys):
                raise ValueError('observed-identity-or-evidence-changed')
            if not args.request_id:
                raise ValueError('request-id-required')
            out = submit(cfg.state_dir, observed, args.op, args.request_id, args.ttl_seconds)
        else:
            out = snapshot(cfg.state_dir, args.agent, args.attempt)
        print(json.dumps(out, sort_keys=True))
        return 0
    except (OSError, ValueError, KeyError, sqlite3.Error) as exc:
        print(json.dumps({'eligible': False, 'reason': str(exc) if isinstance(exc, ValueError) else type(exc).__name__}))
        return 2
