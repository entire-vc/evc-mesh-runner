"""Recover one unchanged suppressed address through the owning lane's ordinary tick.

This is transport recovery, never a new scope approval. A reservation before the
Mesh write fences an uncertain result: recovery reconciles, never blindly resends.
"""
from __future__ import annotations

import argparse
import hashlib
import time
import uuid
from pathlib import Path

from . import workspace_requests as spool
from .mesh import MeshError, automation_comment

SPOOL = 'mention-replays'
FIELDS = {'version', 'request_id', 'agent', 'task', 'comment_id', 'recipient_id',
          'body_sha256', 'created', 'expires'}


def digest(body):
    return hashlib.sha256(body.encode()).hexdigest()


def identity(agent, task, comment):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f'mesh-runner/mention/{agent}/{task}/{comment}'))


def validate(r, agent):
    if set(r) != FIELDS or type(r['version']) is not int or r['version'] != 1 or r['agent'] != agent:
        raise ValueError('invalid-replay-schema')
    for key in ('request_id', 'task', 'comment_id'):
        if not isinstance(r[key], str) or str(uuid.UUID(r[key])) != r[key]:
            raise ValueError('invalid-replay-identity')
    if r['request_id'] != identity(agent, r['task'], r['comment_id']):
        raise ValueError('invalid-replay-key')
    if not isinstance(r['recipient_id'], str) or not 1 <= len(r['recipient_id']) <= 128:
        raise ValueError('invalid-recipient')
    if not isinstance(r['body_sha256'], str) or len(r['body_sha256']) != 64:
        raise ValueError('invalid-source-digest')
    int(r['body_sha256'], 16)
    if (any(type(r[k]) is not int for k in ('created', 'expires'))
            or not 0 < r['expires'] - r['created'] <= spool.MAX_TTL):
        raise ValueError('invalid-deadline')


def readback(state, agent, task, comment):
    root = spool.directory(state, agent, SPOOL)
    key = identity(agent, task, comment)
    request = root / (key + '.request.json')
    receipt = root / (key + '.receipt.json')
    return {'request': spool._read(request) if request.exists() else None,
            'receipt': spool._read(receipt) if receipt.exists() else None}


def submit(state, agent, task, comment, recipient, body_sha256):
    at = int(time.time())
    r = dict(version=1, request_id=identity(agent, task, comment), agent=agent, task=task,
             comment_id=comment, recipient_id=recipient, body_sha256=body_sha256,
             created=at, expires=at + spool.MAX_TTL)
    validate(r, agent)
    known = readback(state, agent, task, comment)
    if known['request']:
        if any(known['request'][k] != r[k] for k in FIELDS - {'created', 'expires'}):
            raise ValueError('replay-already-bound')
        return known
    root = spool.directory(state, agent, SPOOL)
    if root.exists():
        for count, _ in enumerate(root.iterdir(), 1):
            if count >= spool.MAX_REQUESTS * 2:
                raise ValueError('replay-spool-full')
    if not spool._publish(root / (r['request_id'] + '.request.json'), r):
        return submit(state, agent, task, comment, recipient, body_sha256)
    return readback(state, agent, task, comment)


def handle(ar, r):
    def result(status, **extra):
        return dict(status=status, comment_id=r['comment_id'], source_task_id=r['task'],
                    recipient_id=r['recipient_id'], body_sha256=r['body_sha256'],
                    at=int(time.time()), **extra)
    if ar.agent_id != r['recipient_id']:
        return result('rejected_recipient')
    task = ar._task(r['task'])
    if not task:
        return result('rejected_source_missing')
    source = next((c for c in ar.mesh.comments_all(r['task']) if c.get('id') == r['comment_id']), None)
    if not source or digest(source.get('body') or '') != r['body_sha256']:
        return result('rejected_source_changed')
    author = source.get('author_id') or (source.get('author') or {}).get('id')
    # Only the current source owner can ask for work through this recovery route.
    if (automation_comment(source) or author != task.get('assignee_id')
            or author == ar.agent_id or not task.get('project_id')):
        return result('rejected_source_authority')
    marker = f"[runner mention-request:{r['comment_id']}]"
    matches = [t for t in ar.mesh.find_tasks_all(task['project_id'], marker)
               if marker in (t.get('description') or '')]
    if len(matches) > 1:
        return result('rejected_existing_duplicates')
    if matches:
        if matches[0].get('assignee_id') != ar.agent_id:
            return result('rejected_existing_recipient')
        return result('queued', request_task_id=matches[0]['id'])
    key = '_mention:' + r['comment_id']
    reservation = ar.store.mark(ar.agent.name, key, 'replay')
    if reservation and reservation[0]:
        # A previous POST may have committed; even an empty search is not proof
        # that it did not. Leave explicit evidence for the operator, no retry.
        return result('uncertain_create', reason='reserved write has no visible request')
    if r['expires'] < int(time.time()):
        return result('rejected_expired')
    handled = ar.store.mark(ar.agent.name, key, 'state')
    if not handled or handled[0] != 'handled':
        return result('rejected_not_previously_handled')
    desk = getattr(ar.effects, 'desk', None)
    if desk is not None and desk.state(ar.agent.name, 'mention:' + r['comment_id']):
        return result('rejected_already_at_desk')
    from .runner_messages import addressed, mention_request
    body = source['body']
    if not addressed(body, ar.agent.name) or not mention_request(body, ar.agent.name):
        return result('rejected_not_request')
    ar.store.mark(ar.agent.name, key, 'replay', 'creating')
    mention = dict(comment_id=r['comment_id'], task_id=r['task'], author_id=author,
                   author_name=source.get('author_name') or 'source owner',
                   mentioned_slug=ar.agent.name, comment_body=body)
    if not ar._mention(mention, replay=True):
        return result('rejected_eligibility')
    made = ar.store.mark(ar.agent.name, key, 'replay_task')
    return result('queued', request_task_id=made[0])


def consume(ar):
    try:
        spool.consume(ar.cfg.state_dir, ar.agent.name, lambda r: handle(ar, r), SPOOL, validate)
    except MeshError:
        # Retain the immutable request. The next ordinary tick only reconciles
        # a reserved write; it cannot start a second execution.
        return


def command(argv=None):
    import json
    from .config import load
    p = argparse.ArgumentParser(
        prog='mesh-runner mention-replay',
        description='Recover an unchanged handled source comment through the ordinary owner tick.',
        epilog='Without --submit, read the durable request/receipt. Repeat submit never renews its '
               '15 minute deadline or creates a new identity. queued names the ordinary request card; '
               'uncertain_create is a blocker, never permission to resend. No QA scope is granted.')
    p.add_argument('--config', type=Path, required=True)
    p.add_argument('--agent', required=True)
    p.add_argument('--task', required=True)
    p.add_argument('--comment-id', required=True)
    p.add_argument('--recipient-id')
    p.add_argument('--body-sha256')
    p.add_argument('--submit', action='store_true')
    args = p.parse_args(argv)
    try:
        cfg = load(args.config)
        if args.agent not in {a.name for a in cfg.agents}:
            raise ValueError('agent-not-configured')
        if args.submit:
            result = submit(cfg.state_dir, args.agent, args.task, args.comment_id,
                            args.recipient_id, args.body_sha256)
        else:
            result = readback(cfg.state_dir, args.agent, args.task, args.comment_id)
        print(json.dumps(result, sort_keys=True))
        return 0
    except (ValueError, TypeError, KeyError, OSError):
        print(json.dumps({'status': 'replay_refused'}))
        return 2
