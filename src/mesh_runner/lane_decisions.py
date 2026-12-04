"""Scoped decision outbox selection, including sources without retained attempts.

Ownership is inspected in SQLite before values leave the DB. Unknown ownership
and a recipient history shared by multiple lanes are preparation gates; neither
copying a foreign history nor truncating an answered-question budget is safe.
"""
from __future__ import annotations

import json

from .lane_transfer import Refused


_REQUEST, _RECENT, _BLOCKED = 'decision_request', 'decision_recent', 'close_blocked_human'


def _object(raw: str) -> dict:
    try:
        value = json.loads(raw) if raw else {}
    except (ValueError, TypeError):
        raise Refused('invalid_decision_owner') from None
    if not isinstance(value, dict):
        raise Refused('invalid_decision_owner')
    return value


def _owner(record: dict) -> str:
    owner = record.get('lane') if isinstance(record, dict) else None
    if not isinstance(owner, str) or not owner:
        raise Refused('invalid_decision_owner')
    return owner


def _request(record: dict, *, required=False) -> str | None:
    request = record.get('request')
    if request is None and not required:
        return None  # An uncertain create has a create_id but no adopted request yet.
    identity = request.get('id') if isinstance(request, dict) else None
    if not isinstance(identity, str) or not identity:
        raise Refused('invalid_decision_reference')
    return identity


def scope(rows: list[dict], lane: str, tasks: set[str]) -> set[tuple[str, str]]:
    """Validate already selected rows, also on the untrusted capsule import path."""
    sources, requests = set(tasks), set()
    for row in rows:
        key, value = row['key'], row['value']
        if row['agent'] != '_decision' or key not in (_REQUEST, _RECENT):
            continue
        record = _object(value)
        if not record:
            continue
        owners = {_owner(record)} if key == _REQUEST else {_owner(e) for e in record.values()}
        if lane in owners and owners != {lane}:
            raise Refused('mixed_decision_owners')
        if owners != {lane}:
            raise Refused('foreign_decision_owner')
        sources.add(row['task_id'])
        entries = [record] if key == _REQUEST else record.values()
        for entry in entries:
            request = _request(entry, required=key == _RECENT)
            if request:
                requests.add(request)
    return {(r['task_id'], r['key']) for r in rows if r['agent'] == '_decision' and
            ((r['key'] in (_REQUEST, _RECENT) and r['task_id'] in sources)
             or (r['key'] == _BLOCKED and r['task_id'] in requests)
             or (r['key'] not in (_REQUEST, _RECENT, _BLOCKED) and r['task_id'] in tasks))}


def _safe(raw: str) -> str:
    # Column expressions are code-owned. CASE also protects json_each values:
    # JSON string children are exposed by SQLite as unquoted SQL text.
    return f"CASE WHEN json_valid({raw}) THEN {raw} ELSE '{{}}' END"


def _has_owner(raw: str) -> str:
    return (f"coalesce(CASE WHEN json_valid({raw}) THEN json_type({raw})='object' "
            f"AND json_type({raw},'$.lane')='text' "
            f"AND length(json_extract({raw},'$.lane'))>0 ELSE 0 END,0)")


def collect(db, lane: str, tasks: set[str]) -> list[dict]:
    # Empty strings/objects are tombstones, not an owner assertion. Malformed
    # ownership anywhere is refused without returning another lane's payload.
    request_valid = ("CASE WHEN json_valid(m.value) THEN json_type(m.value)='object' AND "
                     f"(json(m.value)='{{}}' OR {_has_owner('m.value')}) ELSE 0 END")
    recent_valid = ("CASE WHEN json_valid(m.value) THEN json_type(m.value)='object' AND "
                    f"NOT EXISTS (SELECT 1 FROM json_each(m.value) e WHERE NOT {_has_owner('e.value')}) "
                    "ELSE 0 END")
    for key, valid in ((_REQUEST, request_valid), (_RECENT, recent_valid)):
        if db.execute("SELECT 1 FROM marks m WHERE m.agent='_decision' AND m.key=? "
                      f"AND m.value!='' AND NOT coalesce(({valid}),0) LIMIT 1", (key,)).fetchone():
            raise Refused('invalid_decision_owner')
    # Source-task ownership survives deletion of its attempt and lane-local
    # marks. A recent-only history still forbids reopening an answered question.
    owned = ("SELECT task_id FROM attempts WHERE agent=? UNION "
             "SELECT task_id FROM marks WHERE agent=? UNION "
             "SELECT task_id FROM marks WHERE agent='_decision' AND key='decision_request' "
             f"AND json_extract({_safe('value')},'$.lane')=? UNION "
             "SELECT m.task_id FROM marks m, json_each(" + _safe('m.value') + ") e "
             "WHERE m.agent='_decision' AND m.key='decision_recent' "
             f"AND json_extract({_safe('e.value')},'$.lane')=?")
    rows = [dict(r) for r in db.execute(
        "SELECT agent,task_id,key,value,at FROM marks WHERE agent='_decision' "
        f"AND key IN ('{_REQUEST}','{_RECENT}') AND task_id IN ({owned}) ORDER BY rowid",
        (lane, lane, lane, lane))]
    scope(rows, lane, tasks)
    requests = set()
    for row in rows:
        record = _object(row['value'])
        entries = ([record] if row['key'] == _REQUEST and record else
                   record.values() if row['key'] == _RECENT else [])
        requests.update(request for e in entries if (request := _request(e)))
    for request in sorted(requests):
        rows.extend(dict(r) for r in db.execute(
            "SELECT agent,task_id,key,value,at FROM marks WHERE agent='_decision' "
            "AND task_id=? AND key=?", (request, _BLOCKED)))
    # Preserve pre-existing source-scoped legacy keys, without treating them as
    # authority to select an orphan outbox or a foreign request's close gate.
    for task in sorted(tasks):
        rows.extend(dict(r) for r in db.execute(
            "SELECT agent,task_id,key,value,at FROM marks WHERE agent='_decision' "
            "AND task_id=? AND key NOT IN (?,?,?) ORDER BY rowid",
            (task, _REQUEST, _RECENT, _BLOCKED)))
    return rows
