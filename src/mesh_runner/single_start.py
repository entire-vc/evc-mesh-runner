"""Restrict an explicitly selected task to one fresh admission and one launch.

This is a local restriction, never an admission grant. Claims are durable before
reserve and exec; a failed check or a crash cannot refund them. No delivery,
reservation, checkout, route, or UNKNOWN record is modified by this module.
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
from contextlib import contextmanager
from ipaddress import IPv6Address
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from .store import OPEN, Store, iso

OWNER = "_task_start_fence"
KEY = "single_start"
HOLD = "single-start permission exhausted; operator recovery required"


class Denied(ValueError):
    pass


def _uuid(value):
    try:
        if str(UUID(value)) == value:
            return value
    except (ValueError, TypeError, AttributeError):
        pass
    raise Denied("canonical UUID required")


def _authority(value):
    """Accept DNS/IDNA or unscoped IPv6, with an optional numeric port."""
    if "%" in value:
        return False
    if value.startswith("["):
        end = value.index("]")
        IPv6Address(value[1:end])
        suffix = value[end + 1:]
    else:
        host, separator, port = value.partition(":")
        host = host.encode("idna").decode("ascii").removesuffix(".")
        if (not host or len(host) > 253 or not all(
                re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label)
                for label in host.split("."))):
            return False
        suffix = separator + port
    return not suffix or re.fullmatch(r":[0-9]+", suffix) is not None


def _authorization(value):
    # urlsplit removes some raw controls; require printable evidence before parsing.
    if (isinstance(value, str) and value.isprintable() and not any(c.isspace() for c in value)
            and not re.search(r"%(?![0-9A-Fa-f]{2})", value)):
        try:
            value.encode("utf-8")
            url = urlsplit(value)
            port = url.port  # urlsplit defers malformed/out-of-range port validation to this property.
            if (url.scheme == "https" and url.hostname and url.path
                    and (port is None or port > 0) and not url.username and not url.password
                    and _authority(url.netloc)):
                return value
        except ValueError:
            pass
    raise Denied("an HTTPS authorization evidence link is required")


@contextmanager
def _transaction(store):
    store.db.execute("BEGIN IMMEDIATE")
    try:
        yield
        store.db.execute("COMMIT")
    except BaseException:
        store.db.execute("ROLLBACK")
        raise


def read(store, task):
    row = store.mark(OWNER, task, KEY)
    if row is None:
        return None
    try:
        rec = json.loads(row[0])
        if (type(rec["version"]) is int and rec["version"] == 1 and _uuid(rec["id"])
                and isinstance(rec["agent"], str) and rec["agent"]
                and _authorization(rec["authorization"]) and isinstance(rec["reason"], str)
                and rec["state"] in ("armed", "claimed")
                and isinstance(rec["attempt"], str) and type(rec["launched"]) is bool):
            if rec["state"] == "armed" and not rec["attempt"] and not rec["launched"]:
                return rec
            if (rec["state"] == "claimed" and _uuid(rec["claim"])
                    and (not rec["attempt"] or _uuid(rec["attempt"]))
                    and (not rec["launched"] or rec["attempt"])):
                return rec
    except (ValueError, TypeError, KeyError):
        pass
    raise Denied("single-start record unreadable; operator recovery required")


def _save(store, task, rec):
    raw = json.dumps(rec, sort_keys=True)
    store.mark(OWNER, task, KEY, raw)
    store.mark(OWNER, task, KEY + ":" + rec["id"], raw)


def request(store, agent, task, request_id, authorization, *, reason, previous=None, apply=False):
    """Preview or arm while no attempt owns the task; replacement is explicit."""
    _uuid(task)
    _uuid(request_id)
    _authorization(authorization)
    if not agent or not isinstance(reason, str) or not reason.strip() or len(reason) > 1000:
        raise Denied("agent and a reason of 1..1000 characters required")
    with _transaction(store):
        old = read(store, task)
        if old and old["id"] == request_id:
            if old["agent"] != agent or old["authorization"] != authorization or old["reason"] != reason.strip():
                raise Denied("request already bound to different authorization")
            return {"applied": False, "record": old}
        if (old["id"] if old else None) != previous:
            raise Denied("previous fence changed; read before replacing")
        if store.mark(OWNER, task, KEY + ":" + request_id) is not None:
            raise Denied("request has already been used")
        if store.db.execute("SELECT 1 FROM attempts WHERE task_id=? AND state IN (" +
                            ",".join("?" for _ in OPEN) + ") LIMIT 1", (task, *OPEN)).fetchone():
            raise Denied("task has an open attempt; resolve it without replay first")
        rec = {"version": 1, "id": request_id, "agent": agent, "authorization": authorization,
               "reason": reason.strip(), "at": iso(), "state": "armed", "attempt": "", "launched": False}
        if apply:
            _save(store, task, rec)
        return {"applied": apply, "record": rec, "normal_admission_required": True}


def hold(store, agent, task, *, resume=False):
    try:
        rec = read(store, task)
        if rec is None or rec["agent"] != agent:
            return ""
        if not resume and rec["agent"] == agent and rec["state"] == "armed":
            return ""
        return HOLD
    except Denied as exc:
        return str(exc)


def claim(store, agent, task):
    with _transaction(store):
        rec = read(store, task)
        if rec is None or rec["agent"] != agent:
            return None
        if rec["agent"] != agent or rec["state"] != "armed":
            raise Denied(HOLD)
        rec.update(state="claimed", claim=str(uuid4()), claimed_at=iso())
        _save(store, task, rec)
        return rec["claim"]


def bind(store, a, ticket):
    with _transaction(store):
        rec = read(store, a.task_id)
        if (rec is None or rec["agent"] != a.agent) and ticket is None:
            return
        if (rec is None or rec["agent"] != a.agent or rec["state"] != "claimed"
                or not ticket or rec.get("claim") != ticket or rec["attempt"]):
            raise Denied(HOLD)
        rec["attempt"] = a.id
        _save(store, a.task_id, rec)


def launch(store, a):
    """Irrevocably claim the sole exec, including an exec that fails locally."""
    with _transaction(store):
        rec = read(store, a.task_id)
        if rec is None or rec["agent"] != a.agent:
            return
        if (rec["agent"] != a.agent or rec["state"] != "claimed"
                or rec["attempt"] != a.id or rec["launched"]):
            raise Denied(HOLD)
        rec.update(launched=True, launch_claimed_at=iso())
        _save(store, a.task_id, rec)


def command(argv=None):
    from .config import load
    parser = argparse.ArgumentParser(prog="mesh-runner single-start")
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--agent", required=True)
    parser.add_argument("--task", required=True)
    parser.add_argument("--request-id")
    parser.add_argument("--authorization")
    parser.add_argument("--reason")
    parser.add_argument("--previous")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    store = None
    try:
        cfg = load(args.config)
        _uuid(args.task)
        if args.agent not in {a.name for a in cfg.agents}:
            raise Denied("agent not configured")
        store = Store((cfg.state_dir / "runner.sqlite").resolve(strict=True))
        if args.request_id:
            out = request(store, args.agent, args.task, args.request_id, args.authorization or "",
                          reason=args.reason, previous=args.previous, apply=args.apply)
        elif args.apply or args.previous or args.authorization or args.reason:
            raise Denied("request-id required to arm or replace")
        else:
            out = {"record": read(store, args.task)}
        print(json.dumps(out, sort_keys=True))
        return 0
    except (ValueError, OSError, sqlite3.Error) as exc:
        print(json.dumps({"eligible": False, "reason": str(exc) if isinstance(exc, Denied) else type(exc).__name__}))
        return 2
    finally:
        if store:
            store.db.close()
