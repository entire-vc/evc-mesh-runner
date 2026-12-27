"""Restrict an explicitly selected task to one fresh admission and one launch.

A recovery permission can exempt a fresh author start from one specific pause.
The ordinary admission gates still apply. Claims are durable before reserve
and exec; a failed check or a crash cannot refund them.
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

from . import config_ops_start, op_pause, repo_access
from .store import OPEN, Store, iso

OWNER = "_task_start_fence"
KEY = "single_start"
OPS_VERSION = 7
BOUND_OPS_VERSION = 8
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
def _transaction(store, *, write=True):
    store.db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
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
        if (type(rec["version"]) is int and rec["version"] in (1, 2, 4, OPS_VERSION, BOUND_OPS_VERSION)
                and _uuid(rec["id"])
                and isinstance(rec["agent"], str) and rec["agent"]
                and _authorization(rec["authorization"]) and isinstance(rec["reason"], str)
                and rec["state"] in ("armed", "claimed")
                and isinstance(rec["attempt"], str) and type(rec["launched"]) is bool):
            if rec["version"] in (2, 4):
                scope = rec["recovery"]
                _recovery_scope(scope["role"], scope["token"], scope["repository"])
                if rec["version"] == 4:
                    pin = scope["archive"]
                    _archive_pin(pin["generation"], pin["sha256"])
                elif "archive" in scope:
                    raise Denied("invalid recovery archive version")
            elif "recovery" in rec:
                raise Denied("invalid recovery permission version")
            if rec["version"] in (OPS_VERSION, BOUND_OPS_VERSION):
                config_ops_start.validate_scope(rec["ops"])
                config_ops_start.check_binding(rec["ops"], task, rec["id"], rec["authorization"])
                if (rec["version"] == BOUND_OPS_VERSION) != ("expected_harness" in rec["ops"]):
                    raise Denied("invalid config ops harness binding version")
            elif "ops" in rec:
                raise Denied("invalid config ops permission version")
            if rec["state"] == "armed" and not rec["attempt"] and not rec["launched"]:
                return rec
            if (rec["state"] == "claimed" and _uuid(rec["claim"])
                    and (not rec["attempt"] or _uuid(rec["attempt"]))
                    and (not rec["launched"] or rec["attempt"])):
                return rec
    except (ValueError, TypeError, KeyError, AttributeError):
        pass
    raise Denied("single-start record unreadable; operator recovery required")


def _save(store, task, rec):
    raw = json.dumps(rec, sort_keys=True)
    store.mark(OWNER, task, KEY, raw)
    store.mark(OWNER, task, KEY + ":" + rec["id"], raw)


def _recovery_scope(role, pause_token, repository):
    if role != "author":
        raise Denied("recovery requires the author role")
    try:
        if not isinstance(pause_token, str) or not pause_token.isprintable():
            raise ValueError()
        op_pause._check(pause_token, "token")
        if pause_token == op_pause.LEGACY_TOKEN or repo_access.normalize_path(repository) != repository:
            raise ValueError()
    except (ValueError, TypeError):
        raise Denied("recovery requires a lane token and a canonical repository") from None
    return {"role": role, "token": pause_token, "repository": repository}


def _open_attempt(store, task):
    return store.db.execute("SELECT 1 FROM attempts WHERE task_id=? AND state IN (" +
                            ",".join("?" for _ in OPEN) + ") LIMIT 1", (task, *OPEN)).fetchone()


def _archive_pin(generation, digest):
    _uuid(generation)
    if not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise Denied("recovery archive requires a SHA-256 digest")
    return {"generation": generation, "sha256": digest}


def request(store, agent, task, request_id, authorization, *, reason, previous=None, apply=False,
            role=None, pause_token=None, repository=None,
            checkpoint_generation=None, checkpoint_digest=None, ops=None):
    """Preview or arm while no attempt owns the task; replacement is explicit."""
    _uuid(task)
    _uuid(request_id)
    _authorization(authorization)
    if not agent or not isinstance(reason, str) or not reason.strip() or len(reason) > 1000:
        raise Denied("agent and a reason of 1..1000 characters required")
    recovery = (_recovery_scope(role, pause_token, repository)
                if any(value is not None for value in (role, pause_token, repository)) else None)
    if checkpoint_generation is not None or checkpoint_digest is not None:
        if recovery is None or previous is None:
            raise Denied("recovery archive requires a scoped replacement permission")
        recovery["archive"] = _archive_pin(checkpoint_generation, checkpoint_digest)
    if ops is not None:
        config_ops_start.validate_scope(ops)
        config_ops_start.check_binding(ops, task, request_id, authorization)
        if recovery:
            raise Denied("config ops start cannot also use author recovery")
    with _transaction(store, write=apply):
        old = read(store, task)
        if old and old["id"] == request_id:
            if (old["agent"] != agent or old["authorization"] != authorization
                    or old["reason"] != reason.strip() or old.get("recovery") != recovery
                    or old.get("ops") != ops):
                raise Denied("request already bound to different authorization")
            return {"applied": False, "record": old}
        if (old["id"] if old else None) != previous:
            raise Denied("previous fence changed; read before replacing")
        if store.mark(OWNER, task, KEY + ":" + request_id) is not None:
            raise Denied("request has already been used")
        if _open_attempt(store, task):
            raise Denied("task has an open attempt; resolve it without replay first")
        rec = {"version": 1, "id": request_id, "agent": agent, "authorization": authorization,
               "reason": reason.strip(), "at": iso(), "state": "armed", "attempt": "", "launched": False}
        if recovery:
            # Earlier runners fail closed on this version, including during a rollback.
            rec.update(version=4 if "archive" in recovery else 2, recovery=recovery)
        if ops:
            # One registration per config operation and per fence identity, even across task IDs.
            op_marks = (("ops_directory", ops["directory"]), ("ops_fence", ops["fence"]))
            if any(store.mark(OWNER, value, key) is not None for key, value in op_marks):
                raise Denied("config ops phase already registered")
            rec.update(version=BOUND_OPS_VERSION if "expected_harness" in ops else OPS_VERSION, ops=ops)
            if apply:
                for key, value in op_marks:
                    store.mark(OWNER, value, key, request_id)
        if apply:
            _save(store, task, rec)
        return {"applied": apply, "record": rec, "normal_admission_required": True}


def hold(store, agent, task, *, resume=False):
    try:
        rec = read(store, task)
        if rec is None:
            return ""
        if rec["agent"] != agent:
            return HOLD if "ops" in rec else ""
        if not resume and rec["agent"] == agent and rec["state"] == "armed":
            return ""
        return HOLD
    except Denied as exc:
        return str(exc)


def pause_scope(permission):
    return (permission.get("ops") or permission.get("recovery")) if permission else None


def pause_matches(runner, scope: dict) -> bool:
    """Only the exact author pause or the verified config operation may match."""
    if "directory" in scope:
        try:
            with config_ops_start.runner_phase(runner, scope, scope["task"]):
                return True
        except (OSError, config_ops_start.InvalidPhase):
            return False
    name = runner.agent.name
    return (not runner.agent.paused
            and not op_pause.legacy_paused(runner.cfg.state_dir, name, runner.legacy_pause)
            and op_pause.tokens(runner.cfg.state_dir, name) == [f"{name}/{scope['token']}"])


def pause_blocks(runner, recovery: dict | None) -> bool:
    return not pause_matches(runner, recovery) if recovery else runner.paused()


def recovery_candidates(runner, permissions):
    for task_id, permission in permissions:
        task = runner._task(task_id)
        if permission.get("ops"):
            if config_ops_start.eligible(runner, task_id, task):
                yield dict(task, _mode="work"), permission
        elif task and task.get("id") == task_id and runner._still_ours(task, "work"):
            yield dict(task, _mode="work"), permission


def recovery_requests(store, agent):
    """Find armed, exact-task paused-lane permissions without selecting other work."""
    for task in store.marked(OWNER, KEY):
        try:
            _uuid(task)
            rec = read(store, task)
        except Denied:
            continue
        if pause_scope(rec) and rec["agent"] == agent and rec["state"] == "armed":
            yield task, rec


def claim(store, agent, task, *, recovery_id=None):
    with _transaction(store):
        rec = read(store, task)
        if rec is None or rec["agent"] != agent:
            if rec and rec.get("ops"):
                raise Denied(HOLD)
            if recovery_id:
                raise Denied("recovery permission changed")
            return None
        if rec["agent"] != agent or rec["state"] != "armed":
            raise Denied(HOLD)
        if pause_scope(rec) or recovery_id:
            if not (recovery_id == rec["id"] and pause_scope(rec)):
                raise Denied("single-start permission requires the matching paused start")
            if _open_attempt(store, task):
                raise Denied("task has an open attempt")
        rec.update(state="claimed", claim=str(uuid4()), claimed_at=iso())
        _save(store, task, rec)
        return rec["claim"]


def bind(store, a, ticket):
    with _transaction(store):
        rec = read(store, a.task_id)
        if (rec is None or (rec["agent"] != a.agent and not rec.get("ops"))) and ticket is None:
            return
        if (rec is None or rec["agent"] != a.agent or rec["state"] != "claimed"
                or not ticket or rec.get("claim") != ticket or rec["attempt"]):
            raise Denied(HOLD)
        rec["attempt"] = a.id
        _save(store, a.task_id, rec)


def launch(store, a, *, resume=False):
    """Irrevocably claim the sole exec and return its recovery scope, if any."""
    with _transaction(store):
        rec = read(store, a.task_id)
        if rec is None or (rec["agent"] != a.agent and not rec.get("ops")):
            return
        if (rec["agent"] != a.agent or rec["state"] != "claimed"
                or rec["attempt"] != a.id or rec["launched"]):
            raise Denied(HOLD)
        recovery = pause_scope(rec)
        if recovery and (
                resume or a.mode != "work" or a.state != "starting" or a.turns or a.session_id):
            raise Denied("recovery permission requires a fresh launch")
        rec.update(launched=True, launch_claimed_at=iso())
        _save(store, a.task_id, rec)
        return recovery


def command(argv=None):
    from .config import bind_lane_write_policy, load
    from .workspace import WorkspaceError, workspace_execution_policy
    parser = argparse.ArgumentParser(prog="mesh-runner single-start")
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--agent", required=True)
    parser.add_argument("--task", required=True)
    parser.add_argument("--request-id")
    parser.add_argument("--authorization")
    parser.add_argument("--reason")
    parser.add_argument("--previous")
    parser.add_argument("--role", choices=["author"])
    parser.add_argument("--pause-token", help="exact lane-local operation token basename")
    parser.add_argument("--repository", help="canonical GitLab group/project used by the task")
    parser.add_argument("--ops-receipt", type=Path, help="directory of a held config operation's ready receipt")
    parser.add_argument("--checkpoint-plan", action="store_true", help="replay and pin the original generation")
    parser.add_argument("--checkpoint-generation", help="completed ownership attempt UUID")
    parser.add_argument("--checkpoint-digest", help="SHA-256 returned by the checkpoint plan")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    store = None
    try:
        cfg = load(args.config)
        _uuid(args.task)
        if args.agent not in {a.name for a in cfg.agents}:
            raise Denied("agent not configured")
        db_path = (cfg.state_dir / "runner.sqlite").resolve(strict=True)
        if args.checkpoint_plan:
            from .checkpoint_archive import plan

            if (not args.checkpoint_generation or not args.repository
                    or any((args.request_id, args.apply, args.previous, args.authorization, args.reason,
                            args.ops_receipt,
                            args.role, args.pause_token, args.checkpoint_digest))):
                raise Denied("checkpoint plan requires a generation and repository only")
            _uuid(args.checkpoint_generation)
            if repo_access.normalize_path(args.repository) != args.repository:
                raise Denied("checkpoint plan requires a canonical repository")
            store = Store(db_path, initialize=False, readonly=True)
            agent = next(agent for agent in cfg.agents if agent.name == args.agent)
            with workspace_execution_policy(bind_lane_write_policy(cfg, agent.name)):
                out = plan(store, cfg.pool_root / agent.name, agent.name, args.task, args.checkpoint_generation,
                           [*cfg.host_repositories, *agent.repos], cfg.gitlab_url, args.repository, replay=True)
        elif args.request_id:
            store = Store(db_path, initialize=False, readonly=not args.apply)
            if args.ops_receipt:
                if any((args.role, args.pause_token, args.repository,
                        args.checkpoint_generation, args.checkpoint_digest)):
                    raise Denied("config ops start cannot use author recovery arguments")
                with config_ops_start.phase(cfg, args.ops_receipt, args.agent) as (start, scope):
                    config_ops_start.check_config(cfg, start)
                    out = request(store, args.agent, args.task, args.request_id, args.authorization or "",
                                  reason=args.reason, previous=args.previous, apply=args.apply, ops=scope)
            else:
                out = request(store, args.agent, args.task, args.request_id, args.authorization or "",
                              reason=args.reason, previous=args.previous, apply=args.apply,
                              role=args.role, pause_token=args.pause_token, repository=args.repository,
                              checkpoint_generation=args.checkpoint_generation,
                              checkpoint_digest=args.checkpoint_digest)
        elif any((args.apply, args.previous, args.authorization, args.reason,
                  args.role, args.pause_token, args.repository, args.ops_receipt,
                  args.checkpoint_generation, args.checkpoint_digest)):
            raise Denied("request-id required to arm or replace")
        else:
            store = Store(db_path, initialize=False, readonly=True)
            out = {"record": read(store, args.task)}
        print(json.dumps(out, sort_keys=True))
        return 0
    except (ValueError, OSError, sqlite3.Error, WorkspaceError) as exc:
        print(json.dumps({"eligible": False, "reason": str(exc) if isinstance(
            exc, (Denied, config_ops_start.InvalidPhase, WorkspaceError))
                          else type(exc).__name__}))
        return 2
    finally:
        if store:
            store.db.close()
