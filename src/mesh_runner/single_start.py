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

from . import op_pause, repo_access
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
        if (type(rec["version"]) is int and rec["version"] in (1, 2, 3, 4, 5) and _uuid(rec["id"])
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
            if rec["version"] == 3:
                from .neurohub_recovery import validate_scope
                validate_scope(rec["neurohub"], task, rec["agent"], rec["id"])
            elif "neurohub" in rec:
                raise Denied("invalid NeuroHub recovery permission version")
            if rec["version"] == 5:
                from . import codex_single_start
                codex_single_start.validate_scope(task, rec["agent"], rec["codex"])
                codex_single_start.validate_record(rec)
            elif "codex" in rec or "admitted" in rec:
                raise Denied("invalid Codex permission version")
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
            role=None, pause_token=None, repository=None, neurohub=None,
            checkpoint_generation=None, checkpoint_digest=None, codex=None):
    """Preview or arm while no attempt owns the task; replacement is explicit."""
    _uuid(task)
    _uuid(request_id)
    _authorization(authorization)
    if not agent or not isinstance(reason, str) or not reason.strip() or len(reason) > 1000:
        raise Denied("agent and a reason of 1..1000 characters required")
    recovery = (_recovery_scope(role, pause_token, repository)
                if any(value is not None for value in (role, pause_token, repository)) else None)
    from . import codex_single_start
    if codex is not None:
        if recovery is not None or neurohub is not None:
            raise Denied("Codex and other recovery permissions are distinct")
        codex_single_start.validate_scope(task, agent, codex)
    if neurohub is not None:
        from .neurohub_recovery import validate_scope
        if recovery is not None:
            raise Denied("author and NeuroHub recovery permissions are distinct")
        validate_scope(neurohub, task, agent, request_id)
    if checkpoint_generation is not None or checkpoint_digest is not None:
        if recovery is None or previous is None:
            raise Denied("recovery archive requires a scoped replacement permission")
        recovery["archive"] = _archive_pin(checkpoint_generation, checkpoint_digest)
    with _transaction(store):
        old = read(store, task)
        if old and old.get("neurohub") and neurohub is None:
            raise Denied("replacing a NeuroHub recovery intent requires a new scoped intent")
        if old and old["id"] == request_id:
            if (old["agent"] != agent or old["authorization"] != authorization
                    or old["reason"] != reason.strip() or old.get("recovery") != recovery
                    or old.get("neurohub") != neurohub or old.get("codex") != codex):
                raise Denied("request already bound to different authorization")
            return {"applied": False, "record": old}
        if codex is not None and (not old or old["version"] != 1 or old["state"] != "armed"
                                  or old["agent"] != agent):
            raise Denied("Codex requires the original unspent permission")
        if codex is None and ((old and old.get("codex")) or (codex_single_start.protected(task) and apply)):
            raise Denied("this task requires a scoped Codex permission")
        if (old["id"] if old else None) != previous:
            raise Denied("previous fence changed; read before replacing")
        if store.mark(OWNER, task, KEY + ":" + request_id) is not None:
            raise Denied("request has already been used")
        if neurohub is not None:
            from .neurohub_recovery import check_history
            _, open_attempt = check_history(store, neurohub)
        else:
            open_attempt = _open_attempt(store, task)
        if open_attempt:
            raise Denied("task has an open attempt; resolve it without replay first")
        rec = {"version": 1, "id": request_id, "agent": agent, "authorization": authorization,
               "reason": reason.strip(), "at": iso(), "state": "armed", "attempt": "", "launched": False}
        if recovery:
            # Earlier runners fail closed on this version, including during a rollback.
            rec.update(version=4 if "archive" in recovery else 2, recovery=recovery)
        if neurohub is not None:
            rec.update(version=3, neurohub=neurohub)
        if codex is not None:
            rec.update(version=5, codex=codex)
        if apply:
            _save(store, task, rec)
        return {"applied": apply, "record": rec, "normal_admission_required": True}


def hold(store, agent, task, *, resume=False):
    try:
        from . import codex_single_start
        rec = read(store, task)
        if codex_single_start.protected(task) and not (rec and rec.get("codex")):
            return codex_single_start.HOLD
        if rec is None:
            return ""
        if rec["agent"] != agent:
            return HOLD if rec.get("neurohub") or rec.get("codex") else ""
        if not resume and rec["agent"] == agent and rec["state"] == "armed":
            return ""
        return HOLD
    except Denied as exc:
        return str(exc)


def pause_scope(permission):
    return (permission.get("recovery") or permission.get("codex")) if permission else None


def pause_matches(runner, scope: dict) -> bool:
    """The named lane recovery token is the only effective pause."""
    name = runner.agent.name
    return (not runner.agent.paused
            and not op_pause.legacy_paused(runner.cfg.state_dir, name, runner.legacy_pause)
            and op_pause.tokens(runner.cfg.state_dir, name) == [f"{name}/{scope['token']}"])


def pause_blocks(runner, recovery: dict | None) -> bool:
    return not pause_matches(runner, recovery) if recovery else runner.paused()


def recovery_candidates(runner, permissions):
    for task_id, permission in permissions:
        task = runner._task(task_id)
        if task and task.get("id") == task_id and runner._still_ours(task, "work"):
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


def claim(store, agent, task, *, recovery_id=None, neurohub_id=None, codex_id=None):
    from . import codex_single_start

    with _transaction(store):
        rec = read(store, task)
        if codex_single_start.protected(task) or codex_id or (rec and rec.get("codex")):
            if (not rec or not rec.get("codex") or rec["id"] != codex_id
                    or rec["agent"] != agent or _open_attempt(store, task)):
                raise Denied(codex_single_start.HOLD)
        if rec is None or rec["agent"] != agent:
            if recovery_id or neurohub_id or (rec and rec.get("neurohub")):
                raise Denied("recovery permission changed")
            return None
        if rec["agent"] != agent or rec["state"] != "armed":
            raise Denied(HOLD)
        if rec.get("neurohub") or neurohub_id:
            if neurohub_id != rec["id"] or not rec.get("neurohub") or _open_attempt(store, task):
                raise Denied("NeuroHub permission requires the matching fresh recovery start")
        if rec.get("recovery") or recovery_id:
            if not (recovery_id == rec["id"] and rec.get("recovery")):
                raise Denied("recovery permission requires the matching paused author start")
            if _open_attempt(store, task):
                raise Denied("task has an open attempt")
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


def launch(store, a, *, resume=False):
    """Irrevocably claim the sole exec and return its recovery scope, if any."""
    from . import codex_single_start

    with _transaction(store):
        rec = read(store, a.task_id)
        if codex_single_start.protected(a.task_id) and not (rec and rec.get("codex")):
            raise Denied(codex_single_start.HOLD)
        if rec is None or (rec["agent"] != a.agent and not (rec.get("neurohub") or rec.get("codex"))):
            return
        if (rec["agent"] != a.agent or rec["state"] != "claimed"
                or rec["attempt"] != a.id or rec["launched"]):
            raise Denied(HOLD)
        recovery = pause_scope(rec)
        if (recovery or rec.get("neurohub")) and (
                resume or a.mode != "work" or a.state != "starting" or a.turns or a.session_id):
            raise Denied("recovery permission requires a fresh launch")
        if rec.get("codex") and not rec.get("admitted"):
            raise Denied("Codex admit confirmation missing")
        rec.update(launched=True, launch_claimed_at=iso())
        _save(store, a.task_id, rec)
        return recovery


def command(argv=None):
    from . import codex_single_start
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
    parser.add_argument("--role", choices=["author", "tester"])
    parser.add_argument("--codex-profile-ref", help="exact subscription account reference")
    parser.add_argument("--check-codex", action="store_true",
                        help="read-only installed controls using synthetic checkout observations")
    parser.add_argument("--pause-token", help="exact lane-local operation token basename")
    parser.add_argument("--repository", help="canonical GitLab group/project used by the task")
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
        codex = None
        if args.codex_profile_ref or args.role == "tester":
            codex = dict(role=args.role, profile=args.codex_profile_ref,
                         repository=args.repository, token=args.pause_token)
        if args.check_codex:
            if (not codex or any((args.request_id, args.apply, args.previous, args.authorization, args.reason,
                                  args.checkpoint_plan, args.checkpoint_generation, args.checkpoint_digest))):
                raise Denied("Codex check requires role, profile, repository and pause token only")
            store = Store(db_path, initialize=False, readonly=True)
            out = codex_single_start.control(cfg, store, args.agent, args.task, codex)
        elif args.checkpoint_plan:
            from .checkpoint_archive import plan

            if (not args.checkpoint_generation or not args.repository
                    or any((args.request_id, args.apply, args.previous, args.authorization, args.reason,
                            args.role, args.pause_token, args.checkpoint_digest, codex))):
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
            if codex is not None:
                codex_single_start.validate_scope(args.task, args.agent, codex)
                codex_single_start.check_config(cfg, args.agent, codex)
            store = Store(db_path)
            out = request(store, args.agent, args.task, args.request_id, args.authorization or "",
                          reason=args.reason, previous=args.previous, apply=args.apply,
                          role=None if codex else args.role, pause_token=None if codex else args.pause_token,
                          repository=None if codex else args.repository, codex=codex,
                          checkpoint_generation=args.checkpoint_generation, checkpoint_digest=args.checkpoint_digest)
        elif any((args.apply, args.previous, args.authorization, args.reason,
                  args.role, args.pause_token, args.repository, args.checkpoint_generation, args.checkpoint_digest, codex)):
            raise Denied("request-id required to arm or replace")
        else:
            store = Store(db_path, initialize=False, readonly=True)
            out = {"record": read(store, args.task)}
        print(json.dumps(out, sort_keys=True))
        return 0
    except (ValueError, OSError, sqlite3.Error, WorkspaceError) as exc:
        print(json.dumps({"eligible": False, "reason": str(exc) if isinstance(exc, (Denied, WorkspaceError))
                          else type(exc).__name__}))
        return 2
    finally:
        if store:
            store.db.close()
