"""Exact subject and admission for review of an operational Result."""

import argparse
import array
import json
import os
import re
import socket
import sqlite3
import stat
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import lane_writer_lock, launch_guard
from .adapters.base import LaunchProbeDenied
from .adapters.registry import get_spec, launch_family
from .prechange_verdict import FINISH_REVIEW_RE
from .selection import parse_time
from .spend_attribution import (
    GATE_HEAD, OPS_RESULT_PREFIX, Refused, ops_result_id,
)

GATE_RECEIPT = "RES_OPS_REVIEW"
PROTECTED_TASK = "7fa4756f-96a5-4fbd-a749-50ffa083a64a"
PROTECTED_LANE = "relay-reviewer-claude"
AGY_UNVERIFIED = "lane-write-boundary-agy-review-unverified"
_SPAWN_GRANT = b"AGY_SPAWN_V1"
_AGY_PROJECTION = Path("/private/var/db/mesh-runner/agy-review.json")
_ROUTE_GENERATION = "RES_TASK_ROUTE_GENERATION"
_ENV_PROFILE = "MESH_RUNNER_OPS_REVIEW_PROFILE"
_ENV_GENERATION = "MESH_RUNNER_TASK_ROUTE_GENERATION"
_MAX_AGE = timedelta(minutes=30)
_FINISH_COMMENT_DELAY = timedelta(seconds=1)
_PROVENANCE_DIR = Path("/private/var/db/mesh-runner/ops-review-provenance")
_PROVENANCE_LIMIT = 4096
_BINDING = frozenset({
    "task_id", "result_id", "author_id", "author_attempt_id", "author_family",
    "reviewer_id", "lane", "profile", "reviewer_family",
})
_GEMINI = "neurohub/gemini/api"


def _uuid(value):
    return isinstance(value, str) and ops_result_id(OPS_RESULT_PREFIX + value) == value


def _time(value):
    return parse_time(value) if isinstance(value, str) else None


def _finish_outcome(result, comments, outcomes):
    # Mesh exposes the command and its resulting comment separately. Match the
    # server-recorded author, typed evidence and the write interval in both directions.
    candidates = []
    for row in outcomes:
        if (not isinstance(row, dict) or row.get("task_id") != result["task_id"]
                or row.get("agent_id") != result["author_id"]
                or row.get("kind") != "review" or row.get("result_kind") != "ops"
                or not _uuid(row.get("id"))):
            continue
        at = _time(row.get("created_at"))
        note = str(row.get("note") or "").strip()
        if at is None or not note:
            continue
        matches = []
        for comment in comments:
            if (not isinstance(comment, dict) or comment.get("task_id") != result["task_id"]
                    or comment.get("author_id") != result["author_id"]):
                continue
            created = _time(comment.get("created_at"))
            if created is None or not at <= created <= at + _FINISH_COMMENT_DELAY:
                continue
            body = str(comment.get("body") or "")
            evidence = body.partition("\n")[2].strip()
            if FINISH_REVIEW_RE.match(body) and (evidence == note or evidence.startswith(note + "\n\n")):
                matches.append(comment.get("id"))
        if matches == [result["id"]]:
            candidates.append((row, at))
    if len(candidates) != 1:
        raise Refused("ops review Result lacks a unique finish_task outcome")
    return candidates[0]


def select_result(task, comments, author_id):
    """Find the latest authenticated author submission, including on a waiting card."""
    task_id = task.get("id")
    if not _uuid(task_id) or not _uuid(author_id):
        raise Refused("invalid ops review source identity")
    candidates = []
    for comment in comments:
        if (not isinstance(comment, dict) or comment.get("task_id") != task_id
                or comment.get("author_id") != author_id or comment.get("author_type") != "agent"):
            continue
        meta = comment.get("metadata")
        if (not isinstance(meta, dict) or meta.get("command") != "finish_task"
                or meta.get("to") != "review"
                or not FINISH_REVIEW_RE.match(str(comment.get("body") or ""))):
            continue
        at = _time(comment.get("created_at"))
        if at is None or not _uuid(comment.get("id")):
            raise Refused("invalid ops review Result identity")
        candidates.append((at, comment))
    candidates.sort(key=lambda entry: entry[0], reverse=True)
    if not candidates or (len(candidates) > 1 and candidates[0][0] == candidates[1][0]):
        raise Refused("missing or ambiguous ops review Result")
    latest = candidates[0][1]
    if latest["metadata"].get("result_kind") != "ops":
        raise Refused("latest author Result has a different review kind")
    return latest


def _legacy_provenance(result, outcome):
    # Lanes may share the Runner UID. The operator's file is outside their
    # write boundary and pins the family independently of the local journal.
    try:
        raw = launch_guard.read_root_projection(
            _PROVENANCE_DIR / (outcome["id"] + ".json"), max_size=_PROVENANCE_LIMIT,
        )
        receipt = json.loads(raw, object_pairs_hook=_unique_pairs)
    except FileNotFoundError:
        raise Refused("ops review outcome lacks an exact Runner attempt and turn") from None
    except (OSError, ValueError, RecursionError, launch_guard.GuardRefused, lane_writer_lock.Refused):
        raise Refused("ops review provenance is unreadable") from None
    expected = {"task_id": result["task_id"], "result_id": result["id"],
                "author_id": result["author_id"], "outcome_id": outcome["id"]}
    fields = {"version", "attempt_id", "turn_id", "author_family", "evidence_artifact_id"}
    if (not isinstance(receipt, dict) or receipt.keys() != expected.keys() | fields
            or type(receipt["version"]) is not int or receipt["version"] != 1
            or any(receipt[key] != value for key, value in expected.items())
            or not _uuid(receipt["attempt_id"]) or not _uuid(receipt["evidence_artifact_id"])
            or not isinstance(receipt["author_family"], str) or not receipt["author_family"]
            or not isinstance(receipt["turn_id"], str)
            or not re.fullmatch(r"[1-9][0-9]*", receipt["turn_id"])):
        raise Refused("ops review provenance differs from the Result")
    return receipt["attempt_id"], receipt["turn_id"], receipt["author_family"]


def preflight(mesh, store, *, task_id, author_id, result_id):
    """Verify an exact Result against Mesh and launch history using reads only."""
    if not all(_uuid(value) for value in (task_id, author_id, result_id)):
        raise Refused("invalid ops review source identity")
    task = mesh.task(task_id)
    if not isinstance(task, dict) or task.get("id") != task_id:
        raise Refused("ops review source card differs")
    comments = mesh.comments_all(task_id)
    result = select_result(task, comments, author_id)
    if result["id"] != result_id:
        raise Refused("ops review Result differs")

    if result.get("updated_at") and _time(result["updated_at"]) != _time(result["created_at"]):
        raise Refused("ops review Result has been edited")
    outcome, finished = _finish_outcome(result, comments, mesh.turn_outcomes(task_id, limit=100))
    attempt_id, turn_id = outcome.get("session_id"), outcome.get("turn_id")
    attested_family = None
    if attempt_id is None and turn_id is None:
        attempt_id, turn_id, attested_family = _legacy_provenance(result, outcome)
    if not _uuid(attempt_id) or not isinstance(turn_id, str) or not turn_id:
        raise Refused("ops review outcome lacks an exact Runner attempt and turn")
    attempt = store.get(attempt_id)
    if attempt is None or attempt.task_id != task_id:
        raise Refused("ops review author attempt missing from the source card")

    launches = []
    for at, kind, detail in store.events(attempt_id):
        if kind != "launch" or (started := _time(at)) is None or started > finished:
            continue
        row = json.loads(detail)
        if (isinstance(row, dict) and type(row.get("turn")) is int
                and str(row["turn"]) == turn_id):
            launches.append(row)
    if len(launches) != 1 or launches[0].get("observed_assignee") != author_id:
        raise Refused("missing or ambiguous ops review author launch")
    harness = launches[0].get("harness")
    # The historical launch event has no profile for a provider-routed Pi turn.
    if not isinstance(harness, str) or get_spec(harness) is None or harness == "pi":
        raise Refused("ops review author family unavailable")
    family = launch_family(harness)
    if attested_family is not None and family != attested_family:
        raise Refused("ops review author family differs from attested launch")
    return {"task_id": task_id, "result_id": result_id, "author_id": author_id,
            "author_attempt_id": attempt_id, "author_family": family}


def _unique_pairs(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise Refused("duplicate ops review receipt field")
        obj[key] = value
    return obj


def _subscription_profile(profile):
    return isinstance(profile, str) and re.fullmatch(r"google/[a-z0-9_-]+/subscription", profile) is not None


def _check_subscription_binding(receipt, agy_home):
    if (receipt["task_id"], receipt["lane"], receipt["author_family"]) != (
            PROTECTED_TASK, PROTECTED_LANE, "codex"):
        raise Refused("ops review subscription subject differs")
    try:
        raw = launch_guard.read_root_projection(_AGY_PROJECTION, max_size=4096)
        pin = json.loads(raw, object_pairs_hook=_unique_pairs)
    except (OSError, ValueError, RecursionError, RuntimeError):
        raise Refused("ops review subscription binding unreadable") from None
    pinned_home = pin.pop("agy_home", None) if isinstance(pin, dict) else None
    if (not isinstance(pinned_home, str) or type(pin.get("version")) is not int
            or pin != {"version": 1, **{key: receipt[key] for key in _BINDING}}):
        raise Refused("ops review subscription binding differs")
    home = Path(pinned_home)
    if not home.is_absolute() or home.as_posix() != pinned_home or ".." in home.parts:
        raise Refused("ops review subscription account home is invalid")
    if agy_home is not None:
        try:
            matches = agy_home == pinned_home and home.resolve(strict=True) == home and home.is_dir()
        except (OSError, RuntimeError, ValueError):
            matches = False
        if not matches:
            raise Refused("ops review subscription account home differs")


def check_gate(gate, *, task_id, agent_id, lane, mode, previous=None, now=None, current=True, agy_home=None):
    """Validate a trusted gate response and preserve its immutable binding across phases."""
    revision = gate.get(GATE_HEAD)
    tagged = isinstance(revision, str) and revision.startswith(OPS_RESULT_PREFIX)
    if not tagged and GATE_RECEIPT not in gate and previous is None:
        return None

    raw = gate.get(GATE_RECEIPT)
    if not isinstance(raw, str) or not 1 <= len(raw) <= 4096:
        raise Refused("missing ops review admission")
    try:
        receipt = json.loads(raw, object_pairs_hook=_unique_pairs)
    except (ValueError, RecursionError):
        raise Refused("invalid ops review admission") from None
    if not isinstance(receipt, dict) or receipt.keys() != _BINDING | {"checked_at", "expires_at"}:
        raise Refused("invalid ops review admission")
    if not all(_uuid(receipt[key]) for key in ("task_id", "result_id", "author_id",
                                              "author_attempt_id", "reviewer_id")):
        raise Refused("invalid ops review admission identity")
    if (mode != "review" or receipt["task_id"] != task_id or receipt["reviewer_id"] != agent_id
            or receipt["lane"] != lane or receipt["result_id"] != ops_result_id(revision)
            or receipt["author_id"] == agent_id):
        raise Refused("ops review subject differs")
    profile = receipt["profile"]
    subscription = _subscription_profile(profile)
    if ((profile != _GEMINI and not subscription)
            or gate.get("RES_PROFILE") != profile or gate.get("RES_TASK_ROUTE") != profile):
        raise Refused("ops review profile differs")
    author, reviewer = receipt["author_family"], receipt["reviewer_family"]
    if (not isinstance(author, str) or not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", author)
            or reviewer != launch_family("agy" if subscription else "pi", profile) or author == reviewer):
        raise Refused("ops review family differs or is shared")
    if subscription:
        generation = gate.get(_ROUTE_GENERATION)
        if not isinstance(generation, str) or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", generation):
            raise Refused("ops review subscription route generation missing or invalid")
        _check_subscription_binding(receipt, agy_home)
    checked, expires = (_time(receipt[key]) for key in ("checked_at", "expires_at"))
    now = now or datetime.now(timezone.utc)
    if (checked is None or expires is None or checked > now
            or not checked < expires <= checked + _MAX_AGE or (current and now >= expires)):
        raise Refused("ops review admission is stale")
    if previous is not None:
        if any(previous[key] != receipt[key] for key in _BINDING):
            raise Refused("ops review admission changed")
        if checked <= _time(previous["checked_at"]):
            raise Refused("ops review observation was not refreshed")
    return receipt


def authorize_subscription(runner, attempt, harness, env, gate, policy):
    """Keep the exact admitted subscription on the kernel-confined AGY path."""
    if (harness != "agy" or policy is None or runner.cfg.guarded_reload is None
            or gate.get("RES_ADMITTED") != "1"
            or not _subscription_profile(gate.get("RES_PROFILE"))
            or env.get(_ENV_PROFILE) != gate.get("RES_PROFILE")
            or env.get(_ENV_GENERATION) != gate.get(_ROUTE_GENERATION)):
        return None
    try:
        receipt = check_gate(gate, task_id=attempt.task_id, agent_id=runner.agent_id,
                             lane=runner.agent.name, mode=attempt.mode, agy_home=env.get("AGY_HOME") or "")
    except Refused:
        return None
    if receipt is not None:
        return {key: receipt[key] for key in _BINDING}
    return None


def _receive_spawn_locks(channel, stack):
    """Keep the original locked file descriptions alive after the Board hook exits."""
    fds = array.array("i")
    data, controls, flags, _ = channel.recvmsg(len(_SPAWN_GRANT) + 1, socket.CMSG_SPACE(3 * fds.itemsize),
                                              getattr(socket, "MSG_CMSG_CLOEXEC", 0))
    for level, kind, payload in controls:
        if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
            fds.frombytes(payload[:len(payload) - len(payload) % fds.itemsize])
    for fd in fds:
        stack.callback(os.close, fd)
    if data != _SPAWN_GRANT or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) or len(fds) != 3:
        raise Refused("invalid AGY spawn grant")
    identities = set()
    for fd, is_expected in zip(fds, (stat.S_ISDIR, stat.S_ISREG, stat.S_ISDIR)):
        os.set_inheritable(fd, False)
        info = os.fstat(fd)
        if not is_expected(info.st_mode) or not info.st_nlink:
            raise Refused("invalid AGY spawn lock")
        identities.add((info.st_dev, info.st_ino))
    if len(identities) != len(fds):
        raise Refused("duplicate AGY spawn lock")


@contextmanager
def subscription_spawn(runner, attempt, gate, env, policy, binding):
    """Recheck the consumed reservation once per start or resume, through native handoff."""
    with ExitStack() as locks:
        try:
            checkout = attempt.checkout or {}
            generation = checkout.get("generation")
            if (not runner.agent.start_gate_command or not runner.agent.turn_end_command
                    or gate.get("RES_BACKEND") != "server" or gate.get("RES_CONSUMED") != "1"
                    or type(generation) is not int or generation < 1 or gate.get("RES_GENERATION") != str(generation)
                    or not checkout.get("request_id") or not checkout.get("session_id")
                    or any(not gate.get(key) for key in ("RES_ID", "RES_RELAY_SERVER_PIN", "RES_RELAY_INTENT"))
                    or runner._pending_releases(attempt.task_id)):
                raise Refused("missing or pending AGY reservation")
            hook_env = runner._hook_env(attempt.task_id, attempt.mode, "agy-spawn", attempt, gate)
            receiver, sender = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
            with receiver, sender:
                hook_env["MESH_RUNNER_AGY_LOCK_SOCKET"] = str(sender.fileno())
                rc, _, _ = runner._run_hook(runner.agent.start_gate_command, hook_env, timeout=30,
                                            pass_fds=(sender.fileno(),))
                if rc != 0:
                    raise Refused("AGY reservation denied")
                receiver.setblocking(False)
                _receive_spawn_locks(receiver, locks)
            if (runner._gate_of(attempt) != gate or runner._pending_releases(attempt.task_id)
                    or authorize_subscription(runner, attempt, "agy", env, gate, policy) != binding):
                raise Refused("AGY admission changed")
        except (OSError, ValueError, sqlite3.Error, OverflowError):
            raise LaunchProbeDenied(AGY_UNVERIFIED) from None
        yield


def check_author_provenance(mesh, store, binding):
    observed = preflight(mesh, store, task_id=binding["task_id"], author_id=binding["author_id"],
                         result_id=binding["result_id"])
    if any(binding[key] != value for key, value in observed.items()):
        raise Refused("ops review author provenance differs")


def check_phase(mesh, store, phase, prior, fresh, **context):
    """Require the hook to reissue the receipt at each guarded admission phase."""
    carried = prior.get(GATE_HEAD)
    if not any(GATE_RECEIPT in gate or (
        isinstance(gate.get(GATE_HEAD), str) and gate[GATE_HEAD].startswith(OPS_RESULT_PREFIX)
    ) for gate in (prior, fresh)):
        return
    if GATE_RECEIPT not in fresh:
        raise Refused("ops review phase receipt missing or changed")
    expected = None
    if phase != "reserve":
        expected = check_gate(prior, current=False, **context)
        if expected is None or fresh.get(GATE_HEAD, carried) != carried:
            raise Refused("ops review phase receipt missing or changed")
    binding = check_gate({**prior, **fresh}, previous=expected, **context)
    if binding is None:
        raise Refused("ops review subject missing")
    if _subscription_profile(binding["profile"]) and expected is not None:
        if (fresh.get("RES_ADMITTED") != "1" or fresh.get(_ROUTE_GENERATION) != prior.get(_ROUTE_GENERATION)
                or any(fresh.get(key) != binding["profile"] for key in ("RES_PROFILE", "RES_TASK_ROUTE"))):
            raise Refused("ops review subscription route was not rechecked")
    check_author_provenance(mesh, store, binding)


def command(argv):
    from .config import load
    from .mesh import MeshClient, MeshError
    from .store import Store

    parser = argparse.ArgumentParser(prog="mesh-runner ops-review-preflight")
    parser.add_argument("--config", required=True)
    parser.add_argument("--agent", required=True, help="lane authorized to read the source card")
    parser.add_argument("--task", required=True)
    parser.add_argument("--author", required=True, help="author's Mesh agent UUID")
    parser.add_argument("--result", required=True, help="exact Result comment UUID")
    args = parser.parse_args(argv)
    cfg = load(args.config)
    lane = next((agent for agent in cfg.agents if agent.name == args.agent), None)
    if lane is None:
        parser.error("--agent must name a configured lane")
    mesh = MeshClient(cfg.mesh_url, lane.key, basic_auth=cfg.mesh_basic_auth)
    try:
        with closing(Store(cfg.state_dir / "runner.sqlite", initialize=False, readonly=True)) as store:
            subject = preflight(mesh, store, task_id=args.task, author_id=args.author, result_id=args.result)
    except Refused as exc:
        print(json.dumps({"status": "refused", "reason": str(exc)}))
        return 2
    except MeshError as exc:
        print(json.dumps({"status": "refused", "reason": "Mesh read failed", "http_status": exc.status}))
        return 2
    except (OSError, sqlite3.Error, ValueError):
        print(json.dumps({"status": "refused", "reason": "ops review source unreadable"}))
        return 2
    print(json.dumps({"status": "observed", **subject}, sort_keys=True))
    return 0
