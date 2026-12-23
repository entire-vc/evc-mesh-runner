"""Private execution bridge for the configured Python account gate.

This process runs the existing gate's entry point, including its maintenance,
pause, transport, routing and account checks. The native execution lease is
independent of Mesh checkout. Server capacity uses an owner-issued permit.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime
import hashlib
import json
import os
import sqlite3
from pathlib import Path
import re
import stat
import subprocess
import sys
import time

from .ops_prechange import (Ledger, MODE, Refused, actor, available, check, client, digest,
                            native_generation, server_binding, uuid)


OUTPUT_KEYS = frozenset({
    "RES_ID", "RES_PROFILE", "RES_BACKEND", "RES_TASK_ROUTE", "RES_TASK_ROUTE_GENERATION",
    "RES_ADMITTED", "RES_CONSUMED", "RES_GENERATION", "ACCOUNT_CAPACITY_READY",
    "RES_RENEWED_WALL", "RES_RENEW_OK_WALL", "RES_RENEW_FAILS", "RELEASE_CONFIRMED",
    "RES_OPS_PRECHANGE_BINDING", "RES_OPS_PRECHANGE_RESOURCE_WORKSPACE", "RES_OPS_PRECHANGE_RENEWED",
})


def outputs(text):
    result = {}
    stripped = text.strip()
    if stripped.startswith("{") and stripped.endswith("}"):
        try:
            payload = json.loads(stripped)
        except json.JSONDecodeError:
            payload = None
        if isinstance(payload, dict):
            source = (
                payload["values"]
                if isinstance(payload.get("values"), dict) and not (OUTPUT_KEYS & payload.keys())
                else payload
            )
            for key in OUTPUT_KEYS:
                if key not in source:
                    continue
                value = source[key]
                if not isinstance(value, str) or len(value) > 512 or any(ord(c) < 32 for c in value):
                    raise Refused("invalid-native-gate-output")
                result[key] = value
            return result
    for line in text.splitlines():
        key, sep, value = line.partition("=")
        if sep and key in OUTPUT_KEYS:
            if ((key in result and result[key] != value) or len(value) > 512
                    or any(ord(c) < 32 for c in value)):
                raise Refused("invalid-native-gate-output")
            result[key] = value
    return result


def configured_gate(agent):
    """Use only the already configured reserve/end pair, never operator Python."""
    command = agent.start_gate_command
    if (len(command) != 2 or agent.turn_end_command != command
            or not Path(command[0]).name.startswith("python")):
        raise Refused("native-gate-protocol-unsupported")
    path = Path(command[1])
    return path, *gate_source(path)


def gate_source(path):
    if not path.is_absolute() or path.suffix != ".py" or path.resolve() != path:
        raise Refused("unsafe-native-gate")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid not in {0, os.getuid()} or info.st_mode & 0o022:
            raise Refused("unsafe-native-gate")
        code = stream.read()
    return code, hashlib.sha256(code).hexdigest()


def historical_file(path, cutoff):
    info = path.lstat()
    if (path.resolve() != path or not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
            or info.st_mode & 0o022 or info.st_nlink != 1 or getattr(info, "st_birthtime", 0) > cutoff):
        raise Refused("native-reservation-pointer-unknown")
    return info


def logged_pre_reserve_refusal(messages, prefix):
    """Match only gate decisions that return before any capacity reservation."""
    if len(messages) != 2 or not all(message.startswith(prefix) for message in messages):
        return False
    selected, held = (message[len(prefix):] for message in messages)
    passthrough = b"passthrough "
    if selected in (
        passthrough + b"no_selection:no_available_route",
        passthrough + b"no_selection:primary_has_no_sole_quota_trigger",
    ):
        return held == b"hold fresh_capacity_required:" + selected[len(passthrough):]
    return (held == b"hold fresh_capacity_required:account_switch_not_wired"
            and re.fullmatch(rb"passthrough account_switch_not_wired profile="
                             rb"(?:[a-zA-Z0-9_.-]+/)+[a-zA-Z0-9_.-]+", selected) is not None)


def separate_consumed_checkout(row, lease_id, cutoff, refusal_end, other_lanes):
    """Corroborate the checkout identity against the stored acquire request."""
    try:
        binding = row["lane"].casefold()
        request = uuid(row["checkout_request_id"])
        uuid(row["server_id"])
        generation = row["checkout_generation"]
        fence = row["fence"]
        worker, _, worker_request = row["worker_ref"].rpartition("/")
        acquire = json.loads(row["acquire"])
        return (
            row["state"] == "consumed" and binding in other_lanes and row["binding_id"] == binding
            and (row["created"] < cutoff or row["created"] >= refusal_end)
            and row["updated"] >= row["created"]
            and request != lease_id and row["writer_generation"] != lease_id
            and type(generation) is int and generation > 0 and row["writer_generation"] == str(generation)
            and type(fence) is int and fence > 0
            and worker.casefold() == binding and worker_request == request
            and isinstance(acquire, dict) and type(acquire.get("checkout_generation")) is int
            and isinstance(row["profile_id"], str) and bool(row["profile_id"])
            and all(acquire.get(key) == row[key] for key in
                    ("task_id", "profile_id", "checkout_generation", "checkout_request_id", "worker_ref"))
        )
    except (AttributeError, IndexError, TypeError, ValueError, Refused):
        return False


def journal_has_ambiguous_reservation(db, task_id, lease_id, cutoff, refusal_end, *, lane, other_lanes, server):
    recent = "(created>=? OR updated>=?)"
    params = []
    if server:
        recent = f"(lane IS NULL OR lane='' OR lower(lane)=?) AND {recent}"
        params.append(lane.casefold())
    rows = db.execute(
        "SELECT * FROM reservations WHERE writer_generation=? OR (task_id=? AND "
        f"(state IS NOT 'released' OR created IS NULL OR updated IS NULL OR ({recent})))",
        (lease_id, task_id, *params, cutoff, cutoff),
    )
    return any(not server or not separate_consumed_checkout(row, lease_id, cutoff, refusal_end, other_lanes)
               for row in rows)


def pre_reserve_refusal_proof(cfg, row, native, *, historical_gate=None):
    """Corroborate a known pre-reserve refusal with both reservation journals."""
    unknown = "native-reservation-pointer-unknown"
    if (row["state"] != "refused" or native["phase"] != "reserve-uncertain"
            or native["gate"] or native["pid"] is not None or native["runtime"] is not None):
        raise Refused(unknown)
    task_id, lane = row["source"]["id"], row["assignment"]["lane"]
    reviewer = next((agent for agent in cfg.agents if agent.name == lane), None)
    if reviewer is None:
        raise Refused(unknown)
    other_lanes = sorted({agent.name.casefold() for agent in cfg.agents} - {lane.casefold()})
    # The legacy hook timestamps its log to the second. Include that entire second
    # in the journal checks and reject every other matching reserve log line.
    cutoff = int(row["created"])
    start = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(cutoff)).encode()
    scope = f" [{lane}] #{task_id[:8]} reserve: ".encode()
    prefix = f"runtime.route_execution: #{task_id[:8]} ".encode()
    stamps, messages = [], []
    try:
        path, _, gate_sha = configured_gate(reviewer)
        if path.name != "mesh-runner-gate.py":
            raise Refused(unknown)
        if historical_gate is not None:
            if historical_gate.name != path.name:
                raise Refused(unknown)
            # These bytes are evidence for the recorded digest only. The
            # configured hook remains the sole executable account gate.
            _, gate_sha = gate_source(historical_gate)
        if gate_sha != native["gate_sha256"]:
            raise Refused(unknown)
        log = Path.home() / ".mesh-runner/gate.log"
        log_info = historical_file(log, row["created"])
        with log.open("rb") as stream:
            if not os.path.samestat(log_info, os.fstat(stream.fileno())):
                raise Refused(unknown)
            for line in stream:
                if line[:19] >= start and line[19:].startswith(scope):
                    stamps.append(line[:19])
                    messages.append(line[19 + len(scope):].rstrip(b"\n").split(b" trace=", 1)[0])
                    if len(messages) > 2:
                        raise Refused(unknown)
        if not logged_pre_reserve_refusal(messages, prefix) or stamps[0] != stamps[1]:
            raise Refused(unknown)
        refused_at = stamps[0].decode("ascii")
        refused_wall_time = datetime.strptime(refused_at, "%Y-%m-%dT%H:%M:%S")
        # If this wall-clock second occurs twice, protect the later occurrence too.
        refusal_end = max(refused_wall_time.replace(fold=fold).timestamp() for fold in (0, 1)) + 1
        # Reserve writes either a local reservation or a server intent. A server
        # acquire requires admit, which this lease never reached. Keep released
        # records in the search as evidence a reservation may have been attempted.
        for name in ("reservations.sqlite", "server-reservations.sqlite"):
            journal = Path.home() / ".mesh-writer-leases" / name
            info = historical_file(journal, row["created"])
            with closing(sqlite3.connect(journal.as_uri() + "?mode=ro", uri=True)) as db:
                db.row_factory = sqlite3.Row
                db.execute("BEGIN")
                history = db.execute("SELECT 1 FROM reservations WHERE created < ? LIMIT 1", (cutoff,)).fetchone()
                ambiguous = journal_has_ambiguous_reservation(
                    db, task_id, native["lease_id"], cutoff, refusal_end, lane=lane, other_lanes=other_lanes,
                    server=name == "server-reservations.sqlite",
                )
                if not history or ambiguous or not os.path.samestat(info, historical_file(journal, row["created"])):
                    raise Refused(unknown)
        if not os.path.samestat(log_info, historical_file(log, row["created"])):
            raise Refused(unknown)
    except (OSError, OverflowError, sqlite3.Error, ValueError, Refused):
        raise Refused(unknown) from None
    return digest({"request": row["id"], "lease": native["lease_id"], "gate_sha256": gate_sha,
                   "refused_at": refused_at})


def execute(cfg, ledger, request_id, phase, *, supervisor=None):
    row = ledger.get(request_id)
    if bool(row["unit"].get("protected_completion")) != (supervisor is not None):
        raise Refused("protected-completion-mode-mismatch")
    matches = [a for a in cfg.agents if a.name == row["assignment"]["lane"]]
    if len(matches) != 1:
        raise Refused("selected-reviewer-not-configured")
    reviewer = matches[0]
    path, _, code_sha = configured_gate(reviewer)
    interpreter = Path(reviewer.start_gate_command[0])
    command = reviewer.start_gate_command
    if supervisor is not None:
        from .ops_prechange_supervisor import isolated_python
        code_sha = supervisor.gate_digest(interpreter, path, reviewer)
        command = supervisor.control_policy().command(isolated_python(interpreter, path, []))
    # Release is still available after source changes, pauses or a worker crash.
    if phase != "end":
        if (recovery := row["unit"].get("final_recovery")) and code_sha != recovery["binding"]["gate"]["sha256"]:
            raise Refused("final-recovery-gate-changed")
        available(cfg, reviewer)
        mesh = client(cfg, reviewer, protected=supervisor is not None)
        me = actor(mesh)
        if (me["id"] != row["assignment"]["agent_id"]
                or me["workspace_id"] != row["source"]["workspace_id"]):
            raise Refused("native-reviewer-identity-changed")
        check(cfg, mesh, row, supervisor=supervisor)
    native = ledger.gate_intent(request_id, phase, code_sha)
    # Inherited card identity and prior admission pointers cannot cross this boundary.
    env = (supervisor.gate_environment(interpreter) if supervisor is not None
           else {k: v for k, v in os.environ.items() if not k.startswith("MESH_RUNNER_")})
    env.update(
        MESH_RUNNER_AGENT=reviewer.name,
        MESH_RUNNER_LANE=reviewer.name,
        MESH_RUNNER_AGENT_ID=row["assignment"]["agent_id"],
        MESH_RUNNER_TASK=row["source"]["id"],
        MESH_RUNNER_MODE=MODE,
        MESH_RUNNER_HARNESS=row["assignment"]["family"],
        MESH_RUNNER_PHASE=phase,
        MESH_RUNNER_REQUIRE_ACCOUNT_CAPACITY="1",
        MESH_RUNNER_ATTEMPT=native["lease_id"],
        MESH_RUNNER_OUTCOME="ops-prechange",
        MESH_RUNNER_CHECKOUT_SESSION=native["lease_id"],
        MESH_RUNNER_EXPECTED_API=cfg.mesh_url,
        MESH_RUNNER_EXPECTED_KEY_SHA256=hashlib.sha256(reviewer.key.encode("utf-8")).hexdigest(),
    )
    env.update({"MESH_RUNNER_GATE_" + k: v for k, v in native["gate"].items()
                if k in OUTPUT_KEYS and k not in {"RELEASE_CONFIRMED", "RES_OPS_PRECHANGE_RENEWED"}})
    if native["gate"].get("RES_BACKEND") == "server" and native_generation(native):
        env.update(MESH_RUNNER_OPS_PRECHANGE_REQUEST=native["lease_id"],
                   MESH_RUNNER_OPS_PRECHANGE_GENERATION=native_generation(native),
                   MESH_RUNNER_OPS_PRECHANGE_OWNER=row["source"]["assignee_id"])
    stdout_text = ""
    values, ok = {}, False
    try:
        verified_path, _, current_sha = configured_gate(reviewer)
        if supervisor is not None:
            current_sha = supervisor.gate_digest(interpreter, verified_path, reviewer)
        if verified_path != path or current_sha != code_sha:
            raise Refused("native-gate-changed")
        proc = subprocess.run(
            command,
            env=env,
            cwd=supervisor.state if supervisor is not None else None,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=120,
        )
        stdout_text = proc.stdout or ""
        values = outputs(stdout_text)
        ok = proc.returncode == 0
        if phase in {"reserve", "admit"}:
            merged = dict(native["gate"], **values)
            backend = merged.get("RES_BACKEND", "local")
            ok = (ok and merged.get("ACCOUNT_CAPACITY_READY") == "1"
                  and merged.get("RES_PROFILE") == row["assignment"]["profile_id"]
                  and backend in {"local", "server"} and bool(merged.get("RES_ID")))
            if ok and backend == "server":
                server_binding(merged)
            if phase == "admit":
                ok = (ok and values.get("RES_CONSUMED") == "1"
                      and values.get("RES_GENERATION") == native_generation(native)
                      and (backend == "local" or values.get("RES_ADMITTED") == "1"))
        if phase == "renew":
            # Server renew must confirm a fresh extension. Local renew emits no receipt.
            ok = (ok and values.get("RES_RENEW_FAILS", "0") == "0"
                  and (native["gate"].get("RES_BACKEND", "local") == "local"
                       or values.get("RES_OPS_PRECHANGE_RENEWED") == "1"))
        else:
            values.pop("RES_OPS_PRECHANGE_RENEWED", None)
    except subprocess.TimeoutExpired as exc:
        if isinstance(exc.stdout, bytes):
            stdout_text = exc.stdout.decode("utf-8", "replace")
        elif isinstance(exc.stdout, str):
            stdout_text = exc.stdout
        ok = False
    except (OSError, Refused):
        ok = False
    finally:
        # An interrupted external side effect remains uncertain, never reusable.
        # A gate may print its reservation before raising. Preserve that pointer
        # so the worker can release it, without publishing any native diagnostics.
        if not values and stdout_text:
            try:
                values = outputs(stdout_text)
            except Refused:
                pass
        receipt = ledger.gate_receipt(request_id, phase, values, ok)
    if receipt["phase"] != phase + "-done":
        raise Refused("native-account-gate-refused")


def main(argv=None):
    from .config import load
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", required=True)
    p.add_argument("--request", required=True)
    p.add_argument("--phase", required=True, choices=("reserve", "admit", "renew", "end"))
    p.add_argument("--protected-completion", action="store_true")
    p.add_argument("--config-sha256")
    p.add_argument("--runner-sha256")
    p.add_argument("--python-sha256")
    args = p.parse_args(argv)
    ledger = None
    try:
        supervisor = None
        if args.protected_completion:
            from .ops_prechange_supervisor import enrolled, executable_digest
            supervisor, raw = enrolled(args.config)
            if (supervisor.config_sha256 != args.config_sha256
                    or supervisor.runner_sha256 != args.runner_sha256
                    or executable_digest(Path(sys.executable), native=True) != args.python_sha256):
                raise Refused("protected-completion-config-changed")
            cfg = load(args.config, source_raw=raw)
            if cfg.state_dir != supervisor.state:
                raise Refused("protected-completion-state-mismatch")
        else:
            cfg = load(args.config)
        ledger = Ledger(cfg.state_dir / "ops-prechange.sqlite3")
        execute(cfg, ledger, args.request, args.phase, supervisor=supervisor)
        return 0
    except Exception:
        # Hook stderr/native output/config errors can contain private values.
        print("native account gate refused", file=sys.stderr)
        return 3
    finally:
        if ledger:
            ledger.close()


if __name__ == "__main__":
    raise SystemExit(main())
