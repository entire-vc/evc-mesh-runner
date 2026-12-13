"""Private execution bridge for the configured Python account gate.

This process runs the existing gate's entry point, including its maintenance,
pause, transport, routing and account checks. Only the capacity writer identity
is specialized: a local native execution lease is never a Mesh checkout. Server
and paid reservations require a different authority and are not admitted here.
"""
from __future__ import annotations

import argparse
from contextlib import closing, redirect_stdout
import hashlib
import io
import json
import os
import sqlite3
from pathlib import Path
import re
import stat
import sys
import time
import types

from .ops_prechange import Ledger, MODE, Refused, actor, available, check, client, digest, uuid


OUTPUT_KEYS = frozenset({
    "RES_ID", "RES_PROFILE", "RES_BACKEND", "RES_TASK_ROUTE", "RES_TASK_ROUTE_GENERATION",
    "RES_ADMITTED", "RES_CONSUMED", "RES_GENERATION", "ACCOUNT_CAPACITY_READY",
    "RES_RENEWED_WALL", "RES_RENEW_OK_WALL", "RES_RENEW_FAILS", "RELEASE_CONFIRMED",
})


def outputs(text):
    result = {}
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
    if selected == b"passthrough no_selection:no_available_route":
        return held == b"hold fresh_capacity_required:no_selection:no_available_route"
    return (held == b"hold fresh_capacity_required:account_switch_not_wired"
            and re.fullmatch(rb"passthrough account_switch_not_wired profile="
                             rb"(?:[a-zA-Z0-9_.-]+/)+[a-zA-Z0-9_.-]+", selected) is not None)


def separate_consumed_checkout(row, lease_id, cutoff, other_lanes):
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
            and row["created"] < cutoff and row["updated"] >= row["created"]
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


def journal_has_ambiguous_reservation(db, task_id, lease_id, cutoff, *, lane, other_lanes, server):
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
    return any(not server or not separate_consumed_checkout(row, lease_id, cutoff, other_lanes) for row in rows)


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
                    db, task_id, native["lease_id"], cutoff, lane=lane, other_lanes=other_lanes,
                    server=name == "server-reservations.sqlite",
                )
                if not history or ambiguous or not os.path.samestat(info, historical_file(journal, row["created"])):
                    raise Refused(unknown)
        if not os.path.samestat(log_info, historical_file(log, row["created"])):
            raise Refused(unknown)
        refused_at = stamps[0].decode("ascii")
        time.strptime(refused_at, "%Y-%m-%dT%H:%M:%S")
    except (OSError, sqlite3.Error, ValueError, Refused):
        raise Refused(unknown) from None
    return digest({"request": row["id"], "lease": native["lease_id"], "gate_sha256": gate_sha,
                   "refused_at": refused_at})


def bind_writer(gate_class, lease_id, expected_key, expected_api):
    """Use the gate's bounded-review holds and a native capacity CAS identity.

    The bridge has just authenticated the pinned, active source and reviewer.
    Delivery-owner human/completion gates are neither lifted nor executed by a
    source-only assessment. Reuse the configured gate's bounded-review holds for
    disk/fixture limits; keep every other phase in the distinct native mode.
    No source-review queue unit, MR state or checkout is manufactured.
    """
    class NativeLeaseGate(gate_class):
        def __init__(self):
            super().__init__()
            if self.key != expected_key or self.api.rstrip("/") != expected_api.rstrip("/"):
                raise Refused("native-gate-identity-changed")

        def writer(self):
            return {"session_id": lease_id, "task_id": self.tid, "api_url": self.api,
                    "lane_id": getattr(self, "capacity_lane", self.name)}

        def holds(self, task=None):
            mode = self.mode
            ready = getattr(self, "source_review_ready", False)
            try:
                self.mode, self.source_review_ready = "source-review", True
                return super().holds(task)
            finally:
                self.mode, self.source_review_ready = mode, ready

    return NativeLeaseGate


def execute(cfg, ledger, request_id, phase):
    row = ledger.get(request_id)
    matches = [a for a in cfg.agents if a.name == row["assignment"]["lane"]]
    if len(matches) != 1:
        raise Refused("selected-reviewer-not-configured")
    reviewer = matches[0]
    path, code, code_sha = configured_gate(reviewer)
    # Release is still available after source changes, pauses or a worker crash.
    if phase != "end":
        available(cfg, reviewer)
        mesh = client(cfg, reviewer)
        me = actor(mesh)
        if (me["id"] != row["assignment"]["agent_id"]
                or me["workspace_id"] != row["source"]["workspace_id"]):
            raise Refused("native-reviewer-identity-changed")
        check(cfg, mesh, row)
    native = ledger.gate_intent(request_id, phase, code_sha)
    # Inherited card identity and prior admission pointers cannot cross this boundary.
    for key in list(os.environ):
        if key.startswith("MESH_RUNNER_"):
            os.environ.pop(key)
    os.environ.update(MESH_RUNNER_AGENT=reviewer.name, MESH_RUNNER_LANE=reviewer.name,
                      MESH_RUNNER_AGENT_ID=row["assignment"]["agent_id"],
                      MESH_RUNNER_TASK=row["source"]["id"], MESH_RUNNER_MODE=MODE,
                      MESH_RUNNER_HARNESS=row["assignment"]["family"],
                      MESH_RUNNER_PHASE=phase, MESH_RUNNER_REQUIRE_ACCOUNT_CAPACITY="1",
                      MESH_RUNNER_ATTEMPT=native["lease_id"], MESH_RUNNER_OUTCOME="ops-prechange")
    os.environ.update({"MESH_RUNNER_GATE_" + k: v for k, v in native["gate"].items()})
    module = types.ModuleType("_configured_ops_prechange_gate")
    module.__file__ = str(path)
    sys.path.insert(0, str(path.parent))
    capture = io.StringIO()
    values, ok = {}, False
    try:
        # Compile the exact bytes that were pinned, rather than reopening the file.
        with redirect_stdout(capture):
            exec(compile(code, str(path), "exec"), module.__dict__)
            module.Gate = bind_writer(module.Gate, native["lease_id"], reviewer.key, cfg.mesh_url)
            rc = module.main()
        values = outputs(capture.getvalue())
        ok = rc == 0
        if phase in {"reserve", "admit"}:
            merged = dict(native["gate"], **values)
            ok = (ok and merged.get("ACCOUNT_CAPACITY_READY") == "1"
                  and merged.get("RES_PROFILE") == row["assignment"]["profile_id"]
                  and merged.get("RES_BACKEND", "local") == "local" and bool(merged.get("RES_ID")))
            if phase == "admit":
                ok = (ok and values.get("RES_CONSUMED") == "1"
                      and values.get("RES_GENERATION") == native["lease_id"])
        if phase == "renew":
            # Local consumed reservations do not expire and emit no renewal keys.
            ok = ok and values.get("RES_RENEW_FAILS", "0") == "0"
        if phase == "end":
            ok = ok and values.get("RELEASE_CONFIRMED") == "1"
    finally:
        # An interrupted external side effect remains uncertain, never reusable.
        # A gate may print its reservation before raising. Preserve that pointer
        # so the worker can release it, without publishing any native diagnostics.
        if not values:
            try:
                values = outputs(capture.getvalue())
            except Refused:
                pass
        ledger.gate_receipt(request_id, phase, values, ok)
    if not ok:
        raise Refused("native-account-gate-refused")


def main(argv=None):
    from .config import load
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", required=True)
    p.add_argument("--request", required=True)
    p.add_argument("--phase", required=True, choices=("reserve", "admit", "renew", "end"))
    args = p.parse_args(argv)
    ledger = None
    try:
        cfg = load(args.config)
        ledger = Ledger(cfg.state_dir / "ops-prechange.sqlite3")
        execute(cfg, ledger, args.request, args.phase)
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
