"""Private execution bridge for the configured Python account gate.

This process runs the existing gate's entry point, including its maintenance,
pause, transport, routing and account checks. Only the capacity writer identity
is specialized: a local native execution lease is never a Mesh checkout. Server
and paid reservations require a different authority and are not admitted here.
"""
from __future__ import annotations

import argparse
from contextlib import redirect_stdout
import hashlib
import io
import os
from pathlib import Path
import stat
import sys
import types

from .ops_prechange import Ledger, MODE, Refused, actor, available, check, client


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
    if not path.is_absolute() or path.suffix != ".py" or path.resolve() != path:
        raise Refused("unsafe-native-gate")
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid not in {0, os.getuid()} or info.st_mode & 0o022:
        raise Refused("unsafe-native-gate")
    code = path.read_bytes()
    return path, code, hashlib.sha256(code).hexdigest()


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
