"""Runner consumer of the persistent fleet emergency-stop pause token."""

from __future__ import annotations

import argparse
import json
import os
import stat
import time
from contextlib import contextmanager
from fcntl import LOCK_EX, flock
from pathlib import Path

from . import config, interactive, op_pause
from .store import ACTIVE

TOKEN = "fleet-estop"
RECOVERY = "fleet-estop-recovery"


class Engaged(Exception):
    """Stop processing the current tick after handling the emergency token."""


def generation(state_dir: Path) -> int | None:
    """Return the token's timestamp, or 0 for an unreadable active token."""
    path = state_dir / op_pause.DIRNAME / op_pause.ALL / TOKEN
    try:
        token = path.lstat()
    except FileNotFoundError:
        return None
    except OSError:
        return 0
    return token.st_mtime_ns if stat.S_ISREG(token.st_mode) else 0


@contextmanager
def _operator_lock(state_dir: Path):
    with (state_dir / "fleet-estop.lock").open("a") as lock:
        flock(lock, LOCK_EX)
        yield


def _sync(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _durable_pause(state_dir: Path, token: str) -> None:
    path = op_pause.take(state_dir, op_pause.ALL, token)
    if not stat.S_ISREG(path.lstat().st_mode):
        raise OSError("emergency pause token is not a regular file")
    for entry in (path, path.parent, path.parent.parent, state_dir):
        _sync(entry)


def engage(state_dir: Path) -> int:
    with _operator_lock(state_dir):
        _durable_pause(state_dir, TOKEN)
        active = generation(state_dir)
        if not active:
            raise OSError("emergency pause without a readable generation")
        return active


def status(state_dir: Path, agents: set[str]) -> dict:
    marker = generation(state_dir)
    receipt = {
        "marker_ns": marker,
        "expected_agents": sorted(agents),
        "acknowledged_agents": [],
        "status_fresh": False,
        "recovery_hold": (state_dir / op_pause.DIRNAME / op_pause.ALL / RECOVERY).is_file(),
    }
    try:
        snapshot = json.loads((state_dir / "status.json").read_text())
        rows = snapshot["agents"]
        receipt["status_fresh"] = 0 <= time.time() - snapshot["unix"] < 60
        if (marker and receipt["status_fresh"] and len(rows) == len(agents)
                and {row["agent"] for row in rows} == agents):
            receipt["acknowledged_agents"] = sorted(
                row["agent"] for row in rows
                if row.get("paused") is True and row.get("fleet_estop") == {
                    "marker_ns": marker, "acknowledged_ns": marker,
                }
            )
    except (OSError, ValueError, TypeError, KeyError):
        pass
    return receipt


def release(state_dir: Path, expected: int, agents: set[str]) -> bool:
    """Clear an acknowledged emergency while retaining an ordinary pause."""
    with _operator_lock(state_dir):
        receipt = status(state_dir, agents)
        active = receipt["marker_ns"]
        if not active or active != expected or not agents or set(receipt["acknowledged_agents"]) != agents:
            return False
        _durable_pause(state_dir, RECOVERY)
        removed = op_pause.release(state_dir, op_pause.ALL, TOKEN)
        _sync(state_dir / op_pause.DIRNAME / op_pause.ALL)
        return removed


def command(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="mesh-runner fleet-estop")
    parser.add_argument("action", choices=("engage", "status", "release"))
    parser.add_argument("--config", required=True)
    parser.add_argument("--marker-ns", type=int, help="current marker from status, required to release")
    args = parser.parse_args(argv)
    if args.action == "release" and (args.marker_ns is None or args.marker_ns <= 0):
        parser.error("release requires a positive --marker-ns from status")
    if args.action != "release" and args.marker_ns is not None:
        parser.error("--marker-ns is only used for release")

    try:
        cfg = config.load(args.config)
        agents = {agent.name for agent in cfg.agents}
        ok = True
        if args.action == "engage":
            engage(cfg.state_dir)
        elif args.action == "release":
            ok = release(cfg.state_dir, args.marker_ns, agents)
        receipt = status(cfg.state_dir, agents)
    except (OSError, ValueError, config.ConfigError) as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__}))
        return 1
    print(json.dumps({"ok": ok, **receipt}, sort_keys=True))
    return 0 if ok else 1


def checkpoint(lane) -> None:
    """Stop the lane's registered task processes before acknowledging this token."""
    observed = generation(lane.cfg.state_dir)
    if observed is None:
        lane._fleet_estop_ack = None
        return

    lane._fleet_estop_ack = None
    attempts = lane.store.by_state(lane.agent.name, ACTIVE)
    for attempt in attempts:
        if not lane._turn_gone(attempt):
            try:
                lane._coord("life").kill(attempt, grace=0.5)
            except PermissionError:
                # Darwin can report EPERM for a group that just exited. A
                # fresh ownership and liveness check below decides the ACK.
                continue
    stopped = all(lane._turn_gone(attempt) for attempt in attempts)
    # Interactive harness panes are outside the driver's process group. Check
    # warm panes as well as those belonging to the currently registered turns.
    if lane.launch_mode == "interactive" or any(isinstance(
        lane.task_adapter(attempt.harness, attempt.task_id), interactive.InteractiveAdapter
    ) for attempt in attempts):
        stopped = stop_task_panes(lane) and stopped
    if observed and stopped and observed == generation(lane.cfg.state_dir):
        lane._fleet_estop_ack = observed
    raise Engaged


def stop_task_panes(lane) -> bool:
    tmux = lane._tmux
    session = interactive.session_name(lane.agent.name)
    windows = tmux.windows_strict()
    if windows is None:
        return False
    owned = [window for owner, window in windows if owner == session]
    if not owned:
        return True
    for window in owned:
        tmux.kill_window(session, window)
    windows = tmux.windows_strict()
    return windows is not None and all(owner != session for owner, _ in windows)
