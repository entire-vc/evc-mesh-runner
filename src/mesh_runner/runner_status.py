"""Publish the Runner's operator snapshot with its matching configuration receipt."""
from __future__ import annotations

import json
import logging
import os
import sqlite3

from . import auth, config_receipt, config_reload, harness_hold, queue_wait, start_hold
from . import work_slots
from .store import iso

log = logging.getLogger("mesh_runner")


def publish(runner, out: list[dict], stamp: float) -> None:
    try:
        queue_wait.publish(runner.store, runner.cfg.state_dir / "queue-wait-requests.json",
                           runner.cfg.state_dir / "queue-wait-receipts.json")
    except (OSError, ValueError, TypeError, KeyError):
        log.warning("queue WAIT manifest unavailable; demand retained")
    try:
        tmp = runner.cfg.state_dir / "status.json.tmp"
        from .pool_ops import summary
        pool = summary(runner.store, runner.cfg.pool_root)
        if getattr(runner, "answer_desk", None) is not None:
            runner.answer_desk.annotate(out)
        status = {"at": iso(), "unix": stamp, "agents": out, "pool": pool,
                  "waiting_counts": {key: sum(row.get("waiting_counts", {}).get(key, 0) for row in out)
                                     for key in ("hot", "cold", "total")},
                  "outcome_sources": runner.outcome_sources()}
        totals = work_slots.breakdown((), getattr(runner.cfg, "interactive_fast_reserve_sessions", 0))
        for lane in out:
            for kind, counts in lane.get("slots_by_class", {}).items():
                totals[kind]["active"] += counts["active"]
        status["slots_by_class"] = totals
        config_reload.add_status(runner, status)
        try:                # runner-wide, once: holds of the logins some lane uses now
            in_use = set()
            for ar in getattr(runner, "agents", ()):
                # the runner's own connection: ar.store belongs to the lane's thread, ticking now
                in_use |= ar._own_profiles(runner.store)
            status["auth_holds"] = auth.status(runner.store, runner.cfg.config_path or "<runner.toml>",
                                               profiles=in_use)
            status["harness_holds"] = harness_hold.status(runner.store)
            status["start_holds"] = start_hold.status(runner.store)
        except (sqlite3.Error, AttributeError):
            pass
        try:                # bound to this snapshot; a failure never carries a (stale) digest
            guarded = getattr(runner.cfg, "guarded_reload", None)
            if guarded is not None:
                guarded.publish_headless_marker()
            status["receipt"] = config_receipt.build(runner.cfg, stamp)
        except Exception as e:
            log.warning("config receipt: %s", type(e).__name__)
            status["receipt"] = {"schema": config_receipt.SCHEMA, "pid": os.getpid(),
                                 "status_unix": stamp, "error": type(e).__name__}
        supervisor = getattr(runner, "supervisor", None)
        if supervisor is not None and supervisor.services:     # absent while no service runs as a process
            status["services"] = supervisor.snapshot()
        roots = getattr(runner, "roots", None)
        if roots is not None and roots.radar is not None:
            status["roots"] = roots.status()
        if getattr(runner, "checkpoint_bytes", None) is not None:
            status["checkpoints"] = {"bytes": runner.checkpoint_bytes,
                                     "budget_bytes": int(runner.cfg.checkpoint_budget_gb * 1024 ** 3)}
        tmp.write_text(json.dumps(status, ensure_ascii=False, indent=1))
        tmp.replace(runner.cfg.state_dir / "status.json")
    except OSError as e:
        log.warning("status file: %s", e)
