"""Bind headless native input acceptance to one durable launch intent.

Acceptance is delivery evidence, never a successful task outcome. Missing evidence
cannot prove non-delivery: CLI hooks can be disabled, time out or fail open.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import shlex
import stat
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mesh_runner import interactive
from mesh_runner.adapters import registry as adapters_registry


def receipt_key(key: str, token: str) -> str:
    return key + "." + token + ".native-accepted"


def claude_argv(argv: list[str], directory: Path, key: str, intent: dict, *, precreated=False) -> list[str]:
    hook = [sys.executable, str(Path(__file__).resolve()),
            str(directory), key, intent['token'], intent['sha256'], intent['session_id']]
    if precreated:
        hook.append('--precreated')
    settings_key = key + "." + intent['token'] + ".native-hooks"
    interactive.write_delivery(directory, settings_key, {"hooks": {"UserPromptSubmit": [
        {"hooks": [{"type": "command", "command": shlex.join(hook)}]}]}})
    return [*argv, "--settings", str(interactive.delivery_path(directory, settings_key))]


def prepare_receipt(directory: Path, key: str, token: str) -> Path:
    """Create the only per-intent data file the confined hook may write."""
    path = interactive.delivery_path(directory, receipt_key(key, token))
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    os.close(fd)
    parent = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        interactive._full_fsync(parent)
    finally:
        os.close(parent)
    return path


def _write_precreated(path: Path, record: dict) -> None:
    fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'r+b') as out:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_uid != os.geteuid() or info.st_mode & 0o077):
            raise ValueError('invalid native acceptance receipt file')
        fcntl.flock(fd, fcntl.LOCK_EX)
        data = json.dumps(record).encode()
        previous = out.read(len(data) + 1)
        if previous == data:
            interactive._full_fsync(fd)
            return
        if previous:
            raise ValueError('native acceptance receipt already has different data')
        out.seek(0)
        out.write(data)
        out.flush()
        interactive._full_fsync(fd)


def accepted(directory: Path, key: str, intent: dict) -> bool:
    try:
        record = interactive.read_delivery(directory, receipt_key(key, intent['token']))
    except (OSError, ValueError):
        return False
    return record == {"version": 1, "token": intent['token'], "sha256": intent['sha256'],
                      "session_id": intent['session_id'], "hook_event_name": "UserPromptSubmit"}


def stream_verdict(harness: str, events: list[dict], session_id: str, finished: bool,
                   accepted: bool) -> tuple[str, str]:
    mismatch = "headless-native-terminal-mismatch", ""
    mode = adapters_registry.headless_acceptance_mode(harness)
    if mode == "claude":
        # A background task can add its own result before or after this turn.
        # Every terminal in this process must belong to the same session.
        terminals = [event for event in events if event.get("type") == "result"]
        if any(event.get("session_id") != session_id for event in terminals):
            return mismatch
        if not terminals and not accepted:
            return mismatch
    elif mode == "print":
        # Print modes acknowledge delivery with a finished, session-bound stream.
        if not finished:
            return mismatch
    else:
        sessions = [event.get("thread_id") for event in events if event.get("type") == "thread.started"]
        terminals = [event for event in events if event.get("type") in ("turn.completed", "turn.failed")]
        if sessions != [session_id] or len(terminals) > 1 or (not terminals and not accepted):
            return mismatch
    return "completed", "headless.native-accepted" if accepted and not finished else "headless.bound-terminal"


def main(argv: list[str]) -> int:
    try:
        directory, key, token, digest, sid = Path(argv[1]), argv[2], argv[3], argv[4], argv[5]
        event = json.load(sys.stdin)
        journal = interactive.read_delivery(directory, key)
        if (journal.get('token') != token or journal.get('sha256') != digest
                or event.get('hook_event_name') != 'UserPromptSubmit'
                or not sid or event.get('session_id') != sid
                or not isinstance(event.get('prompt'), str)
                or hashlib.sha256(event['prompt'].encode()).hexdigest() != digest):
            return 2                     # native UserPromptSubmit rejects this input
        record = {"version": 1, "token": token, "sha256": digest, "session_id": sid,
                  "hook_event_name": "UserPromptSubmit"}
        if argv[6:] == ['--precreated']:
            _write_precreated(interactive.delivery_path(directory, receipt_key(key, token)), record)
        elif len(argv) == 6:
            interactive.write_delivery(directory, receipt_key(key, token), record)
        else:
            return 2
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        return 2                         # no durable receipt, no hook authorization
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
