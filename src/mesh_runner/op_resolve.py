"""Operator resolution of an attempt whose prompt delivery cannot be proven.

An attempt in ``unknown`` keeps its card, checkout and worktrees until native evidence settles the
delivery (see ``Runner._reconcile_interactive_prompt``). When that evidence can never appear (the
provider refused the harness, the session is gone), nothing ends the attempt and the card stands with it.
The operator ends it with one file:

    <state_dir>/resolve.d/<attempt id>        first line: who decided and why

The runner that owns the attempt reads the token on its next pass, ends the attempt the ordinary way
(checkout, gate and worktrees released), records the reason on the attempt and on the card, keeps the
unconsumed intent in a mark and removes the token. The card then starts in a new attempt. A token
also lets the operator resume an ended turn on a paid ``neurohub-result`` wait. A live process group
must end before the token can apply.
"""
from __future__ import annotations

import os
import re
import stat
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

DIRNAME = "resolve.d"
MAX_REASON = 500
_ATTEMPT = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def path(state_dir: Path, attempt_id: str) -> Path:
    if not _ATTEMPT.match(attempt_id or ""):
        raise ValueError(f"invalid attempt id: {attempt_id!r}")
    return Path(state_dir) / DIRNAME / attempt_id


def ensure_instruction(state_dir: Path, attempt_id: str, mesh_url: str, task_id: str, reason: str) -> bool:
    """Publish a durable notice before committing the hold. A blank first line keeps it
    inert for every reader, including older runners. Never replace an operator decision."""
    token = path(state_dir, attempt_id)
    token.parent.mkdir(mode=0o700, exist_ok=True)
    try:
        existing = token.lstat()
    except FileNotFoundError:
        existing = None
    if existing is not None and stat.S_ISREG(existing.st_mode) and existing.st_size:
        return True
    if existing is not None:
        raise OSError("invalid resolution marker")
    url = urlsplit(mesh_url)
    origin = url.netloc.rsplit("@", 1)[-1]
    base = url.path.rstrip("/").removesuffix("/api/v1")
    task_url = f"{url.scheme}://{origin}{base}/t/{task_id}"
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=token.parent, delete=False) as out:
        tmp = Path(out.name)
        try:
            out.write(f"\n{reason}\nTask {task_url}\nAttempt {attempt_id}\n"
                      "Check the native session, card and worktree for delivered work. "
                      "Do not replay the prompt. Leave this file in place for native reconciliation.\n"
                      "If evidence cannot settle delivery, confirm the writer has stopped and preserve "
                      "its work. Only then may the operator replace this file with one line naming "
                      "the decision maker and reason to release the hold.\n")
            out.flush()
            os.fsync(out.fileno())
            try:
                os.link(tmp, token)
            except FileExistsError:
                # Another writer won the race. Preserve its decision.
                existing = token.lstat()
                if not stat.S_ISREG(existing.st_mode) or not existing.st_size:
                    raise
        finally:
            tmp.unlink(missing_ok=True)
    for directory in (token.parent, token.parent.parent):
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return True


def clear_instruction(state_dir: Path, attempt_id: str, reason: str) -> None:
    """Native evidence settled the prompt. Remove only our notice, even if a later
    reconciliation pass changed the stored reason before the acknowledgement."""
    try:
        token = path(state_dir, attempt_id)
        fd = os.open(token, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as fh:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                return
            header = f"\n{reason}\n".encode()
            if fh.read(len(header)) == header and os.path.samestat(info, token.lstat()):
                token.unlink()
    except (OSError, ValueError):
        pass


def read(state_dir: Path, attempt_id: str) -> str | None:
    """The operator's reason, or None when no usable token exists. Only a regular file with a reason is
    a decision: a symlink, a directory, an unreadable or empty file ends nothing."""
    try:
        token = path(state_dir, attempt_id)
        fd = os.open(token, os.O_RDONLY | os.O_NOFOLLOW)
    except (OSError, ValueError):
        return None
    try:
        with os.fdopen(fd, "r", errors="replace") as fh:
            if not os.path.isfile(token):
                return None
            line = fh.readline(MAX_REASON * 4)
    except OSError:
        return None
    reason = " ".join(line.split())[:MAX_REASON]
    return reason or None


def consume(state_dir: Path, attempt_id: str) -> None:
    try:
        path(state_dir, attempt_id).unlink()
    except (OSError, ValueError):
        pass


def pending(state_dir: Path) -> list[str]:
    """Attempt ids with a token, for status: a token that stays listed has not applied."""
    try:
        return sorted(n for n in os.listdir(Path(state_dir) / DIRNAME) if _ATTEMPT.match(n))
    except OSError:
        return []
