"""Run the configured merge gate and keep a bounded transcript of its output."""
from __future__ import annotations

import collections
import re
import signal
import subprocess
import threading
from pathlib import Path

from .adapters.base import interrupt_group
from .lane_write_policy import LaneWritePolicy, PolicyNotApplied


MERGE_TAIL_LINES = 40
MERGE_TAIL_CHARS = 6000
MERGE_LINE_CHARS = 2000        # bytes kept of one output line

# the merge gate's last line when it is queued behind a pipeline: the one convention the runner parses
MERGE_QUEUED = re.compile(r"^\s*⏳\s*WAIT\s+pipeline:(?P<target>[\w.\-/]+#[1-9]\d{0,11})(?!\d)")
# the gate's last line when every check passed but the lane's GitLab identity may not merge into the
# target (a protected branch, a Developer author): the merge goes to the card's lead
MERGE_RIGHTS = re.compile(r"^\s*⛔\s*MERGE\s+RIGHTS\s+(?P<target>[\w.\-/]+![1-9]\d{0,11})(?!\d)")


def merge_404(tail: str, iid: str) -> bool:
    """The gate's output says GitLab answered 404 for merge request ``iid`` (glab: ``failed to get
    merge request <iid>: 404 Not Found``; the API path ``merge_requests/<iid>``), anywhere in the tail:
    tool noise may follow the refusal line."""
    pat = re.compile(r"(?i)(?:merge[ _]requests?[/ ]+!?" + re.escape(str(iid)) + r"(?!\d))[^\n]*\b404\b")
    return bool(pat.search(tail or ""))


def _drain_tail(stream, tail: collections.deque[bytes]) -> None:
    """Read ``stream`` to EOF keeping only the last ``tail.maxlen`` non-blank lines, each cut to
    MERGE_LINE_CHARS bytes. Memory is bounded by lines x cap plus one read chunk, however much
    the child prints or however long one line is."""
    cur = bytearray()
    while True:
        chunk = stream.read(65536)
        if not chunk:
            break
        parts = chunk.split(b"\n")
        for n, part in enumerate(parts):
            if len(cur) < MERGE_LINE_CHARS:
                cur += part[:MERGE_LINE_CHARS - len(cur)]
            if n < len(parts) - 1:
                if cur.strip():
                    tail.append(bytes(cur))
                cur.clear()
    if cur.strip():
        tail.append(bytes(cur))


def _clip(tail) -> str:
    """The drained lines as text, the whole bounded by MERGE_TAIL_CHARS."""
    return "\n".join(ln.decode("utf-8", "replace") for ln in tail)[-MERGE_TAIL_CHARS:]


def render_argv(command: tuple[str, ...], target: str, sha: str) -> list[str]:
    project, iid = target.rsplit("!", 1)
    values = {"{target}": target, "{project}": project, "{iid}": iid, "{sha}": sha}
    argv = []
    for part in command:
        for key, value in values.items():
            part = part.replace(key, value)
        argv.append(part)
    return argv


def review_check_argv(command: tuple[str, ...], target: str, sha: str) -> list[str]:
    """Only call a gate whose argv supports a side-effect-free check of this exact HEAD."""
    argv = render_argv(command, target, sha)
    project, iid = target.rsplit("!", 1)
    if (not argv or Path(argv[0]).name != "glab-merge"
            or argv[1:5] != [iid, project, "--expected-sha", sha]
            or set(argv[5:]) - {"--gate", "--use-lead-accept", "--no-label", "--no-squash"}):
        return []
    return [*argv, "--check-only"]


def review_check_refusal(result: tuple[int, str]) -> str:
    """The check-only gate returns 3 for queued CI, job play/retry or target sync."""
    rc, tail = result
    if rc in (0, 3):
        return ""
    # A terminal CI failure reported here is downstream of review admission.
    # Let the normal gate recheck it and hand the author its result.
    lines = tail.splitlines()
    if rc == 1 and lines and lines[-1].startswith("ОТКАЗ: CI-гейт держит: "):
        return ""
    refusal = next((line for line in reversed(lines) if line.startswith("ОТКАЗ: ")), "")
    return refusal[:400] or f"read-only merge gate check failed (exit {rc})"


def run(argv: list[str], env: dict[str, str], *, cwd: Path | None, timeout_minutes: float,
        write_policy: LaneWritePolicy | None) -> tuple[int, str]:
    """(exit code, last lines of stdout+stderr in order); -1 = could not run or timed out.
    No shell, no stdin, own process group killed whole on timeout."""
    try:
        opts = dict(stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    bufsize=0, env=env, cwd=cwd, start_new_session=True)
        if write_policy is None:
            proc = subprocess.Popen(argv, **opts)
        else:
            proc = write_policy.spawn(argv, **opts)
    except PolicyNotApplied:
        return -1, "merge command refused: lane write policy did not apply"
    except (OSError, ValueError) as e:
        return -1, f"could not run the merge command: {type(e).__name__}: {getattr(e, 'strerror', '') or e}"[:300]
    tail: collections.deque[bytes] = collections.deque(maxlen=MERGE_TAIL_LINES)
    reader = threading.Thread(target=_drain_tail, args=(proc.stdout, tail), daemon=True,
                              name="merge-output")
    reader.start()
    try:
        proc.wait(timeout=timeout_minutes * 60)
    except subprocess.TimeoutExpired:
        interrupt_group(proc.pid, signal.SIGKILL)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        reader.join(5)
        if not reader.is_alive():
            proc.stdout.close()
        return -1, _clip(tail) + f"\n[the merge command was killed after {timeout_minutes:g} min]"
    reader.join(5)             # a descendant that left the group may hold the pipe: take what we have
    if not reader.is_alive():
        proc.stdout.close()
    return proc.returncode, _clip(tail)
