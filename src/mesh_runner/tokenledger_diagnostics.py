"""TokenLedger diagnostics v1. Transcript content stays inside the local detectors."""
from __future__ import annotations

import json
import re
import shlex
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from .adapters.base import iter_events

_READ = {"read", "read_file", "readfile", "view", "view_file", "viewfile", "cat", "readmediafile",
         "notebookread", "open_file"}
_EDIT = {"edit", "write", "multiedit", "notebookedit", "str_replace", "strreplacefile", "str_replace_editor",
         "writefile", "write_file", "apply_patch", "create_file", "replace", "edit_file", "replace_in_file", "patch"}
_VERIFY = re.compile(
    r"\b(?:pytest|py\.test|unittest|vitest|jest|playwright|ruff|eslint|tsc|mypy|pyright|golangci-lint|"
    r"flake8|shellcheck|run-tests|check_examples|curl|wget|go (?:test|vet)|cargo (?:test|check|clippy)|"
    r"make (?:test|check|lint)|(?:npm|pnpm|yarn|bun)(?: run)? (?:test|lint|check|typecheck|build|e2e)|"
    r"glab (?:ci|mr view|api)|gh (?:pr checks|run view|api))\b"
)
_FRICTION = {"checkout_lost", "no_outcome", "harness_switch", "limit_switch", "checkout_refused",
             "wake_read_failed", "prompt_delivery_unknown"}
_REASONS = (
    (r"start cap|^start_cap", "start_cap"), (r"turn cap|turn budget", "turn_cap"),
    (r"compaction cap", "compaction_cap"), (r"no outcome|without a readable outcome", "no_outcome"),
    (r"^gave up", "gave_up"), (r"checkout lost", "checkout_lost"), (r"checkout refused", "checkout_refused"),
    (r"capacity|pool_exhausted|identity_cap|slot table full|overflow", "capacity"),
    (r"authentication held|auth", "auth_held"), (r"checkpoint", "checkpoint"),
    (r"preflight", "preflight_refused"), (r"admin dir|workspace", "workspace_issue"),
    (r"cannot run|unsupported", "harness_unsupported"),
    (r"launch observation refused|no process was started", "launch_failed"),
    (r"invalid recipient", "invalid_recipient"), (r"operator resolution", "operator_resolution"),
    (r"requeued", "requeued"),
)
_NON_FRICTION = {None, "other", "preflight_refused", "invalid_recipient", "operator_resolution", "requeued"}


@dataclass
class Tool:
    group: int
    read: str = ""
    path: str = ""
    edit: str | None = None
    verify: bool = False
    finish: bool = False
    error: bool = False


def _tool(group, name, args):
    name = str(name).lower().replace("-", "_").split("__")[-1]
    if isinstance(args, str):
        try:
            args = json.loads(args)
        except ValueError:
            args = {}
    if not isinstance(args, dict):
        args = {}
    path = next((args[k] for k in ("file_path", "path", "Path", "filePath", "absolute_path",
                                    "target_file", "notebook_path", "filename") if args.get(k)), "")
    if name in _READ and path:
        bounds = [str(args[k]) for k in ("offset", "limit", "start_line", "end_line", "view_range")
                  if k in args]
        return Tool(group, read="#".join([str(path), *bounds]), path=str(path))
    if name in _EDIT:
        return Tool(group, edit=str(path))
    if name == "finish_task" or (name == "move_task" and (args.get("to") or args.get("status")) in ("review", "done")):
        return Tool(group, finish=True)
    cmd = next((args[k] for k in ("command", "cmd", "script", "commandLine", "CommandLine") if args.get(k)), "")
    if isinstance(cmd, list):
        cmd = shlex.join(map(str, cmd))
    cmd = str(cmd)
    if re.match(r"^\s*(?:\S+/)?(?:bash|zsh|sh)\s+-l?c\s", cmd):
        try:
            cmd = shlex.split(cmd)[2]
        except (ValueError, IndexError):
            pass
    if re.match(r"^\s*(?:cat|head|tail|nl|less|bat|sed\s+-n)\s", cmd) and ">" not in cmd:
        words = cmd.split("|", 1)[0].split()
        path = words[-1].strip("'\"")
        key = path if len(words) == 2 else " ".join(words)
        return Tool(group, read=key, path=path)
    return Tool(group, verify=bool(_VERIFY.search(cmd) or re.search(r"playwright|browser|verify|navigate|screenshot", name)))


def _tools(path, harness):
    """Match tool results to the original call. A parallel group counts as at most one failure."""
    calls = {}
    group = 0
    pending = {}
    model_step = False
    for event in iter_events(path):
        kind = event.get("type")
        if harness == "codex":
            item = event.get("item") or {}
            action = item.get("type")
            if kind == "item.started" and action in ("command_execution", "file_change", "mcp_tool_call"):
                if not model_step and not pending:
                    group += 1
                pending[item.get("id")] = group
                continue
            if kind != "item.completed":
                continue
            if action in ("agent_message", "reasoning"):
                group += 1
                model_step = True
                continue
            if not model_step and item.get("id") not in pending:
                group += 1
            step = pending.pop(item.get("id"), group)
            if action == "file_change":
                for change in item.get("changes") or [{}]:
                    yield Tool(step, edit=change.get("path") or "", error=item.get("status") == "failed")
                continue
            if action == "command_execution":
                tool = _tool(step, "exec_command", item)
                tool.error = item.get("exit_code") not in (0, None)
            elif action == "mcp_tool_call":
                tool = _tool(step, item.get("tool"), item.get("arguments"))
                tool.error = bool(item.get("error"))
            else:
                continue
            tool.error |= item.get("status") == "failed"
            yield tool
            continue
        if harness == "claude":
            if kind == "assistant":
                group += 1
            for part in (event.get("message") or {}).get("content") or []:
                if not isinstance(part, dict):
                    continue
                if part.get("type") == "tool_use":
                    calls[part.get("id")] = _tool(group, part.get("name"), part.get("input"))
                elif part.get("type") == "tool_result" and part.get("tool_use_id") in calls:
                    calls[part["tool_use_id"]].error = bool(part.get("is_error"))
        elif harness == "kimi":
            if event.get("role") == "assistant":
                group += 1
                for call in event.get("tool_calls") or []:
                    fn = call.get("function") or {}
                    calls[call.get("id")] = _tool(group, fn.get("name"), fn.get("arguments"))
            elif event.get("role") == "tool" and event.get("tool_call_id") in calls:
                calls[event["tool_call_id"]].error = bool(re.match(
                    r"^\s*(?:Command failed|<system>ERROR|ERROR:|Error:|Traceback)", str(event.get("content"))))
        elif harness in ("zcode", "glm") and kind == "tool.updated":
            payload = event.get("payload") or {}
            key = payload.get("toolCallId")
            if payload.get("kind") == "scheduled":
                group += 1
                calls[key] = _tool(group, payload.get("toolName"), payload.get("input"))
            elif payload.get("kind") == "result" and key in calls:
                calls[key].error = (payload.get("result") or {}).get("success") is False
        elif harness == "agy":
            step = event.get("step_update") or {}
            if step.get("step_type") == "agent_response":
                group += 1
            if step.get("step_type") != "tool":
                continue
            key = step.get("step_index")
            if key not in calls or step.get("tool_name"):
                name = step.get("tool_name")
                args = (step.get("tool_info") or {}).get("parameters") or {}
                if name == "call_mcp_tool":
                    name, args = args.get("ToolName"), args.get("Arguments")
                calls[key] = _tool(group, name, args)
            if step.get("state") in ("ERROR", "DONE"):
                calls[key].error = step["state"] == "ERROR"
    yield from calls.values()


def _logs(a):
    if not a.log_path:
        return
    logs = {}
    for path in Path(a.log_path).parent.glob(f"{a.id}.turn*.jsonl"):
        match = re.fullmatch(r".+\.turn(\d+)(?:-retry[0-9a-f]{32})?\.([a-z0-9-]+)\.jsonl", path.name)
        if match:
            turn = int(match[1])
            if turn not in logs or path.stat().st_mtime_ns > logs[turn][0].stat().st_mtime_ns:
                logs[turn] = (path, match[2])
    for turn in sorted(logs):
        yield _tools(*logs[turn])


def _active(events, end):
    start = None
    seconds = 0
    for at, kind, _ in events:
        if kind == "launch" or kind in ("outcome", "no_outcome", "checkout_lost", "typed_outcome"):
            ts = datetime.fromisoformat(at)
            if start is not None:
                seconds += max(0, (ts - start).total_seconds())
            start = ts if kind == "launch" else None
    if start is not None:
        seconds += max(0, (datetime.fromisoformat(end) - start).total_seconds())
    return min(int(seconds), 604800)


def analyze(a, events, usage):
    outcome = {"aborted-notified": "aborted", "archived-unknown": "failed"}.get(a.state, a.state)
    note = a.note.strip().lower()
    code = None
    if outcome != "completed" or re.search(r"cap|requeued|gave up", note):
        code = next((code for pattern, code in _REASONS if re.search(pattern, note)), "other")
    friction = sum(kind in _FRICTION or kind.startswith(("error:", "quarantine:")) for _, kind, _ in events)
    finished = any(kind == "typed_outcome" and detail.startswith("review:") for _, kind, detail in events)
    reads = Counter()
    paths = {}
    count = edits = verifies = peak = streak = peak_streak = 0
    code_edit = failed_verify = False
    for tools in _logs(a):
        last_group = None
        for tool in tools:
            count += 1
            if tool.read:
                paths[tool.read] = tool.path
                reads[tool.read] += 1
                peak = max(peak, reads[tool.read])
            if tool.edit is not None:
                edits += 1
                path = tool.edit.lower().replace("\\", "/")
                code_edit |= not path.endswith(".md") and "scratch" not in path.split("/")[:-1]
                for key, read_path in paths.items():
                    if (not path or read_path == tool.edit
                            or read_path.endswith("/" + tool.edit.lstrip("./"))
                            or tool.edit.endswith("/" + read_path.lstrip("./"))):
                        reads[key] = 0
            finished |= tool.finish
            verifies += tool.verify
            failed_verify |= tool.verify and tool.error
            if tool.error and not tool.verify:
                if tool.group != last_group:
                    streak += 1
                    peak_streak = max(peak_streak, streak)
                last_group = tool.group
            else:
                streak = 0
                last_group = None
    cache = max((u.get("cache_peak") if u.get("cache_peak") is not None else u.get("cache_read") or 0
                 for u in usage.values()), default=0)
    cache = min(cache, 10**12)
    output = sum(u.get("output") or 0 for u in usage.values())
    reasoning = sum(u.get("reasoning") or 0 for u in usage.values())
    ratio = min(reasoning / output, 1e12) if output else 0
    values = dict(reread_thrashing=peak, tool_error_loop=peak_streak, blind_no_verify=verifies,
                  context_bloat=cache, reasoning_overkill=round(ratio, 4), harness_friction=friction)
    flags = dict(reread_thrashing=peak >= 3, tool_error_loop=peak_streak >= 3,
                 blind_no_verify=finished and code_edit and not verifies,
                 context_bloat=cache > 250000 or (cache > 150000 and 1 <= edits <= 2),
                 reasoning_overkill=outcome == "completed" and not failed_verify and ratio > 1,
                 harness_friction=friction > 0 or (outcome != "completed" and code not in _NON_FRICTION))
    return dict(started_at=a.created_at, ended_at=a.updated_at, turns=min(a.turns, 100000),
                tool_calls=min(count, 100000), active_work_sec=_active(events, a.updated_at),
                outcome_state=outcome, abort_reason_code=code, flags=flags, flag_values=values)
