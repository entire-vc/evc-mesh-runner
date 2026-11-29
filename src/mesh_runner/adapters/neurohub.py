"""Headless bridge for native DeepSeek, Qwen and Grok CLI processes.

The bridge reads the prompt on stdin and writes one session record, complete assistant
messages, per-request usage receipts, and one terminal result to stdout as JSONL.
Only the runtime bridge, never an assistant message or a tool's output, writes those
records. The bridge maps the Runner's session id to the exact native id on resume.
"""
from __future__ import annotations

import math
import re
from pathlib import Path

from .base import Adapter, TurnResult, read_events

PROVIDERS = {"deepseek": "deepseek", "qwen": "alibaba", "grok": "xai"}
PROFILE_REFS = tuple(f"{harness}/neurohub/api" for harness in PROVIDERS)
ACCOUNT_VAR = "MESH_RUNNER_NEUROHUB_ACCOUNT"
PILOT_VAR = "MESH_RUNNER_NEUROHUB_PILOT"
ROUTE_GENERATION_VAR = "MESH_RUNNER_NEUROHUB_ROUTE_GENERATION"
_RETRY_MAX_SECONDS = 86400
STATUSES = ("ok", "auth", "rate_limit", "quota", "unavailable", "error", "session_missing", "delivery_unknown")
_USAGE = ("input_tokens", "output_tokens", "cached_input_tokens", "reasoning_output_tokens")
_SESSION_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_MODEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/\[\]-]{0,99}")
_REQUEST_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}")
_ERRORS = {
    "auth": "NeuroHub authentication failed",
    "rate_limit": "NeuroHub rate limit",
    "quota": "NeuroHub quota exhausted",
    "unavailable": "NeuroHub temporarily unavailable",
    "error": "NeuroHub native CLI failed",
    "session_missing": "NeuroHub native session not found",
    "delivery_unknown": "NeuroHub delivery could not be confirmed",
}


def account_ref(harness: str, env: dict[str, str]) -> str:
    """A trusted routing marker for this harness's metered NeuroHub profile."""
    if harness in PROVIDERS and env.get(ACCOUNT_VAR) == f"{harness}/neurohub":
        return env[ACCOUNT_VAR]
    return ""


def route_generation(env: dict[str, str]) -> str:
    """Preserve the exact nonsecret route generation selected by the account hook."""
    value = env.get(ROUTE_GENERATION_VAR, "")
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,16}(?:\.[0-9]{1,16})?", value) and float(value) > 0:
        return value
    return ""


def _counter(value):
    return value if type(value) is int and 0 <= value < 2**53 else None


def _cost(value) -> float | None:
    if type(value) in (float, int) and 0 <= value <= 100000 and math.isfinite(value):
        return float(value)
    return None


def _call(event: dict) -> tuple[dict, float | None]:
    raw = event.get("usage")
    usage = {key: _counter(raw.get(key)) for key in _USAGE} if isinstance(raw, dict) else {}
    for total, part in (("input_tokens", "cached_input_tokens"), ("output_tokens", "reasoning_output_tokens")):
        if usage.get(part) is not None and (usage.get(total) is None or usage[part] > usage[total]):
            usage[part] = None
    return usage, _cost(event.get("cost_usd"))


class NeuroHubAdapter(Adapter):
    def __init__(self, harness: str, binary: str, extra_args: list[str] | None = None):
        super().__init__(binary, extra_args)
        self.name = harness

    @property
    def session_id_known_upfront(self) -> bool:
        return True

    def start_argv(self, session_id: str, cwd: Path, add_dirs: list[Path]) -> list[str]:
        return self._argv("--session-id", session_id, add_dirs)

    def resume_argv(self, session_id: str, cwd: Path, add_dirs: list[Path]) -> list[str]:
        return self._argv("--resume", session_id, add_dirs)

    def _argv(self, flag: str, session_id: str, add_dirs: list[Path]) -> list[str]:
        if not _SESSION_ID.fullmatch(session_id):
            raise ValueError("expected a Runner session id")
        argv = [self.binary, *self.extra_args, flag, session_id]
        for directory in add_dirs:
            argv.extend(("--add-dir", str(directory)))
        return argv

    def with_model(self, argv: list[str], model: str) -> list[str]:
        args = iter(argv[1:])
        retained = [argv[0]]
        for arg in args:
            if arg == "--model":
                next(args, None)
            elif not arg.startswith("--model="):
                retained.append(arg)
        return [*retained, "--model", model]

    def with_read_only(self, argv: list[str]) -> list[str]:
        return [*argv, "--read-only"]

    def stream_opened(self, events: list[dict]) -> bool:
        return any(e.get("type") in ("session", "model_call", "assistant", "tool") for e in events)

    def parse(self, log_path: Path) -> TurnResult:
        events = read_events(log_path)
        result = TurnResult(cost_is_turn=True)
        receipts = {}
        valid_usage = True
        terminal = None
        invalid = False
        for event in events:
            event_type = event.get("type")
            if self.stream_opened([event]) and (terminal is not None
                                               or not result.session_id and event_type != "session"):
                invalid = True
            if event_type == "session":
                sid = event.get("session_id")
                if result.session_id or not isinstance(sid, str) or not _SESSION_ID.fullmatch(sid):
                    invalid = True
                else:
                    result.session_id = sid
            elif event_type == "assistant" and isinstance(event.get("text"), str):
                result.final_text = event["text"]
            elif event_type == "model_call":
                model = event.get("model")
                request_id = event.get("request_id")
                if not isinstance(request_id, str) or not _REQUEST_ID.fullmatch(request_id):
                    valid_usage = False
                    continue
                call = (model, *_call(event))
                if request_id in receipts:
                    if receipts[request_id] != call:
                        valid_usage = False
                    continue
                receipts[request_id] = call
                if isinstance(model, str) and _MODEL.fullmatch(model):
                    result.model = model
            elif event_type == "result":
                status = event.get("status")
                invalid |= terminal is not None or status not in STATUSES
                terminal = event
        if receipts and valid_usage:
            calls = tuple(receipts.values())
            for key in _USAGE:
                values = [usage.get(key) for _, usage, _ in calls]
                if all(value is not None for value in values):
                    result.usage[key] = sum(values)
            costs = [cost for _, _, cost in calls]
            if all(cost is not None for cost in costs):
                result.cost_usd = math.fsum(costs)
            result.peak_context = max(usage.get("input_tokens") or 0 for _, usage, _ in calls)
        if not valid_usage:
            result.model = ""
        if invalid or terminal is None or (terminal["status"] == "session_missing" and result.session_id):
            # On an interrupted or ambiguous stream the usage receipts so far still count.
            # There is no terminal that can acknowledge the prompt.
            return result
        status = terminal["status"]
        result.provider_status = status
        result.finished = True
        if status != "ok":
            result.is_error = True
            result.error = _ERRORS[status]
            result.auth_failed = status == "auth"
            result.auth_only = result.auth_failed and not self.stream_opened(events)
            result.rate_limit_rejected = status == "quota"
            retry_after = _counter(terminal.get("retry_after_seconds"))
            if retry_after is not None:
                result.retry_after_seconds = min(retry_after, _RETRY_MAX_SECONDS)
        return result
