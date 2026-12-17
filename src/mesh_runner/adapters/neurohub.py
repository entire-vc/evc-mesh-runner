"""Headless bridge for native NeuroHub and Pi CLI processes.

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
from .neurohub_receipt import ReceiptError, decode_event, validate_meter_event

PROVIDERS = {"deepseek": "deepseek", "qwen": "alibaba", "grok": "xai"}
KIMI_ACCOUNT = "neurohub/kimi"
PI_ACCOUNTS = {
    "neurohub/claude": "anthropic",
    "neurohub/gemini": "google",
    KIMI_ACCOUNT: "moonshot",
}
HARNESSES = (*PROVIDERS, "pi")
WORK_HARNESSES = ("qwen", "deepseek", "pi")
PROFILE_REFS = (*(f"{harness}/neurohub/api" for harness in PROVIDERS), *(f"{acct}/api" for acct in PI_ACCOUNTS))
ACCOUNT_VAR = "MESH_RUNNER_NEUROHUB_ACCOUNT"
PILOT_VAR = "MESH_RUNNER_NEUROHUB_PILOT"
TEXT_RULE_VAR = "MESH_RUNNER_NEUROHUB_TEXT_RULE"
TEXT_ELIGIBLE_VAR = "MESH_RUNNER_NEUROHUB_TEXT_ELIGIBLE"
TEXT_LABEL = "runner:text-only"
ROUTE_GENERATION_VAR = "MESH_RUNNER_NEUROHUB_ROUTE_GENERATION"
PAYMENT_CONTEXT_VAR = "MESH_RUNNER_NEUROHUB_PAYMENT_CONTEXT"
WORK_VAR = "MESH_RUNNER_NEUROHUB_WORK"
WORK_ELIGIBLE_VAR = "MESH_RUNNER_NEUROHUB_WORK_ELIGIBLE"
ROLE_CONTEXT_VAR = "MESH_RUNNER_NEUROHUB_ROLE_CONTEXT"
SCOPE_VAR = "MESH_RUNNER_NEUROHUB_SCOPE"
TURN_VAR = "MESH_RUNNER_NEUROHUB_TURN"
_RETRY_MAX_SECONDS = 86400
STATUSES = ("ok", "auth", "rate_limit", "quota", "unavailable", "error", "session_missing", "delivery_unknown")
_USAGE = ("input_tokens", "output_tokens", "cached_input_tokens", "reasoning_output_tokens")
_NATIVE_USAGE = ("cache_read_input_tokens", "cache_creation_input_tokens")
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
    acct = env.get(ACCOUNT_VAR, "")
    if harness in PROVIDERS and acct == f"{harness}/neurohub":
        return acct
    if harness == "pi" and acct in PI_ACCOUNTS:
        return acct
    return ""


def account_provider(harness: str, account: str = "") -> str:
    """Upstream developer provider for a verified NeuroHub account route."""
    if harness in PROVIDERS:
        return PROVIDERS[harness]
    if harness == "pi":
        return PI_ACCOUNTS.get(account, "")
    return ""


def route_generation(env: dict[str, str]) -> str:
    """Preserve the exact nonsecret route generation selected by the account hook."""
    value = env.get(ROUTE_GENERATION_VAR, "")
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,16}(?:\.[0-9]{1,16})?", value) and float(value) > 0:
        return value
    return ""


def payment_context(task: dict, links: list) -> dict:
    """Nonsecret scope snapshot, re-read by the start gate before each payment."""
    labels = task.get('labels')
    if (not isinstance(task.get('id'), str) or not task['id']
            or not isinstance(task.get('project_id'), str) or not task['project_id']
            or not isinstance(labels, list) or any(not isinstance(x, str) for x in labels)
            or not isinstance(links, list)):
        raise ValueError('neurohub_payment_context_invalid')
    vcs = []
    for link in links:
        if not isinstance(link, dict):
            raise ValueError('neurohub_payment_context_invalid')
        kind = link.get('link_type', link.get('type'))
        if (not isinstance(kind, str) or not kind
                or not isinstance(link.get('url'), str) or not link['url']
                or 'type' in link and link['type'] != kind):
            raise ValueError('neurohub_payment_context_invalid')
        vcs.append({'type': kind, 'url': link['url']})
    return {'version': 1, 'task_id': task['id'], 'project_id': task['project_id'],
            'labels': sorted(set(labels)), 'vcs': sorted(vcs, key=lambda x: (x['type'], x['url'])),
            'repo_intent': task.get('repo_intent'), 'repository_intent': task.get('repository_intent')}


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


_INVALID_ARGUMENT_BANNER = re.compile(r"^\s*(?:⚠\ufe0f?\s*)?INVALID_ARGUMENT \(code 400\):")


def no_provider_answer(result: TurnResult) -> bool:
    """The bridge can mark a provider error banner as a successful turn."""
    return (bool(_INVALID_ARGUMENT_BANNER.match(result.final_text))
            or (result.usage.get("input_tokens") == result.usage.get("output_tokens") == 0
                and not any(result.usage.values())))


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

    def start_config_argv(self) -> list[str]:
        return [self.binary, *self.extra_args]

    def _argv(self, flag: str, session_id: str, add_dirs: list[Path]) -> list[str]:
        if not _SESSION_ID.fullmatch(session_id):
            raise ValueError("expected a Runner session id")
        return [*self.start_config_argv(), flag, session_id,
                *[arg for path in add_dirs for arg in ("--add-dir", str(path))]]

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

    def with_runner_env(self, argv: list[str], env: dict) -> list[str]:
        if '--add-dir' in argv and (env.get(WORK_VAR) != '1'
                                    or not env.get(SCOPE_VAR) or not env.get(ROLE_CONTEXT_VAR)):
            raise ValueError('NeuroHub native CLI requires empty repository scope without a working grant')
        return argv

    def stream_opened(self, events: list[dict]) -> bool:
        return any(e.get("type") in ("session", "model_call", "assistant", "tool") for e in events)

    def parse(self, log_path: Path) -> TurnResult:
        events = read_events(log_path, decoder=lambda raw: decode_event(raw, maximum=None))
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
                raw = event.get("usage")
                native = ("usage_receipt" in event or "meter" in event or isinstance(raw, dict)
                          and any(key in raw for key in ("cache_read_tokens", "cache_creation_tokens")))
                if native:
                    try:
                        verified = validate_meter_event(event)
                    except ReceiptError:
                        invalid = True
                        continue
                    if request_id in receipts:
                        if result.usage_receipts.get(request_id) != verified:
                            invalid = True
                        continue
                    usage = verified["usage"]
                    # Mesh's Anthropic-style buckets keep fresh input apart from both cache parts.
                    usage = dict(input_tokens=usage["input_tokens"] - usage["cache_read_tokens"]
                                 - usage["cache_creation_tokens"], output_tokens=usage["output_tokens"],
                                 cache_read_input_tokens=usage["cache_read_tokens"],
                                 cache_creation_input_tokens=usage["cache_creation_tokens"])
                    result.usage_receipts[request_id] = verified
                    call = (model, usage, None)
                else:
                    if not isinstance(request_id, str) or not _REQUEST_ID.fullmatch(request_id):
                        valid_usage = False
                        continue
                    if request_id in result.usage_receipts:
                        invalid = True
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
            if result.usage_receipts:
                legacy = [call for request, call in receipts.items() if request not in result.usage_receipts]
                for key in (*_USAGE, *_NATIVE_USAGE):
                    values = [usage.get(key) for _, usage, _ in legacy]
                    if values and all(value is not None for value in values):
                        result.unreceipted_usage[key] = sum(values)
            for key in (*_USAGE, *_NATIVE_USAGE):
                values = [usage.get(key) for _, usage, _ in calls]
                if all(value is not None for value in values):
                    result.usage[key] = sum(values)
            costs = [cost for _, _, cost in calls]
            if all(cost is not None for cost in costs):
                result.cost_usd = math.fsum(costs)
            result.peak_context = max((usage.get("input_tokens") or 0)
                                     + sum(usage.get(k) or 0 for k in _NATIVE_USAGE)
                                     for _, usage, _ in calls)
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
