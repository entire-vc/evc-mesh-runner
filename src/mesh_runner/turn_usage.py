"""The turn fields of a spend report (``POST /agents/me/sessions/report``).

With ``[spend_report] turn_fields = true`` the report of a turn carries, beside its tokens and cost:

- ``turn_id``: the turn's report id (``<attempt>:<turn>``), the same on every resend of the report;
- ``started_at``: when the runner launched the turn; ``ended_at``: the last write of the turn's log;
- ``provider``: who served the turn (``anthropic``, ``openai``, ``zai``, ``moonshot``), read from the model
  the harness recorded, else from a harness that talks to one provider only;
- ``account_ref``: the limit-pool account of the turn's login, ``<harness>/<account>``, the name quota
  observations give the account's pools (``claude/ops-team/5h``), so turns and limits join on one key;
- ``billing_mode``: ``api`` for a turn on an API key, ``subscription`` for a turn on a login;
- ``cache_read`` / ``cache_write``: the parts of ``tokens_in`` read from and written to the cache;
  ``cache_write_1h``: the part of ``cache_write`` written with the 1 h lifetime (priced apart).

``tokens_in`` keeps its meaning: the whole input, cache included. A cache figure the harness did not give
is listed in ``unknown`` (``cache_read``, ``cache_write``), never sent as 0. A label or time the runner
cannot establish is left out; Mesh stores it as null. Every value is checked here against what Mesh
accepts: Mesh refuses a whole report over one bad field, and a refused report loses the turn's tokens and
cost with it.

The launch facts (start time, account, billing mode) are recorded when the turn is launched, from the
environment that turn actually ran with, never read later from the lane's current route.
"""
from __future__ import annotations

import datetime as dt
import json
import math
import re
from typing import TYPE_CHECKING

from . import auth
from .adapters import neurohub

if TYPE_CHECKING:
    from .store import Attempt, Store

MAX_TURN_ID = 200
MAX_PROVIDER = 64
BILLING_MODES = ("subscription", "api")
# Same families as Mesh's own derivation from the model name; a GLM model is served by Z.ai.
_MODEL_PROVIDERS = ((re.compile(r"claude|anthropic"), "anthropic"),
                    (re.compile(r"(^|/)(gpt|o[0-9]|codex|chatgpt|openai)"), "openai"),
                    (re.compile(r"kimi|moonshot"), "moonshot"),
                    (re.compile(r"glm|zhipu|z-ai|zai/"), "zai"),
                    (re.compile(r"gemini|google/"), "google"),
                    (re.compile(r"deepseek"), "deepseek"),
                    (re.compile(r"qwen|alibaba/"), "alibaba"),
                    (re.compile(r"grok|xai/"), "xai"))
# Harnesses that talk to one provider only. The Claude harness is not one: its endpoint may serve
# another provider's model, so a Claude turn without a recognisable model has no provider.
_HARNESS_PROVIDERS = {"codex": "openai", "kimi": "moonshot", "zcode": "zai", "agy": "google",
                      **neurohub.PROVIDERS}
# Anthropic API keys are the only API route of the runner (api_mode.py).
API_ROUTE_PROVIDER = "anthropic"
# A file's mtime comes from the kernel's coarse clock, a tick behind the wall clock the launch record
# reads, so a log written within the tick of the launch can look older than it. Up to this lag the turn
# ended when it started; beyond it the two times contradict each other.
CLOCK_SKEW = dt.timedelta(seconds=1)
_API_KEY_VARS = {"claude": ("ANTHROPIC_API_KEY",), "codex": ("OPENAI_API_KEY", "CODEX_API_KEY")}
# A Claude spawn served by another endpoint or cloud: its login directory names no account of the
# turn and the runner does not know how that endpoint bills, so neither is reported.
_CLAUDE_FOREIGN_VARS = ("ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX",
                        "CLAUDE_CODE_USE_FOUNDRY")
_ANTHROPIC_URLS = ("", "https://api.anthropic.com", "https://api.anthropic.com/")


def launch_facts(harness: str, env: dict[str, str], api_account: str = "", aliases: dict | None = None,
                 cwd=None) -> dict:
    """What the launch of a turn says about its spend: ``account_ref`` and ``billing_mode`` when known.

    ``api_account`` is the account of the turn's API route (api_mode), if it runs on one."""
    if api_account:
        out = {"billing_mode": "api", "provider": API_ROUTE_PROVIDER}
        if auth.ACCOUNT_REF.fullmatch(api_account):
            out["account_ref"] = api_account
        return out
    if routed_account := neurohub.account_ref(harness, env):
        return {"billing_mode": "api", "provider": neurohub.account_provider(harness, routed_account),
                "account_ref": routed_account, "route_generation": neurohub.route_generation(env)}
    if harness == "zcode":
        task_profile = (env.get("MESH_RUNNER_TASK_PROFILE") or "").strip()
        if task_profile:
            parts = task_profile.split("/")
            account_ref = "/".join(parts[:2]) if len(parts) >= 2 else ""
            mode = "api" if len(parts) >= 3 and parts[2] == "api" else "subscription"
            out = {"billing_mode": mode, "provider": _HARNESS_PROVIDERS.get("zcode", "zai")}
            if auth.ACCOUNT_REF.fullmatch(account_ref):
                out["account_ref"] = account_ref
            return out
    if harness not in _API_KEY_VARS:
        return {}                               # its own login, which the runner does not read
    if harness == "claude" and ((env.get("ANTHROPIC_BASE_URL") or "").strip() not in _ANTHROPIC_URLS
                                or any(env.get(var) for var in _CLAUDE_FOREIGN_VARS)):
        return {}                               # another endpoint: whose account, billed how, unknown
    if any(env.get(var) for var in _API_KEY_VARS[harness]):
        return {"billing_mode": "api"}          # a key of unknown account
    if harness == "claude" and env.get("CLAUDE_CODE_OAUTH_TOKEN"):
        return {"billing_mode": "subscription"}  # a login token, not the directory's login
    out = {"billing_mode": "subscription"}      # the harness's login directory
    ref = auth.account_ref(harness, env, cwd, aliases)
    if ref:
        out["account_ref"] = ref
    return out


def pi_launch_account(store: Store, attempt: Attempt) -> str:
    """Return the account recorded for this Pi attempt or its carried session."""
    if attempt.harness != "pi":
        return ""
    launch = store.mark(attempt.agent, attempt.task_id, "turn_launch")
    try:
        previous = json.loads(launch[0]) if launch and launch[0] else {}
    except ValueError:
        return ""
    if not isinstance(previous, dict) or previous.get("billing_mode") != "api":
        return ""
    origin = attempt
    previous_id = previous.get("attempt")
    if previous_id != attempt.id:
        # An ownership return can carry this same Pi session into a new attempt.
        if attempt.turns or not attempt.session_id or not isinstance(previous_id, str):
            return ""
        origin = store.get(previous_id)
        if origin is None or (origin.agent, origin.task_id, origin.harness, origin.session_id) != (
                attempt.agent, attempt.task_id, attempt.harness, attempt.session_id):
            return ""
    # A refused spawn can record the next turn before it starts.
    turn = previous.get("turn")
    account = previous.get("account_ref")
    if (type(turn) is not int or turn not in (origin.turns, origin.turns + 1)
            or not isinstance(account, str)):
        return ""
    return neurohub.account_ref("pi", {neurohub.ACCOUNT_VAR: account})


def provider(model: str, harness: str, launch: dict | None = None) -> str:
    """Who served the turn: the API route's provider, else the model's family, else a single-provider
    harness's provider, else "" (unknown)."""
    launched = (launch or {}).get("provider")
    if isinstance(launched, str) and launched:
        return launched
    name = (model or "").strip().lower()
    for pattern, family in _MODEL_PROVIDERS:
        if name and pattern.search(name):
            return family
    return _HARNESS_PROVIDERS.get(harness, "")


_PROVIDER_FAMILIES = {
    "anthropic": "claude",
    "openai": "codex",
    "moonshot": "kimi",
    "zai": "glm",
    "google": "gemini",
    "deepseek": "deepseek",
    "alibaba": "qwen",
    "xai": "grok",
}


def attested_identity(model: str) -> tuple[str, str]:
    """Derive ``(provider, family)`` strictly from an attested model name, never falling back to config."""
    name = (model or "").strip().lower()
    if not name:
        return "", ""
    for pattern, prov in _MODEL_PROVIDERS:
        if pattern.search(name):
            return prov, _PROVIDER_FAMILIES.get(prov, prov)
    return "", ""


def _count(usage: dict, key: str):
    """A token counter: a non-negative integer, else None (missing, null, malformed)."""
    v = usage.get(key) if isinstance(usage, dict) else None
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0 or v != int(v):
        return None
    return int(v)


def cache_fields(usage: dict | None) -> tuple[dict, list[str]]:
    """({cache_read, cache_write[, cache_write_1h]} known, [names unknown]) of a turn's usage.

    Codex usage (``cached_input_tokens``) counts its cache hits inside ``input_tokens`` and has no cache
    write: OpenAI bills every input token that is not a hit as plain input, so the part of the input
    written to the cache at a price of its own is 0. Anthropic-style usage (Claude, Kimi, ZCode) counts
    its cache buckets apart; a bucket the turn did not report is unknown, not 0."""
    u = usage if isinstance(usage, dict) else {}
    if "cached_input_tokens" in u:
        cached, inp = _count(u, "cached_input_tokens"), _count(u, "input_tokens")
        if cached is None or inp is None or cached > inp:
            return {}, ["cache_read", "cache_write"]
        return {"cache_read": cached, "cache_write": 0}, []
    out, unknown = {}, []
    read, written = _count(u, "cache_read_input_tokens"), _count(u, "cache_creation_input_tokens")
    if read is None:
        unknown.append("cache_read")
    else:
        out["cache_read"] = read
    if written is None:
        unknown.append("cache_write")
        return out, unknown
    out["cache_write"] = written
    split = u.get("cache_creation")
    if isinstance(split, dict):
        # the same rule as the list price: the split counts only when its lifetimes add up to the total
        five = _count(split, "ephemeral_5m_input_tokens") if "ephemeral_5m_input_tokens" in split else 0
        hour = _count(split, "ephemeral_1h_input_tokens") if "ephemeral_1h_input_tokens" in split else 0
        if five is not None and hour is not None and five + hour == written:
            out["cache_write_1h"] = hour
    return out, unknown


def ledger_tokens(harness: str, usage: dict) -> dict | None:
    """TokenLedger 1.2 counts each token once. Missing primary counters cannot form a call."""
    inp, out = _count(usage, "input_tokens"), _count(usage, "output_tokens")
    if inp is None or out is None:
        return None
    cache, _ = cache_fields(usage)
    read, created = cache.get("cache_read"), cache.get("cache_write")
    if "cached_input_tokens" in usage:
        if read is None:
            return None
        inp -= read
    if harness == "agy":
        read = read if read is not None else _count(usage, "cache_read_tokens")
        created = 0
    reasoning = _count(usage, "reasoning_output_tokens")
    if harness == "agy":
        reasoning = _count(usage, "thinking_tokens")
    elif harness == "claude":
        reasoning = _count(usage.get("output_tokens_details"), "thinking_tokens")
    elif harness == "acp":
        reasoning = _count(usage, "reasoning_tokens")
    if reasoning is not None:
        out -= reasoning
    hour = cache.get("cache_write_1h")
    split = usage.get("cache_creation")
    five = _count(split, "ephemeral_5m_input_tokens") if hour is not None else None
    tokens = dict(input=inp, output=out, cache_read=read, cache_creation=created, reasoning=reasoning,
                  cache_write_5m=five, cache_write_1h=hour if _count(split, "ephemeral_1h_input_tokens") is not None else None)
    if any(v is not None and not 0 <= v <= 100_000_000 for v in tokens.values()):
        return None
    return tokens


def wall_start(events, turn: int) -> str:
    """Use this turn's launch fence, even if a late ACK repeats `running`."""
    running_at = launch_at = ""
    for at, kind, detail in reversed(events):
        if kind == "state" and detail == "running" and not running_at:
            running_at = at
        if kind not in ("fence_published", "launch"):
            continue
        try:
            event = json.loads(detail)
        except (TypeError, ValueError):
            continue
        if not isinstance(event, dict) or event.get("turn") != turn:
            continue
        if kind == "fence_published":
            return at
        if not launch_at:
            launch_at = at
    return launch_at or running_at


def _time(value) -> dt.datetime | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return dt.datetime.fromtimestamp(value, dt.timezone.utc)
    if isinstance(value, str) and value:
        try:
            t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return t if t.tzinfo else None
    return None


def _rfc3339(t: dt.datetime) -> str:
    return t.astimezone(dt.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def turn_fields(turn_id: str, usage: dict | None, model: str, harness: str, launch: dict | None,
                ended) -> dict:
    """The turn fields of one report, each one Mesh accepts; ``unknown`` lists the cache figures the turn
    has none for. ``launch`` is the turn's launch record ({} when it is not this turn's); ``ended`` is the
    turn log's last write (epoch seconds) or None."""
    launch = launch if isinstance(launch, dict) else {}
    out: dict = {}
    if isinstance(turn_id, str) and 0 < len(turn_id.strip()) <= MAX_TURN_ID:
        out["turn_id"] = turn_id.strip()
    started, ended = _time(launch.get("started_at")), _time(ended)
    if started is not None and ended is not None and ended < started:
        if started - ended <= CLOCK_SKEW:
            ended = started
        else:
            started = ended = None              # no duration is better than a negative one
    if started is not None:
        out["started_at"] = _rfc3339(started)
    if ended is not None:
        out["ended_at"] = _rfc3339(ended)
    p = provider(model, harness, launch)
    if p and len(p) <= MAX_PROVIDER:
        out["provider"] = p
    ref = launch.get("account_ref")
    if isinstance(ref, str) and auth.ACCOUNT_REF.fullmatch(ref):
        out["account_ref"] = ref
    if launch.get("billing_mode") in BILLING_MODES:
        out["billing_mode"] = launch["billing_mode"]
    cache, unknown = cache_fields(usage)
    out.update(cache)
    if unknown:
        out["unknown"] = unknown
    return out
