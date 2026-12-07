"""Comment parsing and bounded public diagnostics for runner decisions."""
from __future__ import annotations

import hashlib
import re

from . import delivery_recovery


def verdict_line(body: str, m: re.Match) -> tuple[str, str]:
    """(the whole line that carries the verdict of ``m``, that line from the start of the match on).

    A verdict pattern led by ``^\\W*`` in multiline mode starts its match on a blank line above the
    verdict: ``\\W`` takes the newline. A hand-off comment has exactly that shape ("Handed over to X.",
    a blank line, "Verify: SHIP @sha"), and a line taken from the start of the match came out empty: no
    sha, so no runner merge wait on 20 of 49 SHIP verdicts (17.11), and the enumerated-verdict check read
    the blank line instead of the verdict. The line is found from the verdict word itself."""
    groups = m.re.groupindex
    at = m.start("verdict") if "verdict" in groups and m.start("verdict") >= 0 else -1
    if at < 0:
        lead = m.group(0)
        at = m.start() + len(lead) - len(lead.lstrip())
    first = body.rfind("\n", 0, at) + 1
    whole = body[first:].split("\n", 1)[0]
    return whole, body[max(first, m.start()):].split("\n", 1)[0]


QUOTA_HINT = re.compile(
    r"rate.?limit|usage limit|quota|too many requests"
    r"|\b(?:HTTP(?:/\d(?:\.\d)?)?(?:\s+Error)?|API Error|status(?:\s+code)?)\s*[:=]?\s*429\b", re.I)


NEUROHUB_DELIVERY_UNKNOWN = "headless-native-delivery-unknown"


POLICY_REFUSAL_HINT = re.compile(r"flagged for possible cybersecurity risk", re.I)


# Codex says "No saved session found with ID …" when it cannot resume a thread
NO_SESSION_HINT = re.compile(r"no conversation found|no saved session found|session .*not found|thread .*not found", re.I)


def unknown_comment(resolution: str, diagnostic: str, process_gone: bool, taken: bool = False, *,
                    manual_resolution: bool = False) -> str:
    """The card's comment when a turn's prompt delivery cannot be proven: what happened, what it means for the
    card, what happens next. Readable without the code; the technical reason stays on the last line. ``taken``:
    the driver's journal shows the session took this prompt, so "did not confirm" would be false."""
    if resolution == NEUROHUB_DELIVERY_UNKNOWN:
        return ("[runner] The request may have reached NeuroHub. The card is held for delivery evidence "
                "or operator resolution.\nTechnical: MANDATORY DELIVERY PENDING: " + resolution + diagnostic)
    after = (f"If nothing new appears, the runner ends this attempt by itself in {UNKNOWN_QUIET_MINUTES} min and "
             "the card starts again in a fresh session." if process_gone else
             f"Its process still runs; once it ends with nothing new, the attempt ends by itself after "
             f"{UNKNOWN_QUIET_MINUTES} min and the card starts again in a fresh session.")
    if manual_resolution:
        after = "The card waits for native delivery evidence or operator resolution."
    if resolution == delivery_recovery.TAKEN_THEN_FAILED:
        what = ("[runner] The session took the last prompt and worked on it, then failed before its result was "
                "recorded, so this turn's result is unknown. The prompt is not sent again (the session had it), ")
    elif taken:
        what = ("[runner] The session took the last prompt, but the end of the turn could not be read from the "
                "session's own record, so this turn's result is unknown. The prompt is not sent again (the session "
                "had it), ")
    else:
        what = ("[runner] The session did not confirm that it received the last prompt, so this turn's result is "
                "unknown. The prompt is not sent again (it may have reached the session), ")
    return (what + "and the card is held meanwhile; nothing is needed from the card's owner. " + after + "\n"
            "Technical: MANDATORY DELIVERY PENDING: " + resolution + diagnostic + "; operator signalled.")


def quiet_comment(minutes: int) -> str:
    return ("[runner] The held turn is closed: its session process is gone and nothing new arrived for "
            f"{minutes} min, so whether it received the prompt cannot be settled any more. The prompt was not "
            "sent again; the card starts in a fresh session, which reads the card and continues from its state.")


def unsent_scope_comment(minutes: int) -> str:
    return ("[runner] The held turn is closed: its last prompt was never sent, and the lane's workspaces or "
            f"harness changed while it waited, so it was not sent into the new scope. Nothing changed for {minutes} "
            "min; the card starts in a fresh session, which reads the card and continues from its state.")


def own_cut_comment(cut: str) -> str:
    return (f"[runner] The turn was stopped by the Runner ({cut}). The session had taken the prompt, so it is not "
            "sent again; the card starts in a fresh session, which reads the card and continues from its state.")


def public_harness_error(text: str) -> str:
    """A bounded diagnostic for Mesh/prompts; arbitrary provider text stays local.

    Harness errors can quote requests, credentials or URLs. Pattern redaction
    cannot identify an unlabelled secret, so publish only fixed categories and a
    fingerprint which the operator can match against the local turn log.
    """
    if POLICY_REFUSAL_HINT.search(text):
        category = "content policy refusal"
    elif QUOTA_HINT.search(text):
        category = "provider limit or overload"
    elif NO_SESSION_HINT.search(text):
        category = "session not found"
    elif re.search(r"prompt is too long|context (?:window|length)|maximum context", text, re.I):
        category = "context limit"
    elif "Not inside a trusted directory" in text:
        category = "Not inside a trusted directory"
    else:
        category = "harness error"
    fingerprint = hashlib.sha256(text.encode()).hexdigest()[:12]
    return f"{category} [sha256:{fingerprint}; details in local turn log]"


SECRET_SHAPES = re.compile(r"(?i)(bearer\s+\S+|\b(?:sk|ghp|glpat|xox[abp])[-_][\w-]{8,}|://[^/\s:@]+:[^/\s@]+@"
                           r"|\b\w*(?:token|passw(?:or)?d|secret|key|auth|credential)\w*\s*[=:]\s*\S+|\b[A-Za-z0-9+/_-]{32,}\b)")


def startup_error_excerpt(text: str, limit: int = 300) -> str:
    """The first ``limit`` characters of a harness error when no session ever began (bad flag,
    prompt not pasted, window gone). Token-shaped strings are masked; the full text stays local. The
    excerpt is published inside an inline code span: a backtick becomes an apostrophe, so CLI text
    cannot close the span and its Markdown (links, emphasis) stays literal."""
    flat = " ".join(text.split()).replace("`", "'")
    return SECRET_SHAPES.sub("[redacted]", flat)[:limit]


# An ``unknown`` attempt whose turn process group is gone and whose native evidence stayed unchanged this long is
# ended by the runner the way an operator token ends it: nothing new can prove the delivery any more.
UNKNOWN_QUIET_MINUTES = 15


ADDRESS = re.compile(r"^\s*(?:↻\s*NEXT\s*:?\s*|ROUTE\s*:?\s*|❓\s*(?:\*\*)?Blocking\s+)?((?:@[\w\-]+(?:\.[\w\-]+)*[\s,]*)+)",
                     re.I | re.M)


HANDLE = re.compile(r"@([\w\-]+(?:\.[\w\-]+)*)")


def addressed(text: str, slug: str) -> bool:
    """True when a line of ``text`` opens by addressing ``@slug`` (an ask), not when the
    name only appears inside a sentence (a `⏳ WAIT decision:@slug` line does not open
    with an address: the waiter files that request itself)."""
    slug = slug.casefold()
    return any(h.casefold() == slug for run in ADDRESS.findall(text) for h in HANDLE.findall(run))


def mention_request(body: str, slug: str) -> bool:
    """An address alone is a notification. Look for a question or request in its addressed block."""
    blocks = []
    active = False
    for line in body.splitlines():
        if ADDRESS.match(line):
            active = addressed(line, slug)
        if active:
            blocks.append(line)
    text = "\n".join(blocks)
    if not text:
        return False
    # Quoted history is context, never a fresh request to the addressee.
    text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith(">"))
    text = re.sub(r"^\s*(?:@[\w.-]+[,:]?\s*)+", "", text)
    if re.match(r"^(?:merge|deploy|install|restart|review|check)\s+(?:is\s+)?(?:complete|completed|done|finished)\b", text, re.I):
        return False
    return bool("?" in text or re.search(
        r"\b(?:please|could you|can you|need you|пожалуйста|прошу|нужно|нужен|нужна|"
        r"подтверди\w*|проверь\w*|ответь\w*|посмотри\w*|сделай\w*|дай|выдай\w*|"
        r"разреши\w*|установи\w*|перезапусти\w*|выполни\w*|обнови\w*|выложи\w*|"
        r"смёржи\w*|смержи\w*|прими\w*|оставь\w*|закрой\w*|закрыть|влей\w*|выведи\w*|сними\w*|"
        r"верни\w*|исправь\w*|почини\w*|check|confirm|answer|review|deploy|install|restart|grant|merge)\b",
        text, re.I))


GATE_PUBLIC_REASONS = {
    "human": "waits for a human decision",
    "profile": "runtime profile unavailable",
    "capacity": "runtime capacity unavailable",
    "review": "review admission unavailable",
    "writer": "card writer still active",
    "unknown": "held by the start gate",
}


# Older operators print the server's admit refusal as plain text without a typed code:
# "runtime.capacity: server admit hold acquire_refused:pool_exhausted". Only these exact
# capacity refusals are normalised; every other free-text reason keeps its own class.
LEGACY_CAPACITY_REFUSAL = re.compile(
    r"(?:capacity: )?(?:runtime\.capacity: )?server admit hold acquire_refused:pool_(?:exhausted|full)\b")


# The server admits one writer per card: the previous lane still holds the card's reservation.
# Not a capacity shortage and not a hold of the whole lane: only this card waits for the holder.
# The holder note comes from the operator client already sanitized and is re-validated here.
TASK_WRITER_REFUSAL = re.compile(
    r"(?:capacity: )?(?:runtime\.capacity: )?server admit hold acquire_refused:task_writer_active\b"
    r"(?: \[holder=(?P<holder>[A-Za-z0-9][A-Za-z0-9_.-]{0,39})(?: state=(?P<state>[a-z_]{1,16}))?[^\]]*\])?")


def writer_hold(reason: str) -> bool:
    return reason.startswith(GATE_PUBLIC_REASONS["writer"])


def _writer_reason(m: re.Match) -> str:
    who = [f"holder={m['holder']}"] if m["holder"] else []
    if m["state"]:
        who.append(f"state={m['state']}")
    return GATE_PUBLIC_REASONS["writer"] + (f" ({', '.join(who)})" if who else "")


# Holds that a changed pool state or runtime route can make stale. Human, auth and
# ownership holds are never in this set.
CAPACITY_CLASS_REASONS = frozenset({GATE_PUBLIC_REASONS["capacity"], GATE_PUBLIC_REASONS["profile"]})


POOL_HOLD_REF = re.compile(
    r"\b(?:pool_(?:exhausted|transfer|threshold|full)|reserve_refused:pool_full):([A-Za-z0-9][A-Za-z0-9_.:/-]*)")


def pool_hold_ref(text: str, gate: dict | None = None) -> str:
    """Return the specific pool/profile named by a pool-scoped gate refusal, else ''.

    Global refusals (missing controller, generic capacity/profile/host holds, or legacy
    unqualified slot refusals without a reserved profile) return '' so they stay lane-wide.
    """
    lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
    non_kv = [line for line in lines if not re.match(r"[A-Z][A-Z0-9_]{0,40}=", line)]
    for line in non_kv:
        if m := POOL_HOLD_REF.search(line):
            return m.group(1)
    profile = str((gate or {}).get("RES_PROFILE") or "")
    if profile and any(LEGACY_CAPACITY_REFUSAL.match(line) for line in non_kv):
        return profile
    return ""


def _is_capacity_hold_reason(reason: str) -> bool:
    return reason in CAPACITY_CLASS_REASONS or bool(pool_hold_ref(reason))


def _quota_only_gate_refusal(out: str) -> bool:
    """True when the gate refused only because MESH_RUNNER_REQUIRE_ACCOUNT_CAPACITY=1 was
    asked; those holds stay on the quota-requiring attempt instead of pausing the whole lane."""
    low = (out or "").lower()
    return "account capacity" in low or "fresh_capacity_required" in low


def gate_hold_reason(text: str) -> str:
    """Public diagnostic only: never copy values from hook KEY=VALUE output.

    Operators may emit HOLD_REASON_CODE; unknown codes fail closed. Legacy
    fleet reasons containing '=' are classified by their fixed prefix only.
    """
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    codes = [line.split("=", 1)[1].strip() for line in lines
             if line.startswith("HOLD_REASON_CODE=")]
    if codes:
        return (GATE_PUBLIC_REASONS.get(codes[0], GATE_PUBLIC_REASONS["unknown"])
                if len(codes) == 1 else GATE_PUBLIC_REASONS["unknown"])
    for line in lines:
        if re.match(r"[A-Z][A-Z0-9_]{0,40}=", line):
            continue
        writer = TASK_WRITER_REFUSAL.match(line)
        if writer:
            return _writer_reason(writer)
        if "=" not in line:
            if LEGACY_CAPACITY_REFUSAL.match(line):
                return GATE_PUBLIC_REASONS["capacity"]     # same class as the typed refusal
            return line[:200]  # existing operator text contract
        if line.startswith("waits for a human"):
            return GATE_PUBLIC_REASONS["human"]
        if (line.startswith("capacity:")
                or line.startswith("route: reserve_refused:pool_full:")
                or line.startswith("route: reserve_refused:capacity_unknown")):
            return GATE_PUBLIC_REASONS["capacity"]
        qa = re.match(r"(?:route: )?(qa_refused|qa_no_selection|qa_fail_closed|qa_artifact_unresolved):", line)
        if qa:
            # Preserve the finite QA tag used by review_gate_hold_pattern, never
            # profile IDs, trace payloads or arbitrary reason suffixes.
            retryable = re.match(r"(?:route: )?(qa_no_selection:(?:sibling_evidence_unknown|no_available_route|"
                               r"independent_route_temporarily_unavailable))"
                               r"(?:\s|$)", line)
            if retryable:
                return retryable[1]
            return qa[1] + ": review admission unavailable"
        if re.match(r"route: (?:binding_denied|unavailable)(?:\s|$)", line):
            return GATE_PUBLIC_REASONS["profile"]
    return GATE_PUBLIC_REASONS["unknown"]
