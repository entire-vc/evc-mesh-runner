"""Pure stdlib-only per-harness prompt metadata shared with ``prompt.py`` and ``adapters.registry``."""
from __future__ import annotations

from types import MappingProxyType

# agy only: Gemini sessions paged through monoliths and type declarations with 10-14 reads in a
# row, and every read stays in the context each later call resends (peaks of 300k-500k per call).
AGY_LARGE_FILE_RULE = """
[runner] Reading large files: never page through a `.d.ts` file or any file over 1000 lines with consecutive
read_file calls. Check the size with `wc -l` when unsure, find
the place with a targeted `rg -n '<pattern>' <file>` or `grep -n`, then read only that range
(`sed -n '<from>,<to>p' <file>`, at most 80 lines). Everything you read stays in this session's context and
is sent again with every later call.
"""

KIMI_TURN_RULE = (
    "\n[runner] End every turn by calling exactly one Mesh turn command for this card: "
    "`finish_task`, `wait_for`, `hand_off`, `ask_agent`, `ask_human` or `continue_next`. "
    "Text, `add_comment` and `move_task` do not end the turn.\n"
)

ACP_WORKSPACE = "/tmp/workspace"
ACP_RULES = (
    f"\n[runner] Containerized ACP runs with cwd={ACP_WORKSPACE}. Use this checkout or relative paths "
    "for file and shell tools. Host paths and host instructions are outside the container. "
    "End every turn with exactly one Mesh turn command for this card, even if a tool fails. "
    "After local checks pass and the MR is published, use finish_task result_kind=change to=review "
    "to trigger independent review (Verify: SHIP). Use event waits for review, merge or deploy; "
    "continue_next is for work you can advance immediately.\n"
)

PROMPT_RULES = MappingProxyType({
    "kimi": KIMI_TURN_RULE,
    "agy": AGY_LARGE_FILE_RULE,
    "acp": ACP_RULES,
})

TURN_RULES = MappingProxyType({
    "kimi": KIMI_TURN_RULE,
    "acp": ACP_RULES,
})


def prompt_rules(harness: str) -> str:
    """Return session prompt instructions specific to ``harness`` ('' if none)."""
    return PROMPT_RULES.get(str(harness or ""), "")


def turn_rule(harness: str) -> str:
    """Return wake/replay turn-command reminder specific to ``harness`` ('' if none)."""
    return TURN_RULES.get(str(harness or ""), "")
