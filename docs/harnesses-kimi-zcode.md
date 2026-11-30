# Kimi and ZCode harnesses

Two harnesses besides `claude` and `codex`. Both run headless (their print modes) whatever the
launch mode: `interactive.wrap` leaves an adapter without `interactive_argv` headless, and neither
provider bills its print mode differently from its terminal program.

| | `kimi` | `zcode` |
|---|---|---|
| program | Kimi Code CLI, npm `@moonshot-ai/kimi-code` (the Python `kimi-cli` is archived) | ZCode agent CLI (`zai-org/ZCode`, `apps/zcode-cli`) |
| turn | `kimi --output-format stream-json [--add-dir D] [--session=<id>] --prompt=<prompt>` | `zcode --output-format stream-json --mode yolo --cwd <cwd> [--resume <sess_…>] --prompt=<prompt>` |
| prompt | read from stdin by `/bin/sh`, passed as one argument (no stdin mode) | same |
| session id | `session.resume_hint` line written after the turn | `sessionId` on every event |
| end of turn | the resume hint (success) or `error: failed to run prompt: …` on stderr, exit 1 | `result` line (success) or `turn.failed` + `Error: …` on stderr, exit 1 |
| data home | `KIMI_CODE_HOME` (config, sessions, OAuth credentials) | `ZCODE_DATA_BASE_DIR` (provider data); CLI config, sessions and logs stay under `~/.zcode/cli` |
| instructions | `AGENTS.md` (no `@` imports; trusted workspace only) | `~/.zcode/AGENTS.md`, then the project `AGENTS.md` |
| MCP | project `.mcp.json` / `.kimi-code/mcp.json` (trusted workspace only; print mode has no trust prompt, so the routed env sets `KIMI_CODE_TRUST_WORKSPACE=1`), user `$KIMI_CODE_HOME/mcp.json` | user `~/.zcode/cli/config.json` (`mcp.servers`); project servers need an interactive trust review |
| read-only turn | packaged agent allowlist, restored from the session on resume (see below) | `--disallowed-tools` removes write and command tools |
| worktrees | `--add-dir` | no flag; yolo does not confine paths, worktrees are reached by path |

## Configuration

```toml
[[agents]]
name = "lane"
harness = "claude"

  [agents.alt.kimi]
  binary = "/path/to/kimi"
  args = ["--model", "<alias>"]

  [agents.alt.zcode]
  binary = "/path/to/wrapper"      # supplies the provider config (API key) for the CLI
```

The routing command selects the harness as for Codex (`MESH_RUNNER_HARNESS`); the environment it
returns carries the harness's home (`KIMI_CODE_HOME`, `ZCODE_DATA_BASE_DIR`).

## Errors the runner acts on

- Provider limit: Kimi `provider.rate_limit` or a quota message; Z.ai business codes 1302–1305,
  1308 (5-hour window), 1310 (weekly or monthly). The adapter names them so the turn error matches
  the runner's quota hint and `on_limit_command` runs.
- Unknown session: `Session "<id>" not found` / `Session not found: <id>` match the missing-session
  hint; the task starts a new session once.
- A rejected login or key sets `auth_failed`; the runner's authentication hold covers `claude` and
  `codex` only, so for these harnesses it is an ordinary turn error.

## Read-only metadata turns

A decision request that must run without write tools calls `read_only_argv` with the final routed
environment. For Kimi Code CLI 2.6.1, a fresh start adds `--agent-file` pointing to the installed
`adapters/kimi_metadata_read_only.md` package resource. Its `${base_prompt}` preserves the effective
system and workspace instructions. Its explicit allowlist exposes `Read`, `Grep`, `Glob`, and Mesh
read, answer, comment and turn-outcome tools under the `evc-mesh` and `evc_mesh` server names. Other
MCP operations and future tools are excluded by default. `Bash`, `Write`, `Edit`, `Agent`
and `AgentSwarm` are also denied explicitly. `select_tools` is allowed so that deferred Mesh tools
can be loaded with `mcp.default_deferred=true`; selection remains scoped to the same allowlist and
cannot restore removed tools. Local subagent execution and Mesh `hand_off` work transfer are unavailable.
Mesh `ask_agent` and `ask_human` remain available for questions and decisions under the Mesh
contract; they do not grant local executor tools. The native tool policy rejects disallowed calls
before tool execution.

Kimi forbids `--agent-file` on `--session`/`--continue`: it restores the session's bound agent instead.
Before a metadata resume, the adapter reads the unique main-agent journal in the **same routed
Kimi home** and replays its `profile.bind`, `config.update`, and active-tool changes. It requires
the restricted profile, a nonempty subset of the packaged allowlist, and every explicit deny rule.
Missing, malformed, ambiguous or unrestricted session evidence holds the turn before spawning the
CLI. This check survives a Runner restart and never edits an account, its home or its config.
Conflicting configured agent/session selectors, including clustered short flags, also hold the
turn. Ordinary Kimi turns keep their existing argv and tool policy.

The native CLI contract smoke uses an isolated fixture home, a loopback provider, and a local Mesh
MCP stand-in; it needs no provider credentials. It exercises real fresh and resumed CLI processes,
`select_tools` followed by successful deferred Mesh read/answer/question calls, rejected
selection and execution of command/write/subagent/work-handoff tools,
and an ordinary session that can perform those same local writes and reach the local handoff
stand-in as positive controls:

```sh
KIMI_TEST_BINARY=/path/to/kimi PYTHONPATH=src:tests python3 -m unittest test_kimi_native_read_only
```

For a live read-only check, also set `KIMI_TEST_MESH_CONFIG` to the current caller's MCP config
and `KIMI_TEST_TASK_ID` to a readable task. This opt-in case reads only the `evc-mesh` server entry
and exercises fresh and resumed `select_tools` → `get_task`; it never calls a mutating MCP tool.
`KIMI_TEST_TRACE_DIR` optionally retains native JSONL and provider request traces for either case.

See the official [command reference](https://www.kimi.com/code/docs/en/kimi-code-cli/reference/kimi-command.html)
and [custom agent reference](https://www.kimi.com/code/docs/en/kimi-code-cli/customization/agents.html).
