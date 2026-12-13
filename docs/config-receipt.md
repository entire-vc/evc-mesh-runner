# Config receipt in status.json

`status.json` (`<state_dir>/status.json`, written atomically every tick) has a `receipt` object:

| field | meaning |
|---|---|
| `pid`, `started_unix` | process that produced the snapshot and its start |
| `release`, `source` | `mesh_runner.__version__` and the directory the running code was imported from |
| `status_unix` | equals the snapshot's `unix`: the receipt belongs to that completed snapshot |
| `cfg_sha256` | sha256 of the stable JSON (sorted keys, compact) of the in-memory `RunnerConfig` |
| `scope` | text of what the digest covers |
| `error` | only on a failure; then `cfg_sha256` is absent |

Scope: every dataclass field of `RunnerConfig` and nested `AgentConfig`/`RepoSpec`/`Policy`, after
`load()` resolved defaults and overrides. Excluded: fields declared `repr=False` (agent keys, tokens,
env containers, basic auth, `source`) and fields whose name looks like a secret. Opaque objects
contribute their type name only.

## Reloading runner.toml

Publish a complete file with an atomic rename, then send `SIGHUP` to the running process
identified by a fresh receipt with `config_reload.trigger = "sighup"`. The runner validates
the file on its next tick. To stage a change for the next process start, publish the file and
leave the running process unsignalled. Each affected lane applies the validated snapshot before
a subsequent lane tick.
An in-flight attempt continues, and new starts and resumes use the updated settings once their
lane applies them. Hot reload supports the following changes:

- Adding a repository to `[[agents.repos]]` or `[[repositories]]` and changing `max_slots`.
  A lower limit constrains creation of further slots. Existing slots and access grants are retained.
- Updating `paused`, `max_parallel`, `env_file`, `env_command`, or `[agents.env]` on an existing lane.
- Updating `args` or `alt.<harness>.args`, including `--disallowedTools`.

Restart-only changes include service settings, storage paths, client URLs and credentials,
lane membership and order, lane identity and launch configuration, alternate harness routing,
and removal or rebinding of a repository. The exact changed paths appear in the top-level
`pending_restart_fields` array. The runner keeps its previous snapshot when any changed field
requires a restart. After correcting a rejected file or atomically restoring the previous file,
send `SIGHUP` again.

| `config_reload` field | meaning |
|---|---|
| `trigger` | `sighup` when this process has installed the reload signal handler |
| `observed_source_sha256` | SHA-256 of the most recently examined file bytes, including a rejected file |
| `loaded_source_sha256` | SHA-256 of the file bytes accepted by the process |
| `applying_lanes` | lanes that still need to apply the accepted snapshot |
| `repository_conflict_lanes` | lanes that retained their snapshot because a pool name is registered to a different clone, when present |
| `error` | validation or read error type, when present |

When checking an atomic write, match `config_reload.loaded_source_sha256` to the intended
file bytes and require empty `applying_lanes` and `pending_restart_fields` and an absent
`config_reload.error`. Verify the live `receipt.pid` and the freshness of `status_unix` as well.
The effective `receipt.cfg_sha256` remains a separate digest computed from the loaded
configuration. The launch-time activation receipt describes process startup.
