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
lane applies them. Without the lane write boundary, hot reload supports the following changes:

- Adding a repository to `[[agents.repos]]` or `[[repositories]]` and changing `max_slots`.
  A lower limit constrains creation of further slots. Existing slots and access grants are retained.
- Updating `paused`, `max_parallel`, `env_file`, `env_command`, or `[agents.env]` on an existing lane.
- Updating `args` or `alt.<harness>.args`, including `--disallowedTools`.
- Switching a standalone lane between `codex` and `acp`, or updating its
  `[agents.acp]` settings. A switch may replace the launch mode, profile directory,
  preamble, effort settings and start, limit and turn-end hooks. Put the Codex model in `args` and the
  ACP model in `agents.acp.model`. For ACP, use headless mode, remove `alt` and supply
  the ACP binary and explicit API opt-in. The usual startup checks apply.

During an adapter change, the lane stays in `applying_lanes` while a turn is starting,
running or awaiting recovery. The lane settles those turns before replacing the adapter
and admitting new starts or resumes. Other lanes continue on their own schedules.
An ACP activation may narrow the lane's repository list. To restore Codex alternates
and remove temporary inventory additions, restore the exact bytes of the immediately
preceding accepted file and send `SIGHUP`. Slots keep their registered clone for cleanup.

### Pinning a Codex and ACP profile pair

On an unguarded host, an operator can also authorize a change to `env_command` and
`human_gate_flag_holds` for one switching lane. Before starting the runner on Codex,
place a private file alongside the config named `runner.toml.profile-pair` (append
`.profile-pair` to the actual filename). Use a regular file owned by the runner user
with mode 0600 and one link. Write exactly two lowercase SHA-256 digests, one per line.
The first covers the complete startup TOML and the second covers the complete approved
ACP TOML. Review both snapshots, including the helper arguments, before pinning them.

The runner reads the file once at startup. A missing, unsafe or malformed file or a
wrong startup digest leaves the extra permission disabled. Changing the file during
the process lifetime has no effect. The switch must match both digests in order.
The reverse switch requires the exact preceding snapshot and the same digests in
reverse order. Even a comment change alters the digest. The usual checks on identity,
secret sources, repository bindings and other policy settings still apply.

For a read-only preflight, pass the tuple returned by
`config_reload_admission.read_profile_pair(path, startup_sha256)` as `profile_pair`
to both `config_reload.restart_fields` and `config_reload_admission.protected_changes`.
Check both directions with `rollback=True` on the return path.

Restart-only changes include service settings, storage paths, client URLs and credentials,
lane membership and order, lane identity, other launch changes, alternate harness routing
outside the profile switch, repository rebinding and other repository removals outside an
exact rollback. The exact changed paths appear in the top-level
`pending_restart_fields` array. The runner keeps its previous snapshot when any changed field
requires a restart. After correcting a rejected file or atomically restoring the previous file,
send `SIGHUP` again.

On an unguarded host with a supervisor configured to restart the runner on clean exit,
send `SIGHUP` for a restart-only change and let the runner exit on its own. The runner
pauses starts and resumes across all lanes while it settles active turns. A held attempt
with a stopped writer can survive the restart. A direct service restart can signal the
workers before this drain finishes.

The drain deadline is 600 seconds after admission closes. At the deadline the runner keeps its current snapshot
and reopens admission. Send another `SIGHUP` to retry. Restoring the accepted file and
sending `SIGHUP` cancels the drain. Guarded changes still require startup admission.

| `config_reload` field | meaning |
|---|---|
| `trigger` | `sighup` when this process has installed the reload signal handler |
| `observed_source_sha256` | SHA-256 of the most recently examined file bytes, including a rejected file |
| `loaded_source_sha256` | SHA-256 of the file bytes accepted by the process |
| `applying_lanes` | lanes that still need to apply the accepted snapshot |
| `restart_drain` | `draining` while turns settle, `ready` before supervisor restart, `timed_out` after deferral or `superseded` when the staged bytes changed during the drain |
| `repository_conflict_lanes` | lanes that retained their snapshot because a pool name is registered to a different clone, when present |
| `error` | validation or read error type, when present |

When checking an atomic write, match `config_reload.loaded_source_sha256` to the intended
file bytes and require empty `applying_lanes` and `pending_restart_fields` and an absent
`config_reload.error`. Verify the live `receipt.pid` and the freshness of `status_unix` as well.
The effective `receipt.cfg_sha256` remains a separate digest computed from the loaded
configuration. The launch-time activation receipt describes process startup.
At startup the runner publishes the first snapshot once a lane reports a row or tick
error. Silent lanes have unknown-state placeholders until they report. If all lanes
are silent, the first snapshot still has a 30-second wait budget.

## Guarded reload

With `[runner.lane_write_boundary]` enabled, a changed file needs the
[root-owned delta projection](mini-supervisor-write-boundary.md#guarded-live-toml-updates)
bound to the active signed install plan and the current and candidate byte
digests. The process can change `paused`, `max_parallel`, `args` and
`alt.<harness>.args` for existing lanes. An admitted ACP lane can update its model
with the same idle boundary. The signed activation binds its harness, bridge,
images and credential sources. The process can change existing repo
`max_slots` and add repositories in `[[agents.repos]]` and
`[[repositories]]` using existing local clones. New clones and any named
host-inventory alias targets must be disjoint from protected paths and
workspace alias targets. A repo addition cannot introduce fetch URL overrides.

Every other field needs a new guarded activation, including `env_command`,
`env_file`, inline environment, lane membership and order, harness and
alternate route identities, observer enrollment, and repository removal or
rebinding. An exact reversal of the preceding admitted change can remove
repos added by that change. Changes to the effective common or routed
Seatbelt policy also need a new activation.

On refusal the loaded byte digest and configuration stay at the last accepted
snapshot. A missing or mismatched admission sets `lane_write_boundary` in
`pending_restart_fields`. A protected change includes that marker and the
changed field paths. Invalid TOML reports a `config_reload.error`. The
startup plan and binding stay anchored to the signed bytes. The operator
readback confirms the current digest against the latest admitted transition.
A subsequent guarded start can load that accepted digest with the same signed
plan while the matching root projection and private acceptance record remain
available.
