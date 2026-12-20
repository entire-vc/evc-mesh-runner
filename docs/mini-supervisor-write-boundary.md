# Mini supervisor write boundary

Runner uses a Darwin Seatbelt profile inherited by lane processes and
their descendants. The guarded supervisor and its trusted launch helpers
retain their write access. Guarded activation requires the host installer's
admission for the exact release and configuration. The Mini deployment
requires a reviewed release ID and source digest, a separately signed host
plan, and host admission. Keep registration disabled through that admission.

## Protected objects

- The physical release store covers the active release, the selection entry,
  launch assets, and the paths used to resolve them.
- The signed Runner config and every file loaded by a trusted launcher or
  helper belong in the host path inventory. The inventory includes scripts,
  interpreters, imported modules, LaunchAgent files, and trusted tmux config.
- Account selection, start gates, turn-end hooks, quota and authentication
  routing run on the supervisor side. Record the executable, interpreter,
  import path and dynamic configuration for each. The account helper has a
  route that also imports from the service user's `bin` directory. A signed
  path list needs the physical targets for such routes before activation.
- The physical state root covers the private plan, database and journals,
  pane identities, and the private tmux endpoint. The provenance endpoint and
  its directory also belong in the inventory if outside that root.
- The profile protects each ancestor entry so a process cannot exchange a
  protected subtree by renaming its parent. Pre-created delivery marker files
  admit data writes under an exact path rule. Their directory entries remain
  protected. Their contents are lane input.

## Dispatch and readback

| Route | Behavior | Check |
| --- | --- | --- |
| Interactive Claude and Codex cold start | The driver starts the native pane through Seatbelt on the dedicated tmux server. | Verify the startup receipt, then match the pane ID, PID, precise start, and kernel write denial. Test both a new server and a new window on the existing server. |
| Interactive reuse | The driver repeats the kernel check and matches the saved identity before delivery. | Reuse the same pane. A disposable pane without the saved and live identity gets a refusal before prompt delivery. |
| Claude and Codex headless, including fallback | The trusted launch gate starts the exact native command under Seatbelt and waits for proof before acknowledging exec. | Check the bound delivery receipt on both routes. Confirm a refusal never records native exec or prompt delivery. |
| Account probe that launches native code | The probe helper and its child inherit the boundary. | Verify that the probe child gets a write denial on a fixture path writable by the supervisor. |
| Runner worktree pool Git and prompt status reads | Git starts through the same confirmed native policy. The supervisor leaves Git locks in place on timeout when a confined invocation supplied the repository inputs. | Write and read Git config on a temporary workspace path, verify a refusal on a temporary protected state path, then repeat the write from the supervisor. |
| Off-tick pool maintenance | Eviction, ignored cleanup and checkpoint operations carry the pool policy into nested Git, including check-ignore and base lock resolution. | Prune a temporary idle slot and verify each Git invocation is confined, the ignored directory is removed, and the supervisor can still update the fixture. |
| Return clean worktrees during WAIT | Pool Git and lock resolution use the pool policy, including when invoked outside a lane tick. | Return a clean leased worktree and verify that status, reachability checks and branch detachment use confined Git. |
| Withdrawn lease capture | Suspension applies the pool policy to Git used by the withdrawn lease callback, including when suspension runs outside a lane tick. | Suspend a stopped writer with a clean withdrawn lease and verify the snapshot retains its fingerprint. Require every fixture Git invocation to refuse a temporary private-state write and verify the supervisor can update it. |
| Checkpoint capture, verification, compaction and restore | Checkpoint Git and its subprocesses inherit the workspace policy. The supervisor still publishes the verified manifest. The workspace and checkpoint scratch paths must be writable and physically outside the protected state tree. | Capture and restore a temporary dirty worktree. Require both Git execution paths to refuse a write to temporary private state during capture, then verify the manifest, restored contents and supervisor write. |
| Scoped checkpoint plan and adoption | The operator replay binds the selected lane policy before starting Git. Runtime adoption inherits the tick policy. | Replay a disposable archived generation and confirm that nested Git receives the policy. Adopt the archive through the tick and check the archive digest and supervisor journal write. |
| Lane tick, including source metadata | The tick carries the workspace policy to nested Git calls. The pinned source observer keeps its exact executable and checkout, bounded output and deadline, and requires confined execution. | Run a fixed metadata query in a disposable checkout, then use a pinned fixture executable to confirm denial on a disposable private file. Confirm the supervisor can still update the file. |
| Lane-triggered merge subprocess | The command inherits the effective lane policy in its configured working directory and keeps the existing output and timeout handling. | Run the merge helper with disposable files. Verify denial on private state and a supervisor write after the command. |
| Standing and interactive Mesh chat | Start on the dedicated tmux endpoint and require the bound pane identity for reuse. | Cold and warm starts and the idle probe succeed on the private endpoint. A foreign session gets an explicit refusal, including with adoption enabled. |
| ACP read-only chat | The selected adapter must have the owning lane's bound profile and dedicated tmux endpoint. ACP additionally requests a read-only harness mode. | Require refusal for an unbound adapter before driver launch. Verify both kernel write denial and usable read-only start and resume on each exact harness. The Codex inner sandbox needs separate compatibility proof. |
| Container ACP task start and resume | Signed dispatch names the lane's ACP host bridge, images, Colima endpoint and existing journal root. The host command inherits Seatbelt with a Colima grant and journal writes. The agent runs in its two containers. | Start a disposable session and resume the same ID. Verify journal continuity, Colima access by the host CLI and Unix broker denial from the CLI and containers. |
| AGY task start and resume | Admission commands, workspace MCP preparation, and the native launch use the lane's Seatbelt profile. Configure TCP loopback for a local egress proxy. | Exercise a fresh turn and a resume of the same conversation. Check that read-only settings retain the Mesh server and that the native process cannot connect to another lane's Unix socket. |
| Pi task start and resume | Signed dispatch names the installed Pi bridge manifest. The bridge applies a combined Runner and workspace Seatbelt profile to Pi and its MCP descendants. A v2 bridge also receives the lane's exact delegated Unix endpoints. | Check a new session and a resume with the same MCP configuration. Verify that only the delegated sockets are reachable and that protected writes are denied from Pi and stdio MCP. Change an installed pin and confirm a refusal before native dispatch. |
| One-shot Ops PRE-CHANGE native reviewer | The worker refuses in boundary mode before claiming the native lease. | Verify `native-lane-write-boundary-unverified` and an unchanged assigned receipt. |
| Answer Desk | The interactive driver uses the pinned pane route. The native branch refuses in boundary mode. | Exercise the configured interactive route and require a typed refusal before native dispatch. |
| Pinned headless artifact enrollment | The dispatch binding names the verified headless routes and their exact wrapper pins. The trusted launch gate executes the pinned wrapper inside the lane's confirmed Seatbelt profile. | Use a wrapper reviewed for supervisor confinement. Confirm broker admission from the leased checkout, denial from a foreign checkout, and refusal after changing the wrapper or its pin. |
| Metadata rendezvous | The Unix join requires an exception to the closed local Unix transport. | New requests receive `rejected_lane_write_boundary`; an already armed request preserves the business wait and starts no native process. |
| Workspace readiness producer | The shipped config loader fixes `workspace_readiness_v1` at false. | A config that supplies the retired key receives a warning and leaves the producer disabled. |
| Standalone Mesh Chat | The guarded supervisor starts Chat from the admitted release and passes its held instance lock for startup verification. Chat uses the same dedicated tmux endpoint and lane policies as integrated Chat. | Send a message through a configured lane and check the reply. A direct service start without the inherited admission refuses before claiming turns. |
| Unsupported harnesses | Refuse boundary mode before native dispatch. | Check the refusal before a launch or fallback. |

### Delegated services and launch inputs

Review the physical launch paths, interpreter and helper digests, dynamic
configuration, and each delegated service's authority before admission.
Pin each approved lane to its exact Unix sockets and record the service
identity, policy revision, permitted operations, and write destinations.
Audit files must have one link and a stable parent outside the authority of
lanes and delegated operations. Leave routes closed until their authority
and the native launcher are verified together.

The policy denies outbound connections by default. Set `loopback_tcp = true`
in `[runner.lane_write_boundary]` to allow outbound TCP to Darwin's
`localhost` at any port across lane profiles. This accommodates local
services that choose their ports at runtime. Review the services listening
on localhost as part of the signed plan. UDP and non-loopback destinations
remain denied. Use `lane_unix_sockets` for exact protected Unix endpoints
and `system_dns = true` for the physical macOS resolver socket.
`artifact_peer_admission.broker_sockets` must still match the corresponding
lane's Unix grant, and the broker must attest each accepted peer before
serving the request.

### Host bridges for ACP and Pi

`[runner.host_bridge_admission]` is available with the lane boundary. Enter
physical paths and lowercase SHA-256 values for the active host assets.
ACP and Pi require admission in the signed dispatch binding.

```toml
[runner.host_bridge_admission.pi]
manifest = "/private/var/db/mesh-runner/bridges/pi/<manifest-sha256>/manifest.json"
manifest_sha256 = "<manifest-sha256>"

[runner.host_bridge_admission.acp.example]
binary = { path = "/physical/bridge/bin/evc-cli", sha256 = "<digest>" }
docker = { path = "/physical/docker/bin/docker", sha256 = "<digest>" }
colima_socket = "/physical/colima/default/docker.sock"
journal = "/physical/runner-state/logs/example"
# Required when agents.acp.gitlab_publish is true.
glab = { path = "/physical/glab/bin/glab", sha256 = "<digest>" }
```

The inspection checks the root-owned NeuroHub package against its manifest and
verifies its Python and sandbox executables. The per-attempt handoff includes
the signed paths, workspace registry anchors and loopback setting. A v1
manifest admits Pi on lanes without Unix grants. The
`neurohub-lane-boundary-v2` manifest also admits Pi with that lane's exact
delegated Unix sockets and supports DeepSeek and Qwen without Unix grants.
Pi without Unix grants uses the v1 invocation with either package, preserving
OpenCode profiles and existing sessions.
Runner control sockets and the system resolver socket are excluded from
the handoff. Keep the framework and its dependencies under the protected
paths if installed under the service UID.

For ACP, the bridge binary must match the configured headless lane. The
inspection copies both image digests from its `[agents.acp]` table into the
binding. Place Colima's physical parent in a protected tree and keep its
socket separate from every broker and Runner control socket. Use a
mode-0600 socket owned by the Runner UID. The host command uses the selected
Docker endpoint and ordinary TCP and UDP for host services. The container
arguments use Docker volumes with no host socket or journal mounts. Keep
the existing journal root because the CLI derives the Docker volume
identity from its physical session directory.

Host executable paths must be root-owned or covered by a protected tree.
The guard checks the signed inputs again before native exec. An unavailable
or changed pin refuses the affected route. The inspection and signed
projection include `lane_write_boundary_host_bridges` when configured.

### Native Kimi and ZCode

With `loopback_tcp = true`, list the physical launchers for each enrolled
harness under `[runner.native_cli_admission.<harness>]`. Use the same binary
as the primary or alternate route in `agents`. Pin the CLI files loaded by
these launchers in `assets` and keep their installation trees root-owned or
under `protected_paths`. ZCode also pins the launcher invoked by `glm-zcode`.

```toml
[runner.native_cli_admission.kimi]
commands = [{ path = "/physical/kimi/kimi", sha256 = "<digest>" }]
assets = [{ path = "/physical/kimi/lib/main.mjs", sha256 = "<digest>" }]
egress = { path = "/private/var/db/mesh-runner/egress/kimi.json", sha256 = "<digest>" }

[runner.native_cli_admission.zcode]
commands = [{ path = "/physical/bin/glm-zcode", sha256 = "<digest>" }]
assets = [{ path = "/physical/zcode/dist/zcode.cjs", sha256 = "<digest>" }]
native_binary = { path = "/physical/zcode/zcode", sha256 = "<digest>" }
egress = { path = "/private/var/db/mesh-runner/egress/zcode.json", sha256 = "<digest>" }
```

Each `egress` pin names a root-owned mode-0444 JSON file. Its `proxy` is the
physical Mini loopback HTTP proxy URL. List the exact outbound `host:port`
destinations permitted by that listener in `destinations`, sorted without
duplicates. List the other required localhost TCP ports in `local_tcp_ports`,
sorted without duplicates. Verify the running listener's destination policy
and the inventory of other admitted listeners in the host plan. The proxy
enforces destination names and Seatbelt enforces the TCP ports.

```json
{
  "version": 1,
  "proxy": "http://127.0.0.1:1081",
  "destinations": ["api.example.test:443"],
  "local_tcp_ports": []
}
```

The guard records each lane's native profile digest under
`lane_write_boundary_native_cli`. It checks the signed route, its executable
and egress pins before each launch. Both harnesses receive the admitted proxy
environment and use their existing data homes and authentication. The native
profiles allow TCP to the signed localhost ports and keep direct external TCP
and UDP denied. The Kimi profile permits the single Mach lookup
`com.apple.FSEvents` for `fs.watch`.

### Workspace registry

A workspace registry inside private state requires a pinned `checkpoints`
alias and aliases for configured lanes with repositories, Unix grants, or
an existing registry entry. A lane can omit its pin if it has no repositories,
Unix grants, or registry entry. Each declared alias must point to its pinned
physical directory outside protected paths. Inspection refuses missing or
changed pins. Provision a newly required alias and update the signed inventory
before enabling the lane's repositories or Unix grant. For pre-install
inspection, reproduce planned physical inputs on disposable paths and record
the substitutions.

## Host admission and rollback

For source and configuration review, run the target release's own guard
with the pinned service interpreter and launch environment. Use the staged
configuration and disposable protected paths when preparing fixture evidence.

```sh
"$runner_python" -B "$release/src/mesh_runner/launch_guard.py" \
  --target-release "$release" --config "$runner_config" --inspect-lane-boundary
```

The inspection prints the physical release, config and state paths, the
source tree digest, the config byte digest, the common policy digest and
the policy digest for each lane with a Unix grant. It reuses the activation
input checks and exits 2 for invalid inputs or missing boundary settings.
It leaves the state directory, singleton and marker untouched. Record this
output with the release identifier from the independently verified catalog
or reviewed source bundle. The signed host plan also carries the exact
delegated service revisions and the evidence for their admitted operations.
Repeat the inspection against the host paths during PRE-CHANGE.

After verifying the signed plan and draining previously started lane processes
and legacy tmux servers, the host installation requires a UID 0 step to
atomically publish `/private/var/db/mesh-runner/dispatch-admission.json` on
the host. The service user's release installer runs the ordinary guarded
activation after publication. The JSON
object contains exactly `version` (integer 1), `install_plan_sha256` (the
lowercase SHA-256 of the verified signed payload), and `binding` (the exact
inspection object). The installer verifies the signature, checks the inspection
against the signed plan, and verifies the service revisions recorded in that
plan. Runner trusts this root-owned projection at startup. The projection
is a regular file owned by UID 0 with mode 0444 and one link. Every ancestor is
a physical directory owned by UID 0 without group or other write permission.
Runner rejects symlinks and extended ACLs in the path or file.

The guarded `--check` and ordinary activation verify the projection under the
singleton. The launcher passes the approved plan digest in the existing
handoff and records it as `lane_write_boundary_install_plan_sha256` in the
activation marker. The exec child independently verifies the same projection
while it holds the inherited singleton. The private provenance plan carries
the same plan digest. Missing or divergent admission refuses an opted-in start
with `lane-write-boundary-dispatch-unverified` before the marker is written.
An existing admission also refuses a guarded start with the boundary removed.

The native headless gate inherits dedicated append logs as standard output
and standard error. Before launch, the supervisor checks that both are
regular files with one link, owned by the supervisor and without group or
other write access. Output paths with symlinks, additional hard links or
non-regular entries fail the launch before native execution. Reused log
files must pass the same checks. Treat their contents as lane output.

The signed plan binds the release ID, physical release and source digest,
loaded config and Seatbelt digests, launch and helper inventory, state root,
tmux and provenance endpoints, the exact lane-to-socket map and reviewed
service revisions, workspace alias targets, and observer enrollment. Compare
the guarded start receipt with these bindings. Protected configuration changes
require a new guarded activation. The activation binding records
the common policy digest in `lane_write_boundary_sha256` and the effective
digest of each lane with a Unix route in `lane_write_boundary_routed_sha256`.

Use temporary counterparts of the signed paths for denial probes. Exercise
create, write, rename, delete, link, and replacement from the lane and a
descendant, including parent and socket entries. Repeat the same operations
from the supervisor as a positive control. Use the existing
[startup provenance protocol](supervisor-startup-provenance.md) to verify the
live activation from enrolled UID 0 and require the `peer_denied` response
from the service UID on an operator protocol test connection.

Run the guarded startup and rollback fixture from the same source bundle.

```sh
PYTHONPATH=src:tests python3.12 -m unittest \
  test_launch_guard.LaunchGuard.test_admitted_supervisor_live_readback_and_rollback
```

The fixture runs the target guard and CLI as separate exec stages on temporary
paths. It supplies test bytes for the root projection and a synthetic UID 0
peer for the positive case. The service UID refusal uses the actual kernel
peer. The live readback fails after a byte change in the loaded config's
file or withdrawal of the dispatch admission. The guard refuses to start
the opted-in release after withdrawal. The fixture then restores the previous
release and config and verifies the activation marker and absence of the
observer socket. Verify the actual root file and enrolled UID on the host during
the signed PRE-CHANGE and live readback.

## Guarded live TOML updates

The authorized host installer publishes
`/private/var/db/mesh-runner/config-reload-admission.json` atomically. Use the
same UID 0 ownership and integrity rules as the startup dispatch projection.
The delta projection is a regular file owned by UID 0 with mode `0444` and
one link. Its ancestors are physical UID 0 directories without write access
for group or others. Symlinks and extended ACLs fail verification.

The JSON object has exactly these four keys:

| Key | Value |
|---|---|
| `version` | Integer `1` |
| `install_plan_sha256` | Lowercase SHA-256 of the current signed install plan, also present in the startup dispatch projection |
| `from_config_sha256` | Lowercase SHA-256 of the TOML bytes currently loaded by the process, from `config_reload.loaded_source_sha256` |
| `to_config_sha256` | Lowercase SHA-256 of the exact candidate TOML bytes |

Keep the startup dispatch projection and the signed plan in place. Serialize
updates on the host. Read the loaded digest from a fresh status and confirm it
through the operator socket. Save the loaded TOML and current delta projection
for rollback, publish the new projection and atomically replace the TOML, then
send `SIGHUP` to the process identified by the status receipt. The process
independently checks the allowed fields, verifies the active signed plan
and both byte digests, and recomputes the common and routed Seatbelt digests.
During publication the operator readback can return `activation_mismatch`.

After the next tick, require the same live PID, the intended loaded digest,
an empty `pending_restart_fields`, an empty `config_reload.applying_lanes`,
and no `config_reload.error`. Require the operator readback to retain the
startup receipt and report the intended `observation.loaded_config_sha256`.
Keep the accepted projection published for subsequent readbacks and restarts.
After the live checks pass, the supervisor saves a private acceptance record
in its state directory. On restart the guard checks the current TOML against
the retained signed bytes, the accepted predecessor, the root projection and
the effective Seatbelt profiles. The signed startup binding stays anchored to
its original bytes. A staged change without a matching acceptance record is
refused at startup. Restore the exact signed bytes for fresh signed activation.

To undo a successful update, publish a reverse projection from the current
digest to the exact preceding bytes, restore those bytes atomically, and send
`SIGHUP` again. The exact inverse may remove a repository added in the preceding
transition. Existing worktree rows and their registered clone remain available
to in-flight attempts and cleanup. Clone bindings are kept in the private
state directory's `runner-pool-bindings.sqlite` and stay on that host. The
shared `runner.sqlite` schema remains compatible with a release rollback.
To recover from a refused update, restore the currently loaded bytes and
their previous projection. Neither operation needs a global pause or process
restart.

See [the config receipt](config-receipt.md#guarded-reload) for the allowed fields
and rejection status.

## Release rollback

Before any host change, record the installed release, loaded config, and
release installer rollback receipt. On rollback, stop the admitted supervisor
and withdraw registration and both plan projections. Restore the release and
config using the verified installer receipt. Reconcile any workspace alias
changes against the PRE-CHANGE inventory and retain the worktree and checkpoint data.
Read back the restored supervisor process and config and
check endpoint and registration state. The host installer owns the signed plan,
admission, live readback and rollback.
