# Runner peer admission for mesh-artifact, version 1

The host broker asks the local Darwin Runner to attest the accepted connection for one
`mesh-artifact` call before selecting a Mesh identity. The broker supplies the accepted
socket descriptor. Runner supplies the current lane, turn, checkout generation and
physical directory. The operation has no Mesh network call and grants no additional
roots, identities or operations.

## Host configuration and trust

Opt in at supervisor startup. Each key in `broker_sockets` is an exact `[[agents]]`
name. Values are the filesystem socket paths the host broker binds for those lanes.
A lane can enroll as headless or use the supervisor write boundary for its broker route.

```toml
[runner.artifact_peer_admission]
socket = "/private/var/run/example-guard/runner.sock"

[runner.artifact_peer_admission.broker_sockets]
Builder = "/private/var/run/example-guard/builder.sock"
```

The paths must be distinct, absolute, physical, and at most 103 filesystem bytes.
Create the directories before startup with mode 0700 and the host service UID.
Runner binds its own filesystem socket with mode 0600. The host broker and Runner
run under that service UID. The supervisor must own its normal exclusive lock.

The operator enrolls only lanes for which the OS confines lane-controlled execution.
When the UID is shared, the OS policy must prevent lane-controlled code from writing,
renaming, unlinking or replacing either socket or its ancestors, the Runner registry
(including WAL and SHM), the Runner delivery directory under the state directory
(`interactive/<lane>`), the lease and worktree-pool authority, and host launch
configuration, executable code and imports for both processes. Keep checkout slot
directories and their parents outside the lane's rename authority, and keep the
contents within the existing worktree grant. The policy must also prevent access to
other lanes' process controls, task ports, debugging/injection, and their descriptors.
Grant the lane a connection to its broker endpoint. Restrict the Runner endpoint to
the host broker. The broker must verify the Runner peer UID and use only its pinned
protected socket path. File permissions alone do not provide isolation against
another unrestricted process with the same UID. Verify the confinement of the
enrolled host and guard profile before enabling the endpoint.

Place the approved wrapper pins next to the physical Runner TOML. Append
`.headless-wrapper-pins.json` to the TOML filename. The JSON maps each enrolled lane name
to its pins. Protect the pin file and its parent under the same host policy that protects
the TOML and wrapper. Each `path` is the exact absolute physical path of an executable
Seatbelt wrapper. Each `sha256` is the independently approved lowercase SHA-256 of
that wrapper's bytes. The wrapper applies the reviewed profile before starting the
native CLI. Use absolute paths for the wrapper's interpreters, confinement profile and
native entrypoint, and protect them under the same host policy as the wrapper.

Fixed Codex enrollment uses the original lane entry `{"path": "...", "sha256": "..."}`.
Set `harness = "codex"`, point `binary` at that wrapper, and leave `alt` and
`task_route_harnesses` empty.

For a GLM/Zcode review route, use a lane entry of the following form. Replace both
digest placeholders with the approved 64-digit values.

```json
{
  "Builder": {
    "routes": {
      "codex": {"path": "/opt/example/codex-guard", "sha256": "<codex wrapper digest>"},
      "zcode": {"path": "/opt/example/zcode-guard", "sha256": "<zcode wrapper digest>"}
    }
  }
}
```

In the enrolled `[[agents]]` stanza, set `harness = "codex"`, `launch_mode = "headless"`,
and `binary = "/opt/example/codex-guard"`. Set `binary = "/opt/example/zcode-guard"`
in its `[agents.alt.zcode]` table. For a fixed Zcode route use `harness = "zcode"`,
the Zcode wrapper as `binary`, and only the `zcode` pin inside `routes`.
The enrolled stanza's primary and alternate harnesses must exactly equal the pin set.
Codex and Zcode are supported by this format. Task route labels can select only
configured and pinned alternatives. A selector admission for the GLM family still
requires the final launch to use Zcode.

With `lane_write_boundary` enabled, add `"confinement": "supervisor"` to each
headless route pin. Review the wrapper as a dispatcher inside the supervisor's
Seatbelt profile. It must exec the approved native entrypoint directly because
Darwin refuses a second Seatbelt application inside that profile. Keep the
wrapper, entrypoint, and pin file under the reviewed host protection. Grant each
enrolled lane its exact broker socket through `lane_unix_sockets` and place the
Runner query socket in private state. Include the inspected route pins and policy
digests in the reviewed dispatch binding. The broker proof for a guarded
headless process also requires kernel confirmation of the lane write boundary.

### Headless Codex for specific tasks on an interactive lane

Keep the existing lane stanza and Codex harness configuration. With the verified
`lane_write_boundary` and an exact broker grant for the lane, add the following
table. Use the full Mesh task UUIDs that may run through the headless route.

```toml
[runner.artifact_peer_admission.headless_task_routes.Builder]
binary = "/opt/example/codex-headless"
task_ids = ["00000000-0000-4000-8000-000000000001"]
```

The pin file entry for this lane uses `routes.codex` with that exact dispatcher
path, the dispatcher's SHA-256, and `"confinement": "supervisor"`. The dispatcher
execs the reviewed native Codex entrypoint inside the supervisor's boundary.
Protect the dispatcher and its native target under the signed host plan.

Enrolled work and review tasks use the configured Codex profile and the ordinary
headless turn and peer protocols. Other tasks keep their normal harness and mode.
Peer registration on this broker route is limited to the configured task UUIDs.
The broker must still enforce the physical checkout and object allowlists, and
the artifact read must use the lane's own Mesh identity. The Runner event
`headless_task_route` records the selected profile, confinement and wrapper digest.
Changing the task list or pin requires a newly admitted startup.

Keep the signed release's usual `ProgramArguments`. With peer admission enabled,
the release preflight (`launch_guard.py --check`) and ordinary launch verify the
route and wrapper under the Runner singleton. The guard hands off the signed
binding and the SHA-256 of the admitted TOML snapshot. Before creating Runner,
the CLI checks that the snapshot SHA agrees with the bytes parsed by `config.load`.
After an admitted guarded reload, the activation marker pairs the original
dispatch anchor with the loaded TOML SHA-256 and the same verified route pins.
Runner publishes that marker before its matching status receipt, including
after a guard-verified restart with the admitted config.
Runner keeps those verified pins for its lifetime and checks the wrapper argument
when preparing the turn. After registration, the spawn gate checks the wrapper
bytes against the pin and executes a private copy of that same buffer from the
protected delivery directory. The wrapper's own path during execution points to
that copy. Restart through the guard to load a different approved pin set. The pin
file is optional when peer admission is disabled.

Runner binds a new headless work or review turn after its usual registration commits
and before the spawn gate lets the native harness run. This process must be a live,
unique direct child of the supervisor. At admission, Runner reads the AF_UNIX connection's
`LOCAL_PEERTOKEN` and compares its PID, effective UID and PID version to `libproc`.
Runner follows current parents, checking each kernel parent unique ID, through the
registered launch process. The accepted socket's local endpoint names the expected
lane. Exactly one launch must match, even if an endpoint names one of several
matches. No client's JSON, environment, task ID, PID or cwd serves as authority.

Runner reads the peer's current cwd path and vnode identity from Darwin
`PROC_PIDVNODEPATHINFO`. It opens the directory, checks its device and inode, then
walks physical parents by directory descriptor. Exactly one of the worktree roots
issued by Runner and registered for this turn must match. Runner confirms that the
registry still identifies the same running attempt, launch PID, mode, turn, lane,
checkout incarnation and slot lease. It also checks the slot path still resolves to the same
physical root with the registered device and inode, and resamples the process chain,
cwd and lease before responding. Linux, interactive sessions, adopted processes,
dedicated `source-review` turns and turns with no issued worktree have no v1 admission.

## Broker protocol

1. Keep the original accepted `mesh-artifact` connection open and use its request
   for this invocation. Connect to the pinned Runner endpoint using a fresh
   `AF_UNIX/SOCK_STREAM` socket. Set one monotonic deadline of one second for
   connect, peer verification, write and read. The broker verifies the service UID
   (Darwin `getpeereid` or `LOCAL_PEERTOKEN`).
2. Send one byte `0x01` and exactly one `SOL_SOCKET/SCM_RIGHTS` descriptor with
   the accepted client connection in one `sendmsg`. No client fields go on this
   channel. Runner handles one frame per connection.
3. Read one UTF-8 JSON object followed by LF, at most 4096 bytes including LF.
   Runner closes the query connection after responding. A success has this shape.

```json
{"version":1,"ok":true,"lane":"Builder","attempt":"fixture-attempt","turn":1,"checkout_generation":7,"expires_at_unix":1893456000.0,"cwd":"/private/example/worktree/subdir","worktree":{"path":"/private/example/worktree","dev":"16777244","ino":"12345"}}
```

`lane` and `attempt` are nonempty strings. `turn` and `checkout_generation` are
positive JSON integers. `expires_at_unix` is a finite number in UTC epoch seconds.
`cwd` and `worktree.path` are absolute physical paths. `dev` and `ino` are
unsigned decimal strings for `st_dev & 0xffffffff` and `st_ino`.

The broker must check the version and shape, compare the lane exactly to its pinned
policy lane, and confirm the expiry is still in the future. Compare the existing
directory at `worktree.path` by device and inode. Enforce the broker's existing
allowlist against that physical checkout using component-based containment and its
existing tool restrictions for `mesh-artifact`. Use the attested checkout as the
working directory if needed. The caller's cwd field cannot select a key, path or
authority. Consume the reply once for the exact accepted connection and operation.
Do not cache it or try a caller-supplied path, lane or identity after a denial.

A denial has shape `{"version":1,"ok":false,"error":"binding_missing"}`. The
error strings below are diagnostic. Every other outcome, including malformed
replies, timeout, unsupported version, unavailable socket and old Runner, is
also a denial before choosing a Mesh identity.

| Error | Meaning |
|---|---|
| `invalid_request` | Wrong frame version, missing or surplus descriptor, or truncation. |
| `broker_mismatch` | No configured endpoint matches the forwarded socket. |
| `peer_unavailable` | Darwin could not establish a live process record for the peer or a parent. |
| `peer_changed` | Credentials, parent linkage or the process/cwd resample differ. |
| `binding_missing` | No registered launch stands in this live process ancestry. |
| `binding_ambiguous` | Multiple registered launches or issued physical roots match. |
| `lane_mismatch` | The accepted endpoint's configured lane differs from the launch. |
| `binding_inactive` | Runner is stopping, or the turn, slot or checkout is ended, expired or changed. |
| `cwd_unavailable` | Kernel cwd or its directory identity could not be established. |
| `cwd_outside_checkout` | Cwd belongs to none of the issued physical roots. |
| `unavailable` | The producer could not complete its checks. |

This is a point-in-time admission. After local end, loss, release or replacement of
the turn or either lease, new requests fail. Runner uses the last expiry confirmed
by the Mesh checkout or heartbeat. It revokes when it observes a remote loss and
never extends an expiry on an unconfirmed response. A remote change that Runner
has not yet observed is bounded by the last confirmed expiry. Restart clears live
registrations and never adopts old processes for this operation. Existing Runner
installs with no opt-in configuration continue their normal work without this
endpoint.

## Mini fixture and rollback

Run on the Darwin Mini from the candidate source tree with Python 3.11 or newer.

```sh
PYTHONPATH=src:tests python3.12 -m unittest -v test_artifact_peer test_launch_guard
```

The fixture runs the ordinary headless spawn, checkout issuance and registration
using a temporary Git repository, registry and Unix sockets. A fake external Mesh
provides a time-bounded lease. It uses no credentials and leaves the installed
Runner alone. It verifies successful same-lane admission in work and review modes,
as well as denial for missing or ambiguous binding, a lane mismatch, an ended
attempt, a changed mode, a changed or expired lease, and cwd outside the issued root.
The routed fixture launches the Zcode adapter with a pinned Seatbelt wrapper after
a GLM family admit. It checks refusal from a second Git worktree and after wrapper
replacement during registration. A separate test replaces the wrapper after snapshot
creation and verifies that the approved bytes still execute.
The suite also checks that a Darwin sandbox can deny a same-UID write to a fixture host
directory and a connection to the protected query socket. The operator checks
the live guard's policy when enrolling the host.

On a signed catalog installation, record the installed release receipt, running
and on-disk configuration digests, protected broker policy, and any existing pins
before changing the host. Select the signed archive by version, source commit and
archive SHA-256. Use the host installer to stage that archive, plan against the
same selection, and apply detached with the staged receipt and the current and
target tree, configuration and process pins from the plan. Check the target
configuration and wrapper pins with `launch_guard.py --target-release <release>
--config <config> --check` while the singleton is free. Keep the broker route
fail closed until the expected guarded process is running. Verify its refreshed
release receipt, Runner ticks and health endpoint, then verify an own-lane read
and a denial from a foreign checkout through the broker.

For rollback, disable the broker's v1 route while keeping it fail closed, restore
the previous config and pins, and use the signed install receipt's rollback
command. When the disk configuration has changed since that receipt, take the
installer's rollback check and pass the new approved raw and loaded pins. Verify
the previous release, Runner ticks and health endpoint. If a crashed supervisor
left a socket, remove that exact stale path only after proving the old supervisor
and its listener have stopped. The registry needs no migration for this toggle.
