# Runner peer admission for mesh-artifact, version 1

The host broker asks the local Darwin Runner to attest the accepted connection for one
`mesh-artifact` call before selecting a Mesh identity. The broker supplies the accepted
socket descriptor. Runner supplies the current lane, turn, checkout generation and
physical directory. The operation has no Mesh network call and grants no additional
roots, identities or operations.

## Host configuration and trust

Opt in at supervisor startup. Each key in `broker_sockets` is an exact `[[agents]]`
name whose stanza sets `launch_mode = "headless"`. Values are the same filesystem
socket paths the host broker binds for those lanes.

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
(including WAL and SHM), the lease and worktree-pool authority, and host launch
configuration, executable code and imports for both processes. Keep checkout slot
directories and their parents outside the lane's rename authority, and keep the
contents within the existing worktree grant. The policy must also prevent access to
other lanes' process controls, task ports, debugging/injection, and their descriptors.
Grant the lane a connection to its broker endpoint. Restrict the Runner endpoint to
the host broker. The broker must verify the Runner peer UID and use only its pinned
protected socket path. File permissions alone do not provide isolation against
another unrestricted process with the same UID. Verify the confinement of the
enrolled host and guard profile before enabling the endpoint.

For each enrolled lane, set `harness = "codex"` and `binary` to the exact absolute
path of its approved executable Seatbelt wrapper. Leave `alt` and
`task_route_harnesses` empty. The approved wrapper embeds the reviewed profile and
applies it before executing the native Codex binary.

Place the approved wrapper pins next to the physical Runner TOML. Append
`.headless-wrapper-pins.json` to the TOML filename. The JSON maps each enrolled
lane name to an object with `path` and `sha256` fields. Set `sha256` to the
independently approved lowercase SHA-256 of that wrapper's bytes. Protect the
pin file and its parent from lane-controlled writes and replacement under the
same host policy that protects the TOML and wrapper.

Keep the signed release's usual `ProgramArguments`. With peer admission enabled,
the release preflight (`launch_guard.py --check`) and ordinary launch verify the
route and wrapper under the Runner singleton. The guard hands off the SHA-256 of
the verified TOML snapshot. Before creating Runner, the CLI checks that this SHA,
the guard's config SHA, and the SHA of the bytes parsed by `config.load` agree.
Without peer admission configured, the pin file is optional.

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
It also checks that a Darwin sandbox can deny a same-UID write to a fixture host
directory and a connection to the protected query socket. The operator checks
the live guard's policy when enrolling the host.

For rollout use the usual archived release SHA and `ops/install.py --source` after
review and the release gate. Save the current configuration and installed commit
(`ops/install.py --status`) before installing. Verify the SHA after the change,
then verify the enabled broker route against the enrolled lane. To roll back,
disable the broker's v1 route while keeping it fail closed, remove the opt-in table
and restore the previous lane launch mode. Activate the saved version with
`ops/install.py --activate <previous-version>` after the lane is idle. If a crashed supervisor left
a socket, remove that exact stale path only after proving the old supervisor and
its listener have stopped. The registry needs no migration for this toggle.
