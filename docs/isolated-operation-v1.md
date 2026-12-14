# Isolated operation v1

The Darwin Runner can authorize one request from a configured interactive lane to a separate local executor. The Runner owns the ingress listener and the grant ledger under its existing `runner.lock`. The lane continues to use its normal interactive adapter and Seatbelt policy. The executor owns the operation and its credentials.

## Configuration and activation

Omit `[runner.isolated_operation]` to disable the interface. An enabled instance requires all nine fields shown below. This example uses a synthetic fixed `keep-list` operation. Use the actual Runner and executor effective IDs and paths for the installation.

```toml
[runner.isolated_operation]
lane = "example-interactive"
agent_id = "00000000-0000-4000-8000-000000000001"
operation = "keep-list"
grant_id = "one-time-grant-01"
ingress_socket = "/private/var/run/example-ipc/in/runner.sock"
executor_socket = "/private/var/run/example-executor/executor.sock"
readback_socket = "/private/var/run/example-readback/lock-readback.sock"
expected_executor_uid = 502
expected_executor_gid = 502
```

Add the matching `agent_id` to the named `[[agents]]` entry. Its effective launch mode must be interactive. The runtime binding also checks the authenticated Mesh identity of that lane. Identifiers use ASCII letters, digits, dots, underscores or hyphens, start with a letter or digit and are at most 128 characters.

Place the ingress socket in a physical supervisor-owned directory with mode `0700` and include it only in the configured lane's `lane_write_boundary.lane_unix_sockets`. Include the directory above that ingress directory in `protected_paths` or cover it with a protected ancestor. The Runner publishes a read-only `isolated-operation-owner.json` in that outer directory with `pid`, `uid`, `unique_id`, `pid_version`, `start_stamp`, `lock_dev` and `lock_ino`. The outer directory is supervisor-owned and has no group or world write access. The identity record has mode `0444` and the ingress socket has mode `0600`.

Put the readback socket in a dedicated physical directory owned by the Runner UID and the configured executor GID, with mode `0710`. Include that directory in `lane_write_boundary.protected_paths` or cover it with a protected ancestor. Provide executor traversal through the directory hierarchy. The Runner creates the `0660` socket under its UID and the executor GID. Keep the directory separate from private Runner state and the operator provenance directory. The executor needs access only to the readback socket for supervisor attestation. It has no need for the startup identity record, `runner.lock`, `state_dir` or `observe.sock`.

Each socket path is absolute and physical and fits in 103 filesystem bytes. Keep the executor and readback endpoints out of every lane's Unix socket grants. Use an executor-owned IPC directory with sufficient access for Runner to connect under its own UID. The directories and their ancestors must prevent endpoint substitution by lanes or other untrusted users. The lane profiles protect the endpoints from writes and deny direct lane connections to the executor and readback. The launch guard can validate the configured endpoints before their first bind. Changes to operation settings require a newly admitted startup. A rejected reload preserves the previously admitted snapshot.

## Ingress

Open an `AF_UNIX/SOCK_STREAM` connection, send one UTF-8 JSON object followed by a single LF, then half-close the write side. Read one JSON response through EOF. Limits include the LF. A request is at most 512 bytes and each direction is bounded by an absolute monotonic I/O deadline. The only request keys are `version` and `operation`. Version is the integer `1`. Example:

```json
{"version":1,"operation":"keep-list"}
```

The Runner uses the accepted socket's Darwin `LOCAL_PEERTOKEN` and libproc ancestry to identify the process instance. It requires a fresh pane attested by the interactive delivery journal and the applicable Seatbelt policy on the pane and caller. The physical caller cwd must be under a currently leased worktree of that pane's running attempt. The Runner checks lane and Mesh agent identity, attempt turn, checkout generation, lease identity and expiry against the live process and registry.

The Runner creates `run_id` as a UUIDv4 and inserts the grant consumption in `runner.sqlite` with `grant_id` as the primary key. The commit precedes all connections to the executor. A failed operation, a failed post-commit check and a Runner restart leave the grant consumed. A replay is refused as `grant_exhausted`, including before a fresh pane has bound on restart. An operator must admit a different grant ID for another invocation. Keep the grant ledger with the registry across releases, restores and rollbacks.

Immediately after commit and before connecting, the Runner repeats peer ancestry, cwd and active lease checks. It also checks the held singleton descriptor against `runner.lock`.

## Executor

The executor binds and listens itself after adopting its dedicated effective UID and GID. Darwin captures the listener credentials at `listen()` (`unp_listen`). Start it as its own job when using a service manager. Runner checks Darwin `getpeereid` against both configured IDs before sending any bytes. In a synthetic test with a local stub, pin the actual effective IDs of that stub.

On each accepted egress connection, verify the live supervisor before dispatch or credential access. Record the egress peer's effective UID, PID and PID version from Darwin `LOCAL_PEERTOKEN` and verify the configured Runner UID. Connect to the fixed `readback_socket` with a short monotonic deadline. Require the exact same kernel peer tuple on the readback connection and half-close the write side without sending bytes.

The Runner admits only the configured executor's effective UID and GID from the kernel. A caller with other credentials receives `peer_denied`. Any request byte from an admitted caller yields `invalid_request`. After EOF the Runner verifies that its open singleton descriptor still holds the exclusive lock on the current inode at `runner.lock`. It returns one bounded JSON object followed by LF and closes. A failed lock or identity check yields `unavailable`. Errors have `version: 1`, `ok: false` and an `error` field. A successful response has this exact shape.

```json
{"version":1,"ok":true,"operation":"runner-lock-readback-v1","service_uid":501,"pid":124,"start":"v2:1800000000.123456"}
```

Require that `service_uid` and `pid` equal the egress kernel peer identity and `start` matches the fresh kernel sub-second start stamp for that PID. Reject unavailable readback, bad framing, any error reply or any identity mismatch. `supervisor_peer` implements this check with a 512-byte response limit. Use a distinct unprivileged effective UID for the isolated executor. The synthetic local test uses the stub's actual effective IDs with the same protocol.

On a valid connection the Runner writes one UTF-8 JSON object followed by LF and half-closes its write side:

```json
{"version":1,"run_id":"<uuid4>","grant_id":"<id>","operation":"keep-list","lane":"example-interactive","agent_id":"<uuid>","attempt":"<id>","turn":1,"checkout_generation":1,"expires_at_unix":1800000000.0}
```

Validate the exact schema, version and configured lane, agent and operation. Check expiry immediately before dispatch, and reject a reused run ID. Return one JSON object followed by LF and close the connection. Reply size is at most 4096 bytes including the LF. The reply must contain only sanitized data. Runner returns it as `executor_reply` alongside the trusted `version`, `ok`, `run_id`, `grant_id` and `operation`. Here `ok: true` acknowledges an authenticated handoff with a valid reply. The executor reply reports the operation result.

For the synthetic `keep-list` check, the executor alone reads its credential carrier from a file of mode `0600` in its private directory of mode `0700`. Run the fixed `keep list` invocation with a clean environment excluding `KEEP_TOKEN`, `KEEP_SERVER` and `KEEP_ORG`. Set `--server` to the fixed local loopback stub and specify `--org` explicitly. Omit `--debug`. Protect carrier contents from arguments, environment output, logs, stdout, replies and Mesh. No bearer, carrier path, Keep URL or Keep CLI arguments belong in Runner settings or IPC. Any later real Keep authorization is a separate deployment decision.

## Refusals

The ingress response is a JSON object with `version: 1`, `ok: false` and one `error` value.

| Error | Condition |
| --- | --- |
| `invalid_request` | Invalid, ambiguous, oversized or incomplete frame, or unexpected keys or types. |
| `operation_not_allowed` | The supplied operation differs from the fixed operation. |
| `binding_missing` | No fresh, live interactive pane binds to the peer. |
| `binding_ambiguous` | The process chain matches multiple bindings or cwd matches multiple leased roots. |
| `lane_mismatch` | The bound lane or authenticated agent ID differs from the configured identity. |
| `binding_inactive` | The attempt, Seatbelt policy, lease, turn or checkout generation no longer qualifies. |
| `cwd_outside_checkout` | The peer's physical cwd is outside its leased worktrees. |
| `peer_changed` | The kernel peer identity, process lineage or cwd changed during verification. |
| `grant_exhausted` | The grant ID already has a committed consumption record. |
| `executor_uid_mismatch` | Executor listener UID or GID differs from configuration. The connection closes before any request bytes are sent. |
| `unavailable` | The Runner cannot complete a required check or the executor transport or reply is unavailable. The durable ledger determines whether the grant was consumed. |

Run the local Darwin checks with `PYTHONPATH=src:tests python3.12 -m unittest test_isolated_operation test_launch_guard test_artifact_peer`. The test executor returns a synthetic JSON reply and uses no credential.
