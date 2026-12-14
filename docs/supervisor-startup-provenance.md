# Supervisor startup provenance

`supervisor-startup-provenance-v1` is a local read-only operation served by the
ordinary guarded supervisor. It is off unless the authorized installer provides
a valid private plan projection before startup. The projection and socket grant
require an independently authenticated signed install plan and a host admission.
The host must protect the release, state and socket directories from lane code,
including lanes that share the supervisor UID. The installer must enroll an
operator UID distinct from the service UID and provision the exact socket group.
The host may enroll UID 0 when the supervisor runs as a non-root service.
A host without this boundary keeps the operation disabled.
With the lane write boundary enabled, live readback also verifies the loaded
configuration's digest against its file and rechecks the root-owned dispatch
admission and the effective Seatbelt profiles. After a reload, it also verifies
the accepted SHA pair against the
[root-owned delta projection](mini-supervisor-write-boundary.md#guarded-live-toml-updates).
Configuration drift or withdrawal of the relevant admission returns
`activation_mismatch`.

## Plan projection

The installer puts `supervisor-provenance-plan.json` in the protected supervisor
state directory with mode 0600. The object has exactly these fields.

| Field | Binding |
| --- | --- |
| `version` | Integer 2 |
| `release`, `tree` | Physical signed release path and guarded Python source tree SHA-256 |
| `install_plan_sha256` | SHA-256 of the independently verified signed plan payload. A launch with the lane write boundary requires the same digest in the root-owned dispatch admission and guarded activation binding. |
| `interpreter`, `git` | Exact `{path, sha256}` of the resolved Python launcher and pinned Git binary |
| `runtime` | Exact `{service_uid, cwd, argv_sha256, launch_env_sha256, process_executable_sha256, python_optimize}` from the signed launch binding |
| `operator` | Exact `{uid, gid, directory}` of the admitted peer and physical operator socket directory |

The directory is owned by the supervisor UID and enrolled group with mode 0710.
The supervisor binds `observe.sock` with that group and mode 0660. The complete
physical socket path must fit in 103 filesystem bytes. On a lane-boundary
restart, the supervisor holds the singleton and can remove a stale socket
whose UID, group, mode and inode match and whose listener refuses connections.
For other opt-in launches, the authorized installer reconciles a stale socket
against the activation and process identity. The normal stop removes the
socket it bound.

The argv digest hashes the canonical JSON of `sys.orig_argv`. The interpreter
launcher pin and the kernel-observed executable digest are separate because a
launcher can exec a different binary. The launch environment digest hashes the
canonical JSON object of the fixed names in `_LAUNCH_ENV`, with null for an
unset value. `PYTHONPATH` must select the signed release's `src`. The installer
must set and verify the host's full launch policy. The operation reads the
named launch controls only and never exports their raw values.

Set `runtime.python_optimize` to the intended effective Python optimization
level after applying argv and environment to the launch. The recorder compiles
the modules with the effective startup level from `sys.flags.optimize`. The
operation reports that level and refuses when it differs from the signed
binding or the live interpreter.

## Request and readback

The admitted operator connects to the pinned AF_UNIX endpoint, checks the
supervisor peer against the independently observed activation, then half-closes
the write side without sending bytes. The server authenticates the peer using
kernel credentials. It rejects the service UID even if that identity can
connect. One connection handles one observation. The reply is one ASCII JSON
object with LF, then the connection closes.

- Success has exactly `version`, `ok`, `operation`, `startup` and
  `observation`. The startup object carries the release and binary pins,
  actual startup source paths and hashes for the 13 fixed modules, PID and
  precise kernel start, the digests of canonical argv and the named launch
  controls, effective Python optimization level, physical cwd, Runner version
  and effective startup flag. The observation carries host, time, observer UID
  and service UID. With the lane write boundary enabled, it also carries
  `loaded_config_sha256` for the currently loaded TOML. A live reload retains
  the `startup` object. A restart publishes a fresh startup receipt for the
  new process under the signed plan.
- A refusal has exactly `version`, `ok: false` and a fixed `error` code. A
  missing socket, timeout, malformed reply or changed activation also fails the
  readback.

The authorized observer compares the reply and the registered endpoint with the
signed plan and ordinary supervisor activation. A restart needs a fresh
observation. Source preparation must be false in both the startup receipt and
the running configuration. Withdrawing the plan and restarting through the
authorized installer removes the operation. Record the actual signed release
rollback anchor before installation.
