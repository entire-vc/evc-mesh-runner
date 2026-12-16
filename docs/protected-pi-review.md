# Protected Pi operations review

The enrollment covers one review lane, task, typed Result, reviewer and Google
profile. The current review gate and task route generation must still match.

## Stage and verify

Use the signed install plan and the dispatch admission described in
[Mini supervisor write boundary](mini-supervisor-write-boundary.md).
Stage the bridge in a versioned, root-owned directory under the same protected
installation. Copy the tracked top-level Python files whose names match
`[a-zA-Z0-9_-]+\.py` and `scripts/neurohub-cli` from the exact published bridge
commit into that flat directory. Set `neurohub-cli` to mode `0555` for the board gate protocol probes. Set
Python modules to `0444`. Keep the files and directories root-owned and free of
writable groups and ACLs. The protected adapter's
configured executable must resolve to that exact `neurohub-cli` entry. Runner
starts it with the pinned Python in isolated mode.

Compute the bridge digest from its contents with the installed Python.

```sh
python3.12 -I -S -B - "$bridge_dir" <<'PY'
import hashlib
import json
from pathlib import Path
import sys

members = {
    p.name: hashlib.sha256(p.read_bytes()).hexdigest()
    for p in Path(sys.argv[1]).iterdir()
}
print(hashlib.sha256(json.dumps(members, sort_keys=True).encode()).hexdigest())
PY
```

Build the root-owned `0444` projection at
`/private/var/db/mesh-runner/pi-review.json` using these fields.

| Fields | Source |
| --- | --- |
| `version`, `harness` | `1`, `pi` |
| `task_id`, `result_id`, `lane`, `reviewer_id`, `profile`, `reviewer_family` | Exact typed gate receipt |
| `route_generation` | Exact `record.switched_at` string of the persisted task route, also reported as `RES_TASK_ROUTE_GENERATION` by the board gate |
| `dispatch_plan_sha256`, `boundary_sha256` | Signed installation plan digest and effective lane policy digest |
| `runner_release`, `runner_state` | Physical paths in the current dispatch admission |
| `bridge`, `bridge_sha256` | Physical bridge entry and flat bundle digest |
| `python`, `node`, `entry` | Objects with physical `path` and `sha256` fields |
| `pi_version` | Output of the pinned Node running the pinned official Pi bundle with `--version` |
| `board_gate_root`, `receipt_root` | Physical directories in the signed policy's protected inventory |
| `mcp` | Canonical `evc-mesh` server name, pinned `wrapper`, `binary` and Mesh route activation file `proxy` objects, pinned IPv4 loopback `port`, and the registry's nonsecret `env` |

Verify the catalog revision and the persisted task route independently. If the
route has yet to be issued, keep the projection inactive until an authorized
operator can read its generation without opening paid access. Preserve the
host's canonical role render. The bridge checks the registry command
and environment against the projection before it delegates to the existing Mesh
lease proxy. The supervisor owns the server checkout, which cannot coexist
with a legacy local writer binding. The package root that contains the Pi
bundle, the Python runtime, and the delegated files must be in the protected
inventory or an immutable root-owned installation.

The provider-free fixture exercises the ordinary bridge entry, real Pi,
the stdio lease proxy, and the filesystem profile. It uses a local model
response fixture and installed native assets. The Mini activation needs a
separate readback of its own assets, projection, protected paths, and an
independently approved route. Keep the route held until those checks pass.

## Roll back

First withdraw the Pi projection while keeping the signed lane boundary
active. The exact review will be held. Restore the previous adapter config and
Runner release through the signed installer and validate the supervisor receipt
and readiness checks from the boundary runbook. Leave the review held until a
new authenticated projection matches the installed release, plan, and assets.
