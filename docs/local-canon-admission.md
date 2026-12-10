# Scoped admission of a local canonical repository

An operator can register a local bare canonical repository separately from the forge
inventory. It grants no lane-wide permission. Each admission is limited to one lane,
task, existing waiting attempt and wait generation. Mesh repository access and forge
credentials continue to govern forge repositories.

## Register the source

Choose a stable UUID for the canonical source and store it on that bare repository:

```sh
git -C /srv/canon/workspace.git config --local mesh-runner.localCanonIdentity "$SOURCE_ID"
```

Add this top-level table to the operator's Runner config, then restart through the
normal activation procedure so both the running and fresh config agree:

```toml
[[local_canon_repositories]]
name = "workspace"
base = "/srv/repos/workspace"
canonical = "/srv/canon/workspace.git"
identity = "d74266e5-4fc6-4470-867b-6315196592ab" # the UUID stored above
remote = "origin"
branch = "main"
max_slots = 4
```

The base clone's raw, effective fetch and effective push origins must all resolve to
exactly that absolute local canonical path. The source must be bare and carry the
matching UUID. Source replacement, config drift, changed origins and conflicting
pool specs refuse admission. A local source cannot reuse a forge inventory name or
base clone. No `provider`, `host` or `project_path` is assigned to it.

## Admit one waiting attempt

Read `task_id`, `attempt` and `wait_generation` for the current waiting attempt from
`mesh-runner status --config "$CONFIG"`. Use its configured lane name and a fresh UUID as the request ID:

```sh
mesh-runner admit-workspace-repo --config "$CONFIG" --local-canon \
  --agent "$LANE" --task "$TASK_ID" --attempt "$ATTEMPT_ID" \
  --wait-generation "$WAIT_GENERATION" --repo workspace \
  --request-id "$REQUEST_ID" --ttl-seconds 300
```

The CLI validates the source and publishes a private immutable request; it never
leases a workspace. The owning Runner tick revalidates ownership, source, full
inventory, pool and generation before committing the binding and writable path.
It refuses active writers, stale/foreign attempts and unregistered sources.

A normal WAIT may already have returned every lease, with its checkpoint journal
in `released` phase. Admission restores that exact journal through the ordinary
workspace restore protocol before attaching the new repository; no manual lease
or journal changes are needed. The journal must account for every existing path
and remain permitted by the current Mesh inventory and this attempt's bindings.
The restore preserves staged, unstaged and untracked work. It uses the ordinary
session/path-migration verdict, and keeps the WAIT and its generation unchanged.
Revocation supports the same suspended state. A later WAIT may return the restored
leases again; ordinary resume restores the expanded inventory.

The JSON response contains `request` and, once processed, `receipt`. Repeat the
same command with the same scope and request ID to read its receipt without a
second lease or deadline renewal. Reusing an ID for another scope is refused.
The private spool is `state_dir/local-canon-admission/<lane-hash>/`; its receipt
records `status`, request and binding IDs, lane/task/attempt, generation, source
digest, canonical UUID/path, base, pool and the created workspace path.
`admitted` is the successful status. CLI exit zero alone means submission only.

The additional path travels through ordinary resume and workspace issue. It is
revalidated at launch, survives restart and checkpoint restore, and is never added
to the lane's Mesh repository list or another attempt's inventory.

## Authorize owner handback

After Mesh assigns the task back to its original lane, an operator can authorize
the next ordinary work attempt to adopt one saved local-canon checkout. Use the
completed source attempt from the ownership checkpoint, its original active
binding ID and the SHA-256 digest of the saved `manifest.json` for that repository.
Read the journal and manifest without editing them. Submit a fresh request ID.

```sh
mesh-runner admit-workspace-handback --config "$CONFIG" \
  --agent "$LANE" --task "$TASK_ID" --attempt "$SOURCE_ATTEMPT" \
  --repo workspace --binding-id "$ORIGINAL_BINDING" \
  --checkpoint-sha256 "$MANIFEST_SHA256" --request-id "$REQUEST_ID" --ttl-seconds 300
```

The `handback_authorized` receipt confirms the scoped request. The ordinary task
start checks the owner, original binding, source identity and journal again,
then consumes the request for one new attempt. The request ID becomes the new
binding ID. The runner compares the admitted digest with the exact bytes it
uses for restore, including after a start was parked for space or a free slot.
The original snapshots remain available and the forge checkouts still pass
their usual admission checks. Repeat the command with the same
request ID to read its receipt without renewing the deadline or creating
another binding.

After the first handback, subsequent returns from review can proceed automatically.
When the author leaves for review, the runner records the active binding and the
SHA-256 of the checkpoint manifest. When Mesh returns the task to the same author
lane in a work status, the runner consumes a new one-shot admission for that exact
snapshot in the same transaction that adopts its journal and creates the next
binding. This leaves the original manual grant and its receipt intact. The review
lane uses its own working copies. A revoked binding, a changed source or snapshot,
an active source writer or a maintenance hold prevents automatic adoption.
Use the operator request above for the first handback and for older checkpoints
without the recorded review transition.

An ownership snapshot captured before scoped admission can return through the
ordinary work or review start when the lane still admits the same registered
local clone through its legacy configuration. The runner verifies the current
grant, registered source and original snapshot before transferring the journal.
An explicit Mesh repository ACL takes precedence over that lane configuration.

## Revoke the binding

Use the binding ID from the successful admission receipt, a fresh request ID and
the attempt's current wait generation:

```sh
mesh-runner revoke-workspace-repo --config "$CONFIG" --local-canon \
  --agent "$LANE" --task "$TASK_ID" --attempt "$ATTEMPT_ID" \
  --wait-generation "$WAIT_GENERATION" --repo workspace \
  --binding-id "$BINDING_ID" --request-id "$REVOKE_REQUEST_ID" --ttl-seconds 300
```

Wait for `status: revoked`. Revocation atomically removes only the bound path
from this attempt and leaves its slot `held`, without deleting files or changing
staged work, other repositories or another task's leases. A restored active
checkpoint entry for that binding is removed from the live journal; checkpoint
files remain. Retrying the revoke ID returns the same receipt. Revoked bindings
cannot be reused for another scope.

## Interrupted admission

An intent written before lease acquisition prevents accidental ordinary launch
until reconciled. A crash before receipt publication replays the original request
and adopts only its own lease. A recorded `failed_preserved` receipt stays immutable.
After fixing its cause, submit a fresh admission request ID with
`--binding-id "$BINDING_ID"` to recover that exact intent in the same scope and
generation. Otherwise revoke the intent with the current generation; this also
preserves any acquired slot. A stale generation cannot publish an additional path.
Keep the registry and source intact until bindings have been revoked.

An interrupted WAIT restore retains a separate intent bound to the exact source,
binding, wait generation and checkpoint inventory. Only that scope can finish it;
completed checkpoint replays are read-only on retry. A changed generation cannot
publish restored paths or an additional binding. Ordinary resume can still recover
the original checkpoint journal. Arbitrary partial journals without this restore
intent remain refused.
