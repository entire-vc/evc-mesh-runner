# Cross-host transfer of a waiting native lane

Use binding version 3 to move an interactive Codex or headless AGY lane from a
shared Runner to a dedicated Linux Runner and return the pending work.
Install the same release with the selected route's version 3 support on both
hosts. Record its full source commit, the launcher digest, the native CLI
executable digest and version, and the reviewed nonsecret configuration digest
for each receiving inventory. Keep each prior
release and configuration as an installation rollback anchor. A release
without version 3 support must stay stopped while a transfer fence or grant is
in force.

## Prepare the hosts and transfer contract

1. Confirm with the service and identity owners that both endpoints use the
   same Mesh actor and native account. For Codex, also use the same Codex profile. Record the actor UUID
   through the authenticated agent identity endpoint before stopping the
   source, and through the independently issued target grant before starting
   the target. Record the pending task, attempt and native session IDs and their
   active waits and worktree or checkpoint inventory. Include existing server
   wait edges and verify the stored harness of every pending attempt. Resolve
   running or unresolved attempts before exporting.
2. Keep the dedicated UID/GID, supplementary group pin, private HOME, native
   directory, state and independently provisioned credentials. Provision its
   own private profile and pool at the original canonical absolute cwd and
   pool paths. These directories and their Git bases live on the dedicated
   host. Check the owner and mode (`0700` for the profile and pool), ancestors,
   ACLs and canonical paths. Review the existing service sandbox, repository
   access and write policy against those paths. Keep the canonical path binding, isolation and egress
   policy in force.
3. Provision a separate empty root-owned `0444` lock file with root-owned,
   non-writable-to-others ancestors on each host. Pin the path, device and
   inode reported on that host and name its path as the lane's `writer_lock`
   in the Runner config. Keep both anchors through return. Each kernel lock
   excludes competing local supervisors. Across hosts, the source registry
   fence, reviewed retirement seal and exact destination grant enforce the
   order of writers. The service owner must account for native children, tools,
   MCP processes and launchers that can outlive a supervisor.
4. Start with the [capsule binding fields](runtime-identity.md#state-and-verification-limits)
   and the explicit source and target UID, GID, groups, HOME, state and native paths
   and their config receipts. Set `version` to `3`. Replace the version 2
   `writer_lock` binding field with `writer_locks`, containing `source` and
   `target` objects, each with `path`, `device` and `inode`. Set
   `shared_endpoint` to `source`. Use a new transfer UUID and the sorted
   exact pending task UUIDs. Have the other operator verify the binding and
   each digest over the approved channel. For AGY use `harness=agy`,
   `launch_mode=headless`, `account_ref=agy/<account>`, an empty `codex_profile`
   and the canonical `.gemini` directory as each `native_home`. The current
   shared configuration may route its waiting attempts through an AGY alternate.
   Both receiving inventories must configure the transferred lane as the sole
   bound route. Pin the changed full shared inventory digest when returning to
   it with AGY as the primary route.
5. Pre-stage only the selected lane's reviewed worktree/checkpoint data,
   Git objects and required base commits, using private storage and the
   canonical path layout. Inventory and verify the selected byte digests,
   checkpoint manifests, ownership, Git worktree admin links and base refs
   on both sides. Take the final copy/readback after the old native writers
   have stopped. Keep the original copies sealed for return. The transfer
   commands carry scoped registry rows and selected native session files. Move
   worktree checkpoint files separately. Exclude the shared Runner and native
   account databases, HOME, native configuration, credentials, hooks and
   sockets from the transfer.
6. On the stand, verify a nonsecret session using the released Runner, the
   exact native executable and launcher, and the intended account class and
   storage layout at both ends. For AGY, use independently provisioned
   profiles and the reviewed launcher with `--no-server`. Create a throwaway
   conversation with `--print` and record its `conversation_id` from the
   `--output-format=stream-json` result. Move its quiescent database through
   the capsule below. On each receiver, resume with `--conversation <id>`
   and check that the successful result reports the original ID and retains
   the prior conversation context. Repeat after returning the session. In
   an empty receiving profile, verify that the same invocation refuses a
   missing database. Record the binary and launcher digests, the two positive
   results and the refusal. Synthetic fixture results alone are insufficient
   to authorize a live lane transfer. If the stand needs an account-wide
   store, leave the live transfer fenced pending a reviewed scoped procedure.
   Verify that HOME and AGY_HOME resolve to the bound native path and that the
   launcher respects the local storage and explicit conversation argument.

## Shared observers and a fresh Codex start

Pin `actor_id` to the authenticated Mesh agent UUID in the version 3 binding.
This is required for a populated `gmail_registration` table. The snapshot
checks the exact schema and refuses a registration tied to the lane name,
actor UUID or a task in the lane's attempts or marks. A queue manifest must
be the canonical `__runner__ / __queue__ / manifest` record with valid
requests and terminal IDs. A request owned by a selected task, a lane queue
intent or a pending Gmail or queue wait blocks transfer. A foreign request
can observe the moving actor and stays with its original observer. Both
registries remain local. Reconcile unknown populated tables, shared guards
and unresolved ownership before proceeding.

Use the following option only with explicit approval for a clean start from
Mesh. It covers a pending set consisting entirely of AGY attempts with
completed turns. Use `harness=codex`, `launch_mode=interactive`, the reviewed
`account_ref=codex/<account>` and the nonempty `codex_profile`. Add
`fresh_sessions` as a JSON object mapping **each waiting attempt UUID to its
original AGY conversation UUID**. Compare every pair with the stopped
registry and the sorted `task_ids`. Keep the original databases on the
shared host. Both endpoints need independently provisioned Codex homes and
the same approved profile. Check the effective `CODEX_HOME` against each
`native_home`. The source may have AGY and Claude alternates before the
move. Each receiving configuration must use the single interactive Codex
route with no alternates, task routes, API opt-in or chat.

Use the standard commands below in both directions. For each new export
create a native manifest with these five fields.

| Field | Value |
| --- | --- |
| `version` | `1` |
| `cli_version` | Reviewed Codex CLI version |
| `codex_sha256` | Reviewed executable SHA-256 |
| `metadata_sha256` | Digest returned by this export |
| `files` | `[]` |

The empty native capsule still binds the metadata, executable and transfer.
Verify that staging preserves task and attempt IDs, wait JSON including
edge and target condition, turns, workspace paths and checkpoint journal.
The staged attempts must be `waiting` with `harness=codex` and an empty
`session_id`. Verify checkpoint bytes separately for every repository.
On the first real wake, the Runner starts Codex with the current Mesh task,
wake text and any restored checkpoint context. Confirm that the other
attempt stays waiting until its own event. Keep the original Mesh edges
throughout the transfer.

For return, retain the exact `actor_id` and `fresh_sessions` map and pin the
revised shared inventory with the single Codex route. Return is supported
while **all** selected attempts remain waiting with empty session IDs and
unchanged waits, turns and wake text. A successful idle card poll may add
`errors: 0` to a wait that had no error counter. Return preserves that
observation and rejects other wait changes. The returned attempts also start
fresh on Codex. Once any wait fires or a session starts, stop and obtain
a separately reviewed handover for the new state.

## Quiesce and move forward

1. Pause the selected source lane and close receiver admission under the
   service owner's approved compare-and-swap procedure. Keep the target
   stopped. Drain the shared Runner to the supported offline point and stop
   it, including any independently announcing process. Its state lock is
   needed for the offline commands. Check that the service UID owns the
   state directory and that group and other users have no write permission.
   Record the last old controller heartbeat and the old `runner_id`.
   Reconcile detached writers separately.
2. Run each operation as `mesh-runner lane-transfer <operation>` using the reviewed `--binding` and
   `--binding-sha256`, running as that endpoint's service UID. Use private
   directories and a new filename for each export. On the source run
   `fence-source` first. Version 3 checks the selected scope before the first
   fence. Then run `observe-source --contexts "$contexts" --contexts-sha256
   "$contexts_sha" --output "$observation"` and review the private tmux and
   process inventory. Run `export-metadata --output "$metadata"`. Build the
   [native manifest](runtime-identity.md) from that metadata digest and the
   selected private session files. Record every byte count and SHA-256.
   For an AGY conversation, cleanly stop every process that may write its
   database, including a shared native server if used by the source. Check
   that no WAL, SHM or rollback journal remains. Preserve all retained copies
   until the owner has reconciled any sidecar or unexpected writer.
3. On the source run `export-native --output "$native"` with
   `--manifest "$manifest" --manifest-sha256 "$manifest_sha"`. Relay the
   metadata, manifest and native capsule through the private transport. Run
   `stage-metadata --capsule "$metadata" --capsule-sha256 "$metadata_sha"`
   on the target. Run `stage-native` with the manifest arguments, plus
   `--metadata "$metadata" --capsule "$native" --capsule-sha256 "$native_sha"`.
   Run `verify-native-stage` with the manifest arguments,
   `--metadata "$metadata" --native-sha256 "$native_sha"`.
4. On the source run `retire-source` with the manifest arguments,
   `--native-sha256 "$native_sha" --output "$seal"`. Verify the retirement
   receipt and securely relay the seal. Preserve the binding, manifest,
   native digest and seal on both hosts for return.
5. Start the shared Runner with the transferred lane removed from inventory.
   The restart closes the old announcement client for that actor and restores
   service for the other lanes. A paused lane would still announce. Check the
   reduced inventory and that unrelated lanes are ticking and their waits
   remain intact. The fleet-wide interruption lasts from the shared drain to
   the reduced-inventory restart. The dedicated host can stay stopped while
   the old actor's lease finishes expiring. Do not remove any other lane.
6. Obtain a server-side controller readback with server time for the same
   actor. Verify the last old `runner_id` heartbeat stopped advancing and
   that the old active lease is gone or its recorded expiry has passed on the
   server. The Runner announces every 60 seconds and the server lease is 120
   seconds. Use the authoritative controller record, since a local timer or
   a disabled receiver alone cannot establish expiry. Only after the
   identity owner accepts the stopped writers, transferred waits and expired
   lease may identity operations proceed. Restore remote receiver admission
   and provision the target grant through the identity owner's approved steps.
7. With the target service still stopped, run `activate-target` with the
   manifest arguments and `--metadata "$metadata" --native-sha256 "$native_sha"
   --source-seal "$seal" --source-seal-sha256 "$seal_sha"`. Start the one-lane
   target with the pinned config. Read back the live config receipt, actor,
   UID and waits. Check the first event against the bound resume or fresh
   start policy. The source remains retired with its waiting rows intact.

## Return the pending sessions

1. Before initiating return, reread the exact pending attempt set. This
   procedure returns the still-pending native sessions with the original
   task/attempt IDs, session IDs, checkpoint paths and account. A completed
   or replaced native session needs a separately reviewed handover.
2. Pause and drain the dedicated Runner, close remote admission under the
   approved procedure and stop its service and other announcers. Observe
   native quiescence. From the first binding create a new transfer UUID and
   swap the two endpoint objects and their two lock objects. Set
   `shared_endpoint` to `target`. Update only the receiving config digest
   if needed, using the reviewed full shared inventory with the lane restored.
3. On the dedicated host run `fence-active` with `--previous-binding` and
   `--previous-binding-sha256`, then export metadata and native bytes as
   above with a new manifest. Verify the retained and incoming workspace
   checkpoint material before bringing it into the original layout. For
   unchanged checkpoint bytes, use the retained verified copies. Shared
   state and other lanes stay in place.
4. Drain and stop the reduced shared inventory to take the shared state lock.
   On the shared endpoint use `restage-metadata` and `restage-native` with
   the same arguments as their staging counterparts plus
   `--previous-binding`, `--previous-binding-sha256`, `--previous-manifest`,
   `--previous-manifest-sha256`, `--previous-native-sha256`,
   `--previous-seal` and `--previous-seal-sha256`. These commands verify
   the exact retired baseline and the new capsules before replacement.
   Verify the native stage, retire the dedicated source with the new manifest,
   and relay its new retirement seal as in the forward path.
5. Verify the dedicated controller lease expired on the server. Coordinate
   any required credential reissue and receiver compare-and-swap with the
   identity owner. Keep the dedicated source retired. Activate the shared
   endpoint with the new seal, then start the shared inventory including the
   returned lane. Compare the actor, active waits and config receipt and check
   the unrelated lanes. Plan the shared drain after staging inputs and timing
   the lease gate to limit the shared maintenance window.

## Recover a failed transfer

A refused stage or activation leaves the destination fenced. Preserve the exact
reviewed inputs and the old retirement seal. Recheck the local state and repeat
the failed operation with the same transfer ID and digests after correcting
the input or recovering the missing file. Native restage can resume an exact
partial publication from its durable intent. Repeated activation verifies
the same grant before ordinary work changes the snapshot. It cannot rewind
later progress. If a global guard or any other authenticated baseline entry
has changed, leave the fence in force and reconcile with its owner.

If return stalls while the shared service is stopped, the reduced inventory
can serve its other lanes with the transferring lane still excluded. Take the
shared state lock again to resume the offline return. Before any source fence
has been installed, the previous source inventory may be restarted under the
owner's original admission controls. After fencing, complete or retry the
reviewed transfer. There is no general unfence or recovery by reinstalling an
older release, editing SQLite or restoring shared state.

## Reproduce the offline check

Run the local SQLite checks as an unprivileged user with Python 3.11 or newer.

```sh
PYTHONPATH=src:tests python3 -m unittest -v \
  test_lane_transfer.ScopedSnapshot \
  test_lane_transfer_cli.TransferCommands.test_version_three_checks_the_source_before_installing_a_fence \
  test_lane_native_return.FreshRoundTrip \
  test_lane_transfer.SourceFence.test_clean_codex_start_delivers_the_wake_without_a_checkpoint
```

The round trip checks two waits, ten checkpoint rows, 58 neighboring lanes,
one foreign Gmail registration and a queue manifest. Verify the empty native
payload, unchanged foreign rows, refusal of a changed wait and closed writer
admission during staging. Record the release, command output and test count.

On Linux with Python, Git and tmux installed, run as root in a disposable
network-disabled container. The test provisions protected local anchors and
runs the two endpoint workers under UIDs 1000 and 61027.

```sh
PYTHONPATH=src:tests MESH_RUNNER_REQUIRE_TMUX=1 \
  python3 -m unittest -v test_lane_cross_host
```

The six tests exercise forward and reciprocal paths through the public
commands. The fresh Codex cases check both original waits, two dirty Git
checkpoints and one start per event with the selected profile. The suite
checks repeated event observation, supervisor reconstruction and exact
retry after a refused activation. The simulated
controller expiry verifies that the reduced inventory refreshes its 58
remaining leases and leaves the removed actor's lease to expire. Use an
authoritative server readback at the real cutover.
