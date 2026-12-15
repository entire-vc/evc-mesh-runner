# WAIT workspace suspension

`runner.workspace_wait_release_minutes` defaults to zero (disabled).
`[[agents]].workspace_wait_release_minutes` overrides it for a scoped canary;
for example global zero and one agent 30 enables only that agent after 30 minutes.
Zero or negative values disable new suspensions. Configuration is read once
when the command starts; this requires a controlled runner restart, not SIGHUP.
Disabling capture does not disable safe restoration of existing checkpoints. Long-standing WAITs return workspace leases, after their entire
writer process group has disappeared. A PID start-time mismatch is not proof
that a group is stopped. Manual/human wait conditions are unchanged.

Which waits give the lease back: `card`, `decision`, `merge` (the runner runs the
merge gate itself from `merge_command_cwd`, never in the task tree), `mr` on the
`merged` contract (only the MR state is watched), and `time` waits whose deadline
is at least the threshold away. `pipeline` waits, `mr` waits that watch CI
(`until=change|success`) and `mr` waits with no readable contract keep the lease.
A released `merge`/`mr` wait keeps polling and runs the gate unchanged; on wake
the workspace is restored from the checkpoint like any other released wait.

The same opt-in threshold applies to a stopped `ready` attempt while it still
owns Git leases. A maintenance pass observes it at most once per
two minutes, independently of admission: operator/quota pause, memory,
full concurrency, authentication, checkout and standing review holds do not
prevent lease return. Its hold clock starts at the first ready maintenance
observation or refused admission, is bound to the exact attempt and survives
restart. Ownership reads begin only after that threshold. Only a successful
harness start clears that clock; a passing start gate followed by a fresh human
refusal does not restart it. After the threshold, a fresh
ownership check and the existing writer-group, inventory and disk-budget checks
must all succeed before checkpoint/release. The attempt stays `ready`, with its
original WAIT and human/start gates intact; no harness is started by release.
Ordinary admission must later succeed before the existing checkpoint restore
path can resume work. Disabled policy, uncertain ownership, live writers or an
unverifiable checkpoint retain the source leases. The addressed emergency CLI
remains restricted to `waiting` attempts.

When changing the clone behind an existing pool name, drain the old leases
before switching bases. To carry retained leases across a switch, keep their
old clone admitted as an explicit `pool_alias_of` the configured primary.
The owner may checkpoint the stopped lease from that alias only if both
clones still identify the same configured project and the old Git admin and
worktree links agree in both directions. After verifying the checkpoint it
retires the old checkout, so normal restore can create a checkout of the new
clone at the original path. New leases use the current primary throughout.
Keep the old clone and its checkpoint refs available until the snapshots that
use its object store have been retired.

Checkpoints live beside the pool in `checkpoints/<owner>/<random-id>` inside a
0700 directory. The manifest, index and bundle are 0600. Snapshot contents are
never printed. All tracked, staged, unstaged, untracked and ignored filesystem
data is included; symlinks are preserved without following them, as are file
and directory permissions. There are no guessed cache exclusions. A stash
commit created without modifying the checkout carries staged-only git blobs
into the bundle. Snapshot refs and checkpoint files remain for recovery until
checkpoint garbage collection (below) removes them.

A repository nested in an untracked path (a CI job's source checkout kept as task evidence, a cloned
fixture, a vendored repo) is opaque data, not an error: the directory is stored whole, its own `.git`
included, and put back byte for byte (contents, modes, symlinks, empty directories). Nothing inside it is
left out as a regenerable cache. Its inventory entry is marked `repo`, and only beneath such a root may a
manifest name a `.git` component. A nested repository is capped at `max_nested_bytes` (default 256 MiB,
counted per repository); over the cap the capture fails with
`checkpoint: nested repository <path>/ holds more than <limit> bytes ...`, the lease is retained and the
failure takes the usual suspend retry/quarantine path. The bytes also count toward the disk budget below.
A gitlink (submodule) path is not covered by this: configured one-level submodules keep their own
bundle, and a populated gitlink without matching `.gitmodules` metadata still fails closed, naming the path.

The manifest records HEAD, configured upstream base SHA, original branch,
workspaces, launch cwd, native session, harness and full WAIT condition. The
filesystem inventory hashes contents, modes and symlink targets. A scratch git
repository must reconstruct matching HEAD, staged diff, unstaged diff, status
and filesystem inventory before a lease may be released. The source is checked
again after this replay. Historical stage-0 gitlink placeholders are supported
only for UTF-8 paths (including newlines), when absent or empty real directories
with no symlink ancestors, no
.gitmodules in HEAD/index/worktree, no effective submodule configuration and no
per-worktree/shared modules metadata. Their external repository OIDs survive
in the parent bundle/index; no external repository data is claimed saved.
Non-UTF8 gitlink paths, staged deletion/replacement of HEAD gitlinks,
populated or configured submodules (including dirty/untracked work), split indexes,
special files and unverifiable states retain their leases.

Capture reserves enough available disk for the complete filesystem copies and
git object store, plus 512 MiB. Scratch replay and wake replay check their own
budgets too. Available space uses `shutil.disk_usage` (the unprivileged
`f_bavail` value). APFS file clones reduce actual allocations; the disk estimate
stays conservative and also covers portable copy fallback. Low disk fails
closed before release, rather than allocating unbounded copies or increasing
the pool. Incomplete temporary captures are removed; published snapshots are
deleted only by the opt-in garbage collection below.

The durable journal phases are `verified -> releasing -> released -> restoring
-> restored -> active`. Source cleanup occurs only after verified publication.
A restart finishes an interrupted release without touching any newer occupant
of its old slot. Wake obtains fresh leases and verifies every expected
repository before admitting a writer. Failed restoration retains its lease for
retry. Re-entry into `restored` never overwrites subsequent changes. Multi-repo
partial capture cannot omit a repository from the resumed attempt.

Wake starts a fresh native session even if the same slot pathname was reused:
cwd migration cannot be assumed. Its prompt includes previous session id,
workspace paths, HEAD and WAIT target; current leased paths come from the
ordinary first prompt. Once active, ordinary resumes retain that new session.

## Slim snapshots and the size budget

A snapshot stores only what the repository cannot give back:

- `tree/` holds the delta against HEAD: changed and untracked files (manifest `delta.files`),
  the paths deleted from the worktree (`delta.deleted`) and empty untracked directories
  (`delta.dirs`). Restore checks HEAD out, applies the delta, puts every recorded file mode back and
  compares the full fingerprint, so the result is byte-for-byte the captured state.
- git-ignored files and directories (`ignored` in the manifest) and untracked files above 16 MiB are
  left out: logs, caches and build output regenerate. A restored workspace does not have them.
- `commits.bundle` carries `base_sha..HEAD` (plus the staged-index stash), with `base_sha` as its
  prerequisite (`bundle.mode = incremental`), or no bundle at all when HEAD is already in the base
  (`bundle.mode = none`). `base_sha` is pinned by `refs/runner-checkpoint-bases/<id>`; a restore into
  a clone that lacks it fetches that ref from the capture source. The manifest records the object
  store the base lives in (`objects`): for a pool slot that is the base clone's, which outlives the
  slot, so verification does not need the slot.
- Capture proves the result before publishing. Every check of a slim snapshot first reads the
  whole pack in `commits.bundle` into a small `.preflight-*` probe (`git index-pack --strict`
  against the durable object store), so a truncated, corrupt or unreadable (missing) bundle is
  refused even when the store already holds every commit it names. At capture, while the source still holds the recorded
  state, the snapshot is then proven in place, without laying a tree out: HEAD's tree and blobs are
  read from the durable object store (`git cat-file --batch`, nothing written) and each blob's
  SHA-256 is compared with what the fingerprint recorded at that path; the replay's layout
  (checkout of HEAD, `delta.deleted`, the delta files over it, the empty directories, ignored and
  excluded paths left out) is predicted and compared name for name; Git's view (HEAD, staged and
  unstaged diff, status) is computed the way the replay computes it, from a freshly initialised
  repository with the stored index over the source tree. Every Git read of the proof (HEAD's tree
  and blobs, config, attributes, the view) runs in that repository, so what only the source
  repository has (`core.filemode=false`, a local `core.autocrlf`, `.git/info/attributes`, for
  example) can neither hide a difference the replay would see nor invent one. The proof reads
  config without `GIT_CONFIG`: that variable redirects only the `git config` command, never the
  replay's checkout, diff or status, so a file named there could hide a user-wide key such as
  `core.symlinks=false` from the proof. What the proof
  does not model is replayed into `.verify-*` scratch as before (a full checkout, removed after):
  a checkout conversion (`core.autocrlf=true`, `core.eol=crlf`, an `eol=crlf`,
  `filter`, `ident` or `working-tree-encoding` attribute), `core.symlinks=false` (links are
  written as files), any config key the proof does not model (allowed by name only: in the
  `core`, `checkout` and `submodule` sections the keys `_CHECKOUT_CONFIG` lists, which are what
  `git init` writes, keys that change no file written, and the few whose values are checked;
  elsewhere the sections no command of the proof or the replay reads, such as `user`,
  `credential` or `safe`, and `include.path`, `init.defaultBranch`, `init.templateDir`. A key in
  `diff`, `filter`, `fetch`, `url` or a section not thought of costs a replay, never a wrong
  acceptance; the log names section and key without the subsection, which may hold a URL:
  `not decided (config core.sparsecheckout)`, `not decided (config url.insteadof)`), a relative
  path Git resolves against the work tree, which is the source for the proof and the scratch or
  restore target for the replay (`core.attributesFile`, `core.excludesFile`,
  `init.templateDir`, and `HOME`, `XDG_CONFIG_HOME`, `GIT_CONFIG_GLOBAL`, `GIT_CONFIG_SYSTEM`,
  `GIT_TEMPLATE_DIR` in the environment: `not decided (relative core.attributesfile)`), any
  conditional include (`includeIf`:
  `onbranch`, `gitdir` and `hasconfig` resolve by the repository that reads the config, and the
  replay's checkout, its fingerprint and the proof read it in different states), a configured
  fsmonitor or an executable `post-checkout`, `post-index-change`, `reference-transaction` or
  `pre-auto-gc` hook (or a relative `core.hooksPath`: these run in the work tree, which for the
  proof is the source, so the proof decides them before its first index read), a changed,
  deleted or ignored `.gitattributes`, a deleted symlink, a tracked path under an ignored or excluded one, a layout
  the replay would refuse, and any mismatch. The replay stays the authority: the proof accepts only
  what the replay accepts, and the runner log says `proof in place not decided (<reason>); scratch
  replay` when it hands over. Submodules are modelled too: the proof makes each submodule gitdir in
  its scratch as the replay makes it (`git init --bare`, the stored bundle fetched with every object
  checked, HEAD, the stored index) and requires the recorded HEAD, branch and refs, and for a
  populated one its staged, unstaged and status read over the source's submodule worktree. The
  superproject's status and diff look into a populated submodule through the source's own submodule
  gitdir, so that gitdir must read like the replay's: the same local config but for `remote`,
  `branch` and keys no status or diff reads, the same `info/exclude`, `info/attributes` and
  `info/sparse-checkout` (`not decided (submodule-config)`, `(submodule-info)`, `(submodule-state)`,
  `(submodule-bundle)`). When the template `git init` copies gives a gitdir nothing Git reads
  (sample hooks, `description`, a comment-only `info/exclude`, no config key of its own), the proof
  makes its submodule gitdirs without it; any other template is copied, as the replay copies it.
  Re-verifying a published checkpoint, compaction and restore always replay. Before this, every capture checked the whole tree out and removed it in the checkpoint
  directory, tens of thousands of file events per suspension of a large repository.
  If the compact form does not reproduce
  the state (clean/smudge filters, `skip-worktree`, a missing base) the full form is kept and the
  manifest says `slim_failed`. A repository with configured submodules takes the slim form too: the
  superproject's delta over its HEAD, and for each populated submodule its own part over that
  submodule's HEAD, which the replay checks out from the submodule's bundle before laying the part
  over it. Git-ignored regenerable paths inside populated submodules (`node_modules` and other
  ignored caches/build output) are left out just like in the superproject (recorded under
  `excludes` / `ignored` prefixed with the submodule path), while tracked and untracked files are
  preserved. During restore, new submodule gitdirs and slim submodule worktrees are assembled in
  sibling staging directories and swapped into place atomically after writing an in-progress replay
  marker; retrying after an interrupted submodule replay overwrites only a provably partial replay
  and still refuses foreign or newer work. The manifest is then version 3, which an
  earlier runner refuses instead of replaying. With only empty submodules it stays version 2. Before
  this every such capture copied the whole worktree and replayed it in scratch (thousands of file
  events per suspension, a clean submodule included). The full form is
  only taken where the worktree can be cloned into the checkpoint directory (same filesystem):
  when the slot lives on another volume a full form would be a real copy of the whole worktree on
  every failure, so the capture fails with `lease retained` instead and the next suspend pass
  retries (the step's usual growing backoff). Each fallback logs one line
  `checkpoint slim fallback: agent=… card=… attempt=… repo=… stage=… reason=… git=… exit=… outcome=full-form|lease-retained`
  (`exit` is the failing Git exit status, `-` when the failure has none; the manifest keeps it as
  `slim_failure_exit`).

Measured on the reference workspace: 135 MB and 48 s before, 1 MB and 4 s after.

Snapshots written by an earlier runner (except those of repositories with submodules, which keep
the full form and are skipped by the migration) are migrated by the gc pass (`compact_checkpoints`, one at a
time, each replay-verified before an atomic swap of the directory; an old one is untouched on any
failure). The capture slot is usually gone by then: the replay borrows the base clone's object store
(the manifest's `objects`, or the pool repository's base clone for a manifest written before it was
recorded). A slim snapshot is never a candidate; every manifest now records `excludes`, empty when
nothing was left out, so a repository that tracks a cache-named directory is migrated once, not on
every pass.

A failed migration is remembered in the store (`checkpoint_compact_failures`: snapshot, reason,
time), so a restart does not reset it: the snapshot is retried after 6 h, the first failure for a
reason is logged as a warning and repeats at debug level. A snapshot whose base is absent from the
base clone, and one whose rewrite saved nothing, are never retried. The entry is dropped with its
snapshot.

4 GB is the budget for all snapshots together. The gc pass
measures them, publishes `mesh_runner_checkpoint_bytes` and `status.json` `checkpoints.bytes`, and
logs an overrun; the monitoring alert `MeshRunnerCheckpointsOverBudget` fires above 6 GiB. Nothing is
evicted to meet the budget: a snapshot is the only copy of a waiting card's uncommitted work.

## Checkpoint garbage collection

Without it, checkpoints accumulate: every later WAIT of a resumed attempt
publishes a new generation and keeps the previous one, and an attempt that
ends keeps all of its generations. The runner removes, from the same
background pass as the ignored-directory cleanup and within its shared time
budget:

- every checkpoint of an attempt that ended (any state other than `starting`,
  `running`, `unknown`, `waiting`, `ready`) more than
  6 hours ago, with its journal row;
- a checkpoint directory no journal row names (a replaced generation) whose
  modification time is older than the grace period;
- `.pending-` capture directories while no capture runs in the process;
- `refs/runner-checkpoints/<id>` and `refs/runner-checkpoint-bases/<id>` in a
  pooled repository once no `checkpoints/*/<id>` directory exists.

A checkpoint of a live attempt is never removed, nor one whose attempt the
store does not know. Decisions and the rename into `.trash-<id>` happen under
the repository lock that capture and journaling hold, so a capture in flight
is never treated as garbage; removal of `.trash-*` is bounded by the pass
budget and continues on the next pass. Refs inside submodule git directories
are not collected. Preview with
`mesh-runner pool --config runner.toml --prune-checkpoints [--checkpoint-grace-hours H]`;
`--apply` performs it and needs the exclusive runner lock. Two runners must
not share one pool root.

## Recovery and rollback

Stop admission before manual recovery. Do not reuse a `restoring` lease or
remove its checkpoint. Repair disk/access/corruption first, then retry using
this runner version; a corrupt snapshot cannot admit a writer.

**Do not roll back the binary while attempts have suspended checkpoints.** An
older runner does not understand the journal and its remembered paths may now
belong to another attempt. Set release minutes to zero, stop admission, restore
all `verified/releasing/released/restoring/restored` attempts with their fresh
leases, persist their new workspaces and reset native sessions, then verify no
such journal phases remain before an older binary can run. If capacity is
insufficient, retain the new binary and snapshots until a safe drain completes.
No deployment or live configuration changes are part of this change.

## Addressed emergency request (not a release policy)

When every workspace is leased to WAIT attempts, an operator can request one
specific WAIT checkpoint without increasing concurrency or changing the timed
release policy. This command only publishes a private local request. The same
owning Runner consumes at most one request per agent tick, after settle/wake
checks and before ordinary admission. It does not launch a second Runner,
write SQLite from the CLI, kill a process, clear a human/manual hold, acquire a
Mesh checkout, or wake the selected attempt. Installation of this code is a
separate owner deployment; an older Runner will leave the request pending.

1. Use `mesh-runner status --config runner.toml` to capture the full attempt ID,
   exact configured agent, full `task_id`, and
   `wait_generation`. Confirm this is the intended stopped WAIT and that
   checkpoint disk reserve is available. Status now includes the attempt ID
   and a generation digest; it does not print checkpoint contents.
2. Generate a new UUID request ID and retain it. Submit, replacing every
   placeholder with that captured identity:

   ```sh
   mesh-runner suspend-wait-workspace --config runner.toml \
     --agent AGENT --task TASK_UUID --attempt ATTEMPT_UUID \
     --wait-generation GENERATION_SHA256 --request-id REQUEST_UUID --ttl-seconds 300
   ```

3. Repeat exactly the same command to read its receipt. Repeating the ID does
   not extend the original TTL. `suspended` proves lease return through the
   checkpoint journal; it does not prove a repair task has started. Check normal
   Runner status and pool ownership for that separately. A pool of 18 WAIT
   leases can return one lease and admit one eligible repair through the
   ordinary scheduler, still subject to all its admission guards.

The deadline is 1–900 seconds, checked before capture and again after remote
ownership lookup. A fresh agent/task/attempt/state and WAIT generation must
match. Generation binds WAIT start (updated timestamp fallback), turn count and
native session; wake-to-another-WAIT cannot reuse an old request. Writer-group,
checkpoint inventory, source-mutation and disk guards are unchanged. Failed or
partial capture returns `failed_preserved`: some successfully checkpointed
repositories may already be released, while every uncaptured repository stays
leased. The existing journal reconciles this on ordinary wake/restore; do not
manually free those leases. A crash after release but before receipt is
reconciled idempotently from released journal rows, including after expiry.

Requests/receipts are immutable 0600 JSON files in private 0700
`state_dir/workspace-requests/<sha256(agent)>/`; contents contain identities,
deadlines and allowlisted status only. The spool is limited to 32 requests per
agent and 4 KiB per file; it fails closed above its scan bound. Keep terminal
receipts for evidence. Archive a terminal request and its receipt together only
after owner review; never remove pending requests or checkpoint inventory to
make room. Malformed, symlinked, expired or stale requests do not authorize
release. An expired request which never ran needs a new reviewed identity and
new request ID, not a force option.

This is an emergency entry path, not prevention of recurrent 18/18 saturation.
Prevention requires the runtime owner to canary and separately enable the
existing scoped WAIT-release policy described above. A 120-minute threshold
can still leave admission blocked until that threshold is reached. Claiming
recurrence prevention requires owner-enabled observation of the ready backlog,
`pool_full` and absence of active work, followed by separate threshold tuning
(or a separately reviewed pressure-release design) if needed. No automatic
pressure-release mode is added here. This command never enables that policy. Rollback is to stop issuing requests; pending requests expire.
Code rollback/deployment remains owner-controlled, retaining checkpoints and
receipts for existing restore obligations.

### Bounded operator cleanup with manifest pins

`pool --prune-checkpoints` and `pool --compact-checkpoints` accept repeatable
`--checkpoint-pin ID:SHA256` arguments. SHA256 is the digest of the exact
`manifest.json` bytes, obtained during the dry run/inventory. Pins restrict the
existing candidate policy; grace periods and safety checks still apply in full.
Use the same pins for dry run and `--apply` (with the Runner stopped and its lock
available). A compacted checkpoint has a new manifest and needs a fresh inventory
before another operation.

IDs must be direct children of one configured owner's checkpoint directory.
Missing/ambiguous IDs, symlink checkpoints/manifests, changed manifests, and live,
unknown or transitional journal references are refused. Validation covers the
whole request before mutation, then repeats under the repository lock; compaction
also checks the manifest immediately before swapping the verified replacement.
An error exits nonzero; a later failure can leave earlier selected checkpoints
processed. Unselected checkpoints, abandoned pending captures, pre-existing trash
and unrelated pin refs are excluded from a pinned prune operation. Cleanup keeps
its existing deadline and can leave newly renamed trash for a later maintenance
pass. Readonly directories are made removable through their already opened,
no-follow directory descriptors.

On macOS file copies call `clonefile` in-process, preserving APFS copy-on-write
without a child process per file; unsupported filesystems use `copy2`. A slim
capture that falls back to a full snapshot retains `slim_failed: true` and adds
`slim_failure_reason`, `slim_failure_stage` and, when a git command failed,
`slim_failure_git`. The stage is where the slim attempt stopped (`capture-plan`,
`capture-copy`, `capture-stash`, `capture-refs`, `capture-bundle`, `verify-setup`, `verify-pack`,
`verify-proof`, `verify-snapshot`, `verify-base`, `verify-fetch`, `verify-checkout`, `verify-overlay`,
`verify-index`, `verify-refresh`, `verify-fingerprint`, `source-recheck`, …); the reason
is a fixed class (`replay-mismatch`, `snapshot-mismatch`, `bundle-invalid`, `base-commit-missing`,
`bundle-base-unavailable`, `git-lock`, `git-object-unreadable`, `git-timeout`, `git-other`,
`other`, …, see `SLIM_REASONS`); the git field is the failing subcommand from an allowlist.
Values come from allowlists only and never include exception text, filesystem paths or
captured command output. Manifests written before this keep their old reason
(`slim-verification-failed` was the catch-all).
