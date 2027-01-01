# Runtime identity assertion

An operator can pin the identity of an entire dedicated Runner, including its
ordinary child processes. This assertion does not change identities, provision
accounts, sandbox tools, or migrate sessions and leases. It supplements an OS
service configured by the operator to start under a separate unprivileged user.

```toml
[runner.runtime_identity]
uid = 12001
gid = 12001
groups = [12001]
home = "/var/empty/example-runner-home"
source_uid = 12002
```

These are example values, not an installation configuration. All five fields are
required, unknown fields are rejected, and there is no implicit identity drop.
UID, primary GID, and every supplementary group must be nonzero. The expected UID
must differ from `source_uid`. The home must be an absolute canonical path, with
no symlink components. `groups` includes the primary GID and the exact set of
supplementary groups; order is immaterial. Numeric nonzero groups alone do not
prove absence of administrative rights: the operator must audit group privileges.

The launch guard checks real/effective UID and GID, supplementary groups and HOME
before it creates the state directory or takes the state lock. Config loading
checks the same pin before reading referenced credentials. Programmatic Runner
construction also checks before creating its state. Every ordinary start and
resume checks the parent identity before account environment commands, and checks
the resulting child HOME before spawning. `CODEX_HOME` and `CLAUDE_CONFIG_DIR`,
including their defaults, must resolve inside that HOME. A mismatch refuses startup or holds the
task without launching a new writer. Error messages contain no credential values.
Omitting the table retains existing behavior.

## Operational boundary

Use the existing absolute `launch_guard.py --target-release RELEASE --config CONFIG`
entry point from an OS service that already has the intended user, groups and
minimal environment. Run the entire dedicated Runner under that identity. Do not
wrap only the harness in a UID-changing binary: the supervisor must be able to
signal the whole child process group without crossing UID boundaries.

Before enabling it, separately review the concrete service/config/environment
diff, credential names and locations, tool/MCP allowlist, source permissions and
rollback. The assertion does not inspect account identity, sanitize secret
environment variables, close external privileged IPC, constrain remote MCP tools,
or verify credential provenance. Local child processes inherit the OS identity;
tools or helpers able to cross that boundary must be removed or independently
confined. The assertion is not a security boundary against a writable config or a
compromised process.

## State and verification limits

The default singleton lock is scoped to one `state_dir`. It does not prevent
another Runner using a different state directory from starting the same lane.
An optional per-agent `writer_lock` adds cooperative exclusion across state
directories. Both launchers must use the same canonical absolute anchor path
and inode, with supporting code on both sides. The operator provisions this
empty, root-owned, singly linked regular file with mode `0444`. Every ancestor
must be a real root-owned directory without group/other write access, and the
file and ancestors must have no extended ACLs. The Runner refuses an unsafe or
missing anchor; it never creates, writes, truncates or changes its permissions.

Each supervisor independently opens the anchor read-only and takes a nonblocking
exclusive `flock`. It holds that descriptor for the lane object's lifetime,
before adapter/environment setup or pool construction. Initialization failure
closes it. A competing supervisor refuses before initializing that lane. Tick,
spawn and pool mutation admission recheck the descriptor, owning process,
inode, mode, owner and ACL policy. Pool views using another Store retain the
same lock. The descriptor is close-on-exec and is not passed to a harness.
Linux and Darwin are supported; unrecognized ACL interfaces fail closed.

This lock excludes cooperating supervisors only. It carries no contents and
provides no file/exec service or UID-changing operation. It does not stop
children, escaped tools or warm interactive sessions when a supervisor exits.
Disable the old lane, checkpoint it, and prove that all its native writers are
gone before enabling a replacement. A pause prevents new starts; it does not
stop existing writers. Never replace the anchor while a consumer can hold it.
Keep leases and both admission fences on any ambiguous process state.

There is currently no supported cross-state-directory session/lease migration
command. An empty destination state directory does not preserve pending attempts.
Do not copy a shared database or shared home into an isolated consumer, or resume
with an unreviewed manual SQL/path rewrite. A transition with pending attempts
remains closed until a reviewed transfer reconciles attempt/session identity,
worktree paths, checkout and local leases, journals and locks. Rollback must first
stop the replacement, reconcile its state, and only then consider the old launcher.
Keeping both stopped is the safe fallback when reconciliation is uncertain.

The supported preparation contract keeps the exact absolute profile cwd and
workspace paths from the existing attempt/checkpoint metadata. A different HOME
does not imply a different cwd. Native configuration and session storage, Runner
state, and the tmux server/socket must belong to the replacement identity. Retain
the actual account, harness and launch mode. If granting access to the retained
paths also exposes source credentials, another home or privileged IPC, refuse
the transition rather than changing the session, account or cwd automatically.

For preparation, optional `runner.workspace_pool_root` can retain the original
absolute pool root while `state_dir` points to a separate registry. It defaults
to `state_dir/worktrees`. Explicit roots must be normalized absolute paths; no
HOME/variable expansion, alias resolution or directory creation is performed.
Each lane's worktrees stay under `POOL_ROOT/LANE`, and its checkpoints under
`POOL_ROOT/checkpoints/LANE`. The operator must independently restrict access to
those subtrees and configure any required archive path. This option transfers no
rows, leases, ownership or access rights and does not authorize a new writer.

Transfer still needs a durable fence on the old lane, an offline source-owner
stop proof, and a scoped import of pending attempts, native sessions, local
leases and guard state. The state-directory lock alone is insufficient. Driver
exit alone is insufficient for interactive sessions whose tmux windows survive
it. Do not initialize an empty registry against the retained pool as a handoff.

The internal `lane_transfer.Offline` primitive takes the existing state lock
without truncating it, as the non-root owner of canonical state and regular owned
registry/lock files. It can persist an admission fence for a waiting lane whose
recorded process groups have exited and whose checkout releases are reconciled.
Construction of that lane, its ordinary ticks, direct starts/resumes, and pool
lease/restore/issue operations then refuse admission, including on cached objects.
The attempt rows, session IDs, worktree paths and lease tokens remain unchanged.
Repeating the same fence revalidates the prerequisites; another transfer cannot
replace it. Unsettled interactive delivery, checkout/gate obligations and open
maintenance windows also refuse preparation.

While holding that fence, `Offline.snapshot` collects one lane's registry metadata
in one SQLite transaction. It retains all that lane's attempt history, waits,
session IDs, turn/spend marks, events, slots with unchanged lease timestamps,
checkpoint metadata and applicable task-wide restrictions and shared outboxes.
Selected native profile fingerprints identify the authentication holds to retain;
the snapshot does not rebind them to a destination HOME. It also retains harness
start/upgrade holds and the provider outage pause. Another lane's attempt, gate
environment and native profile holds are excluded in the SQL queries before
reading their values. Unknown populated tables, schema columns or shared guards,
unclassified profile receipts, foreign slot/checkpoint dependencies and foreign
task-wide PRE-CHANGE restrictions refuse collection.

Decision outboxes are selected by their recorded lane even after the source
attempt and lane-local marks are gone. The snapshot keeps the exact active or
uncertain-create record, recipient reuse/answered history, and close-refusal gate
keyed to each referenced request ID. Recent-only history and empty source
tombstones survive staging; an unchanged request's consumed close retry is not
refunded. Ownership is filtered in SQL before values enter Python. A selected
source owned by another lane, mixed-lane recipient history, malformed ownership
or invalid request reference refuses preparation instead of copying or dropping
part of the history. Unreferenced request gates and foreign outboxes are excluded;
capsule import repeats the ownership/reference check before destination reads.
Shared rows that changed independently still conflict on staging or return; this
does not authorize overwriting a source outbox after target-side progress.

`Offline.export_metadata` can publish this snapshot as one private JSON capsule,
while retaining the offline lock and source fence. Its explicit binding names
both OS identities, homes, state and native directories, exact pending task set,
account label and native route, retained cwd/pool, code head and declared
launcher/config digests. The interactive Codex route includes its Codex profile.
The headless AGY route requires binding version 3 and an empty Codex profile. Source UID/GID/groups/HOME and state location must match
the exporting process. Publication is atomic and refuses an existing destination;
files are mode 0600 in a canonical owner-only directory. It reads no native
session, credential, configuration, checkpoint payload or source file.

`lane_capsule.read_metadata` requires the full expected binding and SHA-256 from
an independent owner receipt. It checks the receiving process identity and HOME,
capsule ownership/mode/link count, stable file metadata and digest before decoding.
Symlinks, special files, duplicate JSON keys, unknown contract fields and scope or
route drift refuse the read. The account/config/hash fields are explicit owner
assertions; this API does not inspect a login or measure an installed config or
binary. Reading is repeatable and has no import, activation or replay-consumption
side effect. It does not create the destination state directory. A same-UID
metadata roundtrip can test transport but cannot prove separate-UID isolation.

`Offline.import_metadata` can stage that capsule in an independently initialized
target registry while holding its supervisor lock. Opening the offline connection
never initializes a registry or migrates its schema. The initial import supports
one explicitly bound native account and profile scope. It preserves session and task IDs,
waits, turn counts, workspace rows, lease identities and applicable guards. It
rekeys the source authentication profile fingerprint to the bound target native
home, retaining hold generations, wake outboxes and routing retry budgets. An
unresolved authentication hold or another profile refuses export or staging.
Source PID, process stamp and log path are cleared in the staged rows; the
original metadata remains in the capsule. This clearing is not a stop proof.

Staging is one SQLite transaction, with a durable admission fence and a receipt
bound to the capsule and contract digests. Existing lane state, conflicting shared
restrictions, foreign dependencies or schema drift refuse the transaction. An
identical shared restriction may already exist; it is never overwritten. Other
lanes remain untouched. Repeating the operation verifies the staged scope against
the capsule and refuses any intervening state change rather than resetting it.
Staging alone keeps target admission closed, including ordinary workspace operations.

These interfaces do not prove that the target account, native files and retained
paths can resume either session. Native compatibility and quiescence, effective
harness/start-hold validation and reverse transfer for rollback remain necessary
for a supported operational handoff. The activation primitive below enforces
local bindings; it does not establish those operational prerequisites.

`Offline.export_native` and `Offline.stage_native` transport an explicitly
approved list of Codex rollout files while both registries remain fenced. The
version-1 manifest binds the metadata capsule digest, declared CLI version and
executable digest, plus each pending attempt's task ID, session ID, exact relative
rollout path, byte size and SHA-256. It must cover every pending session exactly
once, ordered by attempt ID. Only dated `sessions/.../rollout-...-SESSION_ID.jsonl`
paths are accepted; credential/config files, indexes and directory copies cannot
be selected. Symlink traversal, linked files, ownership drift, writable source
parents and conflicting destination files refuse the operation. Source files are
read without modification; destination files are published mode 0600 under
owner-only directories.

Every file must match its approved digest and a first-line `session_meta` record
whose session ID, cwd and CLI version match the contract. The remaining bytes
are preserved unchanged. This check is not a content audit: rollout history can
contain secrets or sensitive outputs. Independently reviewing the exact selected
contents for allowed transfer is a prerequisite. Do not select actual runtime
files merely because their names or digests match. The executable digest and
version in this manifest are caller assertions, not a measured binary identity
or evidence that that binary supports resuming copied rollouts under another HOME.
No account environment, credential helper or native executable is invoked.

Version 3 bindings for headless AGY use a version-2 native manifest. Its binary
field is `agy_sha256` in place of `codex_sha256`. Each waiting attempt must
name exactly one `antigravity-cli/conversations/<session-uuid>.db` relative to the
bound `.gemini` directory. A quiescent single-file SQLite database must pass
the integrity check and report only that conversation ID in its trajectory
metadata. Python's SQLite build must support `Connection.deserialize`. WAL,
SHM and journal sidecars, shared indexes and account-wide summary databases
are outside this contract. A checkpointed WAL-mode file can retain its original
header. Validation changes only an in-memory copy, and transport preserves the
exact original bytes. The local structural checks and the pinned executable
compatibility check in the [runbook](cross-host-lane-transfer.md) are both required.

Staging requires the matching metadata receipt and admission fence, revalidates
the scoped target registry, and checks the entire native capsule before writing
any file. Publication is atomic per file, not across the list. A conflict can
leave an earlier file staged; the fence remains in place. Retry accepts only
byte-identical private files without replacing them. Reconciliation of a
conflicting file belongs to its owner. The returned `staged_only` result is not
a persisted activation receipt, an interactive-resume result or permission to
start a writer. Exact binary/storage compatibility, including any required
indexes or other native state, still needs a separately reviewed nonsecret test.

`Offline.check_source_quiescence` provides a limited source observation under
the offline lock and exact exporting fence. It binds the pending tasks and
native session IDs, checks explicitly inventoried native process groups, and
queries a pinned tmux executable at an explicit private socket with a minimal
environment and no inherited descriptors. Any pane in the selected lane,
including an idle or dead pane, refuses the observation. Foreign lanes are
observed without mutation. Unknown output, changed socket/binary, unsafe paths,
owner mismatch or changed scoped registry state also refuse it.

The returned `observation_only` result is not a stop receipt or an activation
permission. The caller supplies the process inventory and approved executable
digest; this operation does not establish their completeness or approval.
An absent server, including a stale socket with no server, proves nothing about
another socket, an unlinked server, escaped tools or MCP writers. No process is
signalled, no native file is opened, and the admission fence remains installed.
Independent launcher disablement and complete writer reconciliation remain
necessary before a native handoff. The observation can become stale immediately.

The `mesh-runner lane-transfer` CLI exposes preparation under the same owner
checks and offline locks. It loads no Runner config, account environment helper
or credentials. Every operation requires `--binding BINDING_JSON` and
`--binding-sha256 BINDING_SHA256`. Binding, manifest and context inventory inputs
must be private, single-link regular files in canonical owner-only directories;
their digests must come from the independently reviewed contract. Use absolute
paths. Source operations select the binding's source state; stage operations
select its target state. They cannot choose another state directory implicitly.

Available operations and their additional required arguments:

| Operation | Arguments | Result |
| --- | --- | --- |
| `fence-source` | none | Persist or revalidate the source fence |
| `fence-active` | `--previous-binding JSON --previous-binding-sha256 SHA256` | Close an admitted target for a bound reciprocal export |
| `export-metadata` | `--output FILE` | Publish metadata once; print its SHA-256 |
| `observe-source` | `--contexts JSON --contexts-sha256 SHA256 --output FILE` | Publish a private observation, never admission authority |
| `export-native` | `--manifest JSON --manifest-sha256 SHA256 --output FILE` | Publish selected native bytes once; print their capsule SHA-256 |
| `stage-metadata` | `--capsule FILE --capsule-sha256 SHA256` | Stage the scoped registry with target admission closed |
| `restage-metadata` | `--capsule FILE --capsule-sha256 SHA256` and previous-transfer controls below | Return scoped metadata to an unchanged retired source; admission stays closed |
| `stage-native` | `--capsule FILE --capsule-sha256 SHA256 --manifest JSON --manifest-sha256 SHA256 --metadata FILE` | Stage native bytes; retain the target fence |
| `restage-native` | The `stage-native` arguments and previous-transfer controls below | Replace exact retired rollout files after reciprocal metadata staging; admission stays closed |
| `verify-native-stage` | `--manifest JSON --manifest-sha256 SHA256 --metadata FILE --native-sha256 SHA256` | Recheck the local completion receipt and every selected file |
| `retire-source` | `--manifest JSON --manifest-sha256 SHA256 --native-sha256 SHA256 --output FILE` | Persist exact source retirement and publish a private seal; admission stays closed |
| `activate-target` | `--manifest JSON --manifest-sha256 SHA256 --metadata FILE --native-sha256 SHA256 --source-seal FILE --source-seal-sha256 SHA256` | Validate the reviewed retirement seal and staged scope, then persist an exact target admission grant |

The context inventory has exactly `version` (integer 1), `tmux_binary`,
`tmux_sha256`, `tmux_socket` and `native_groups`. Each group entry contains only
`pgid` and `stamp`; inventory completeness remains an operator prerequisite.
The native manifest's metadata digest binds `--metadata` during staging.
Successful commands emit bounded JSON receipts without capsule contents.
An operational refusal exits 3 and emits a reason code without exception values.
Argument errors exit 2. Capsule, observation and seal output files are never replaced. Export/native-stage
receipts are not persisted admission grants. Repeated export needs a new output
path; repeated staging validates the existing staged state.

There is no rollback or general unfence command yet. Activation is an operational
change requiring the independent pre-change verdict and owner gate; the command
does not supply those permissions or prove native quiescence or resume. Only a
fence-aware release observes its registry row; older releases
ignore it. Disabling the old service and preventing its rollback/restart remain
required, independently reviewed operational preconditions. No supported handoff
or installation is available from the fence primitive alone.

For a shared Runner and a dedicated Runner on separate hosts, see the
[version 3 transfer and return procedure](cross-host-lane-transfer.md).

`activate-target` requires version 2 or 3, different source/target UIDs and disjoint
homes. It holds the target state lock and the strict protected writer anchor.
The private seal must match the binding, metadata/native/manifest digests and
the literal retirement flag. A seal digest comes through the independently
reviewed owner channel: the seal is not a signature or a native stop proof.
The transaction rechecks the staged registry, durable native receipt and every
selected private file before atomically recording `active` and an admission
grant. Failure rolls back both records. An unchanged retry is permitted before
ordinary work changes the staged snapshot; it never resets running state.

On the dedicated host ordinary Runner preflight requires one bound lane, exact runtime identity,
state, cwd, pool, native route, bound profile and the nonsecret config receipt
digest. Alternate routes and standing chat configurations are refused. Config
receipts intentionally omit credentials and environment containers. HOME and
the effective CODEX_HOME or AGY_HOME receive separate checks before
initialization and launch. The AGY admission grant also binds each imported
attempt to its exact task and native conversation ID. The ordinary resume path
checks the private database and holds the attempt when the file, conversation ID
or route cannot be verified.
An active row without its matching grant/native receipt refuses. Removing the
writer-lock config does not fall back to legacy admission. Each tick, spawn and
workspace mutation requires the same protected inode and live kernel lease;
unknown phases and a grant detached from its fence remain closed. The target
home, state and native home must be canonical, owner-private and have no extended
ACLs. These local checks do not prove source-carrier isolation, credential scope,
complete process inventory, native binary compatibility or an interactive resume.
Version 3 also checks that the dedicated receiving profile and pool paths are
canonical and private. Return to the shared host requires the exact reviewed
inventory digest and the bound lane's route, lock and environment within it.

Guard reconciliation includes profile-scoped authentication holds: their identity
contains the native home path, so changing HOME changes the profile fingerprint.
Copying only per-lane attempt rows would silently lose those holds. A transfer
must preserve their effective scope under the intended account and reject any
unresolved dependency. Do not copy the shared database, account environment,
credential/config directories, transient environment files, sockets or process
descriptors as a substitute for this reconciliation.

Harness holds also require effective scope, not just copied rows. Before any
activation, the owner must compare the resolved native binary path, size and
mtime with `harness_hold.identity` at both endpoints. Identical bytes copied to
a different path do not retain an upgrade hold. For every pending task, compare
the actual Runner `_start_fingerprint` after its model/effort override marks and
interactive native-tail extraction. It must remain identical; a different
profile or native argv can escape a retained start hold. No adapter/profile
fallback is supported by this transfer. The generation, spent probe claim and
per-lane route record are retained; their ordinary expiry/probe policy still
applies. These comparisons are pre-change requirements, not automatic checks
performed by the capsule importer. Generated same-UID consumer tests cover the
hold/probe/route behavior and the changed-binary/profile negative controls;
they do not execute Codex or attest the target installation.

Native staging records completion only after all selected private rollout files
and the unchanged staged registry pass a fresh check under the offline state
lock. The local receipt binds the transport, metadata, manifest and runtime
contract digests; it is excluded from exported runtime snapshots. Partial file
publication leaves no completion receipt. `lane-transfer verify-native-stage`
requires the private digest-bound binding and manifest controls, the metadata
capsule and its manifest digest, and the independent `--native-sha256` transport
digest. It reopens every selected file, verifies its private ownership, path,
bytes and session header, and rejects changed staged guards. The receipt alone
cannot establish that files are still valid, that the native binary can resume
them, or that all writers have stopped. Verification preserves both admission
fences and grants no installation or activation authority.

Source retirement supports binding versions 2 and 3. Version 2 retains all version 1 fields
and adds exactly `writer_lock`, containing the canonical absolute `path`, integer
`device` (nonnegative) and `inode` (positive) of the pre-provisioned shared anchor.
These are reviewed installation parameters, not guessed defaults. Both owners'
ordinary supervisor configurations must name that same protected inode. Version
1 remains usable for preparation but cannot retire a source. Version 3 binds
independent anchors to the source and target endpoints.

`lane-transfer retire-source` holds the source state lock and claims the strict
shared writer lock. It revalidates waiting attempts and scoped registry metadata,
reopens the selected source rollout files, and reconstructs the exact exported
metadata and native capsule digests. One SQLite transaction records the bound
receipt and changes `exporting` to `retired`. Attempts, native session IDs,
workspace leases, checkpoints and restrictions remain unchanged. Every ordinary
admission path still rejects a retired source; this is not target activation.

The private retirement seal is published after that transaction commits. A
publication failure leaves the source retired. Retry requires the same binding,
manifest and capsule digests, unchanged source state/files and the same protected
anchor; an existing output is accepted only when its private bytes match exactly.
It never overwrites a conflicting output or silently returns to `exporting`.
The seal is digest-bound bookkeeping, not a signature, a complete native-stop
proof or proof that the destination has received anything. Selected-context
observations and the owner's complete process/tool/MCP inventory remain separate
preconditions. Disable unsupported old launchers before using these primitives:
their code may ignore both the fence and the optional lock. Target activation is
a separate gated operation. The return primitives below do not establish an
operational rollback or authorize installation.

`lane-transfer restage-metadata` is a metadata-only step toward a return, not an
operational rollback by itself. It requires a new binding with reciprocal
endpoints, the same lane, account, route, cwd, pool, task set, code/launcher and
protected writer anchors. A version 3 return swaps endpoint anchors and
requires the prior retirement proof to rejoin the shared inventory. The receiving config digest may be independently
reviewed anew. Its additional controls are `--previous-binding JSON`,
`--previous-binding-sha256 SHA256`, `--previous-manifest JSON`,
`--previous-manifest-sha256 SHA256`, `--previous-native-sha256 SHA256`,
`--previous-seal FILE` and `--previous-seal-sha256 SHA256`. Every digest is supplied
independently; the seal and capsules must be private files owned by the receiver.

Under both locks, the receiver must still be retired on the previous transfer.
Its old metadata and selected native files must reconstruct the exact old export
and seal. A transaction replaces only authenticated owned rows, retains native
session IDs, workspace paths and existing leases, and leaves shared restrictions
in place. A conflicting or omitted applicable shared guard refuses the return;
it is never overwritten or silently weakened. Unrelated lanes are preserved.
The three typed decision outbox keys (`decision_request`, `decision_recent`,
`close_blocked_human`) are mutable lane state even though their namespace is
shared. Only their identities selected by the authenticated old snapshot and
validated as this lane's own references may be replaced or removed by the
reciprocal snapshot. This retains current answers, close backoff and normal
closure/expiry instead of resurrecting the retired outbox. Ownership of both
snapshots is validated before replacement; unknown legacy decision keys,
runtime holds, task fences and immutable native usage receipts retain exact
conflict checking. A changed old baseline refuses the whole transaction.
The independently approved new capsule is authoritative for current outbox
progress; its digest and retirement seal are owner assertions, not proof that
a remote request actually closed or an expiry occurred.
The new metadata receipt and local return proof are committed with a new staged
fence. Retry requires that same proof and unchanged staged metadata, so it cannot
reset subsequent progress. A retired admission grant is removed within this
transaction; this operation never creates a new one.

`lane-transfer fence-active` closes a previously admitted target for a reciprocal
export. It takes the new `--binding JSON` / `--binding-sha256 SHA256` and
`--previous-binding JSON` / `--previous-binding-sha256 SHA256`; the previous
contract must exactly match the durable admission grant. The new source is the
old target, and all route, account, path, task-set and writer-anchor coordinates
remain pinned as for `restage-metadata`. Only the receiving config digest may
change. This is a separate offline command after the native stop/checkpoint and
owner gates, never a stop command or a way to interrupt a running supervisor.

Under the state lock and protected writer lock, waiting/ended attempts must have
no live inventoried process group, unreconciled checkout, prompt delivery,
maintenance or pending checkout/release gate. A transaction writes a receipt of
both exact bindings and changes only the lane fence from the previous active
transfer to the new exporting transfer. Attempts, sessions, leases, native files
and old admission/native receipts remain unchanged. Exact retry rechecks the
old grant, new receipt and quiescence. It cannot change the contract under the
same transfer ID. Ordinary admission and old activation remain denied; metadata
and native exports and a new source retirement can then run on the new transfer.
This command neither transfers a Mesh lease nor proves escaped children stopped.

Native files at the return receiver are checked against the old baseline but
are not changed by metadata staging. `lane-transfer restage-native` then permits
selected replacements behind that staged fence, under both locks. It takes the
same capsule/manifest/metadata arguments as `stage-native`, plus all the
previous-transfer controls listed for `restage-metadata`. The private old seal,
old receipt and exact new metadata digest must match the local metadata-return
proof. The pending attempt/task/session/path inventory and the declared native
CLI version/binary digest must remain unchanged; session completion/replacement,
native path moves and binary migration need a different contract.

Before writing, it validates the whole incoming capsule and every selected old
private file. An SQLite transaction records a native-return intent binding both
receipts and the metadata-return proof. With no existing intent, only exact old
files are accepted. A pending intent permits an exact mixture of old/new files
on retry; it cannot authorize another capsule or manifest. Each file replacement
uses a private temporary file, fsync and rename; unrelated files are untouched.
The target is re-read before rename. This assumes all same-UID writers cooperate
with the offline/writer locks and owner stop gate, and is not a filesystem CAS
against hostile same-UID code. OS identity isolation is a separate prerequisite.

Publication is atomic per file, not across the inventory and registry. Failure
can leave a partial inventory and a committed intent, while admission remains
closed. The completion receipt appears only after a fresh check of all selected
files and staged metadata. Once complete, retries only verify those files; they
never reset later native progress to the old or transported bytes. The local
intent table is excluded from transferred runtime metadata. In particular,
these primitives grant no permission to restart an old shared-UID runtime or to
restore an unsafe HOME, account route or tool boundary. Interactive same-session
resume, account/binary compatibility and complete writer stop remain unproven
until the separately gated ordinary-path verification.

For pinned resumes, Codex and Claude must have exactly one matching regular native
session file confined to the selected native config directory. This inspects file
inventory only; it does not validate transcript contents or provider acceptance.
Other adapters default to refusal until they implement a positive inventory check.
Pinned resumes skip transcript carry and gzip restoration; prepare the intended
native file through the separately reviewed handoff instead. Missing or ambiguous
files, a harness change, automatic context rotation, an unguarded path move or a
checkpoint whose session/cwd cannot be retained hold the attempt for owner
reconciliation. These refusals retain the native session ID and local leases.
Normal task-environment holds still release the Mesh checkout through the existing
Runner protocol; this is not a cross-runner checkout transfer mechanism.

A local native file does not prove that the CLI accepts its thread. If a pinned
resume reports a missing/unsupported session, or emits a different thread ID,
settle retains the old SID and local leases and atomically records a durable
`runtime_resume_hold` while returning the attempt to `ready`. It does not mark a
session restart or allow the ordinary fresh-session fallback. The barrier is
checked on direct spawn and ordinary resume, survives service restart and retry
deadlines, and precedes turn-cap policy. This also applies when the native file
exists. Unpinned runtimes retain their existing one-time restart policy.

Owner reconciliation is explicit. Stop the service and disable its automatic
restart; independently reconcile all native/tmux/tool writers and the exact
retained account/session/cwd. The command below only acknowledges that work; it
does not repair native storage, inspect transcripts or prove writer quiescence.
Run it as the configured unprivileged identity with the retained private state
and exact config. Use a nonsecret reason. Preview does not modify the hold:

```sh
PYTHON -m mesh_runner.cli rearm-native-resume --config CONFIG --agent LANE \
  --task TASK --attempt ATTEMPT --session-id SID --reason NONSECRET_REASON --dry-run
PYTHON -m mesh_runner.cli rearm-native-resume --config CONFIG --agent LANE \
  --task TASK --attempt ATTEMPT --session-id SID --reason NONSECRET_REASON \
  --hold-sha256 EXACT_PREVIEW_HOLD_SHA256 --apply
```

The offline state lock refuses a running supervisor. Apply requires an idle
`ready` attempt, exact retained SID and current hold digest, and no active or
unresolved registry writer in the lane. It atomically clears only this hold and
records the operator UID/reason/digest. A changed refusal generation invalidates
the preview; no SID, lease, wait, checkout or other guard is rewritten. Restart
through the reviewed launcher afterward: every normal admission, identity and
native inventory check still runs. A repeated refusal creates a new hold.

For source review while the installation gate remains closed, the first workflow
rule in `.gitlab-ci.yml` explicitly suppresses hold-labelled MR pipelines. It is
the rule supported by `codex-review --scope pre-execution` for authenticated proof
of intentionally absent CI. The assigned independent reviewer can use that scope
on the exact published head without removing `hold`. This source-only receipt
does not claim green CI, merge approval, installation approval or live isolation;
the normal merge/CI and separate pre-change installation gates still apply.

The operator must retain the actual harness, account, launch mode and native cwd,
and audit every configured environment helper and tool transport. A checked-in
default is not proof of the running route. In particular, changing an interactive
lane to headless requires a separately reviewed ordinary tool/transport contract.

The tests exercise the real non-root process identity, temporary homes, actual
launcher subprocesses and SQLite state. Resume fixtures use a real child process
and a fake external task service; they check same-session/same-local-lease behavior on
HOME drift, missing native files, sibling-account isolation, checkpoint cwd drift,
and recovery. Production Codex parsing with a generated native rollout and real
external CLI process covers missing/unsupported/replaced threads, turn-cap
precedence, durable restart holds, generation-bound rearm and a successful same-SID
control. An offline command fixture proves lock refusal and explicit apply.
Those positive controls require a non-root test host and are
explicitly skipped on root CI. The separate `test_lane_interactive_resume` fixture
stages two generated Codex sessions with distinct real Git worktree leases. Its
local negative control refuses public activation on an owner-mutable anchor
before native launch. Its Linux root CI wrapper provisions the protected anchor
and runs public activation and the ordinary `AgentRunner` constructor/resume as
an unprivileged child, without substituting an adapter or authorization check.
It asserts both old SIDs, exact cwd/worktrees/local leases, Mesh checkout session
IDs, child UID/HOME/native home and delivery into both interactive sessions; a
competing supervisor must fail before launch. The native CLI and external Mesh
are fixtures; source identity, retirement and account compatibility remain
synthetic assertions. A skipped positive test is no positive evidence.

The root Linux `test_lane_cross_host` fixture exercises two original wait
events in both directions for each route. It stages 58-to-1 and 1-to-58
inventories with separate service UIDs, private homes and writer locks, runs
the ordinary supervisor and checks both original session IDs at launch. It
also verifies refusals with both sides fenced, replay and restart, continued
operation of 57 neighboring lanes, simulated expiry of the old controller
lease and recovery after a rejected seal. The AGY fixture starts from a mixed
shared inventory and tests recovery after a missing conversation file. Its
SQLite files contain synthetic session data. The native CLI process and Mesh
service are fixtures, so this test does not attest a specific native executable
or a live account.
These tests are not evidence of a separate live
OS consumer. Live acceptance also needs owner-positive/caller-negative canaries,
an agreed open-only source probe in every actual shell/native/local-MCP context,
and the same checks after a real stop/checkpoint/resume.
