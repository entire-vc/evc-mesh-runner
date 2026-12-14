# Active-card pre-change review

`mesh-runner ops-prechange` is a local operator API for independent source review
before changing a host. The source must be an agent-owned `kind:ops` card in an
active `todo` or `in_progress` stage. Its authenticated owner submits the request.
The configured `reviewer_select_command` chooses an available independent native
reviewer, preferring another runtime family. There is no reviewer override.

This one-shot command retains the original author, owner, stage and checkout. It
does not create another card, MR, review package or product workspace. It does not
enable a queue consumer or restart the running service. A review result does not
authorize execution, release or installation of the reviewed subject.

## Dispatch and readback

Use the installed executable and the existing real runner configuration:

```sh
/path/to/installed/bin/mesh-runner ops-prechange dispatch \
  --config /path/to/runner.toml --agent owner-lane \
  --task 00000001-0000-4000-8000-000000000001 \
  --repository /absolute/canonical/repository \
  --commit FULL_40_CHARACTER_COMMIT \
  --file scripts/change.py=FULL_64_CHARACTER_SHA256 \
  --criteria 'Review the complete pinned source and commit diff before execution; report every blocking finding.'
```

Supply one to sixteen `--file PATH=SHA256` arguments. Files must be regular UTF-8
files, normalized relative paths without symlinks. The commit must be a full Git
commit reachable from HEAD. Each supplied file must match its SHA256 at that
commit, HEAD, the index and the working tree. Unrelated commits may advance HEAD.
The combined complete source and scoped commit diff must fit within 512 KiB.
Criteria are immutable and limited to 16,000 characters.

The command synchronously assigns, reserves native account capacity, launches the
configured reviewer and reads back its comment on the original card. Its JSON
receipt includes the durable `id`, immutable `unit`, `assignment`, `state`, native
lease, actual native session ID and final comment ID. The assignment is also
recorded on the source card before launch. The independent verdict is one further
comment authored by the selected reviewer, beginning with
`Verify: SHIP|DO-NOT-SHIP|BLOCKED @COMMIT` and carrying the request, session and pins.

```sh
/path/to/installed/bin/mesh-runner ops-prechange receipt \
  --config /path/to/runner.toml --agent owner-lane --request REQUEST_SHA256
```

The owner and selected reviewer may read a receipt. Exit 0 means the requested
operation succeeded; dispatch additionally requires a completed delivery. Exit 3
means refusal or an incomplete dispatch. Diagnostics contain fixed reason codes,
never HTTP bodies, provider diagnostics or credential values. Repeating the exact
dispatch returns the existing assignment and cannot create another native launch.
Changing criteria alone cannot obtain a second verdict for an already reviewed subject.

### Mesh evidence and a retry after BLOCKED

Add one or more references to objects on the source card to the same dispatch:

```sh
  --evidence comment:COMMENT_UUID \
  --evidence artifact:ARTIFACT_UUID=ARTIFACT_SHA256
```

The runner reads the comment and artifact from Mesh with the owner's identity.
Supply the artifact SHA-256 if Mesh has no stored checksum. When both checksums
are present they must agree. Artifacts must have UTF-8 bytes and must match
Mesh's recorded byte length. Authorship is taken from the comment or artifact
record. If an artifact record supplies only the uploader ID, the runner looks up
the name in the Mesh workspace directory. Each dispatch accepts at most sixteen
references, with a combined evidence limit of 64 KiB including JSON encoding and
provenance. The reviewer receives the evidence in a separate field.

The receipt records the evidence in `unit.evidence` with its object IDs, author
IDs and names, creation timestamps and content SHA-256 values.
`unit.evidence_sha256` hashes the compact canonical JSON array of those metadata
records, sorted by kind and ID, with each record's keys sorted. The request ID
includes that digest. The receipt also carries `unit.criteria_sha256` and the
commit, diff digest and file pins under `unit.subject`. The verdict comment
retains its format and binds the evidence through its request ID.

After a completed `BLOCKED`, submit the same commit, file pins and criteria with
new evidence to request one new native launch. An exact replay returns the
existing request. Once the second native launch is attempted, additional
evidence and the launched-refusal recovery flags cannot authorize another
attempt on that card for those commit, diff and file pins. A proven refusal
before a native launch can use the existing `--retry-request` recovery below.

### Recovery from an environment failure

If an environment failure prevented native launch, first repair its cause. Repeat
the original dispatch with `--retry-request REQUEST_SHA256` to explicitly request a
new attempt. The old request must be refused and have no native PID, runtime
binding, session or result. Its receipt must show a confirmed `end-done` release
or a proven `reserve-refused` phase.
Source context, subject pins and criteria must still match. The new immutable
request records `retry_of`, runs selection again and uses its own native lease.
Repeating that retry observes the same new request. The old receipt is retained.

For a fleet gate hold caused by `no_selection:no_available_route`,
`no_selection:primary_has_no_sole_quota_trigger` or `account_switch_not_wired`,
the owner can run `ops-prechange release` on the original host. The command
correlates the configured gate digest, the gate log and both reservation
journals. If they establish a refusal before reserve, the receipt shows
`native.phase=reserve-refused`, `native.released=0` and a
`RESERVE_REFUSAL_PROOF` digest. The owner can then use `--retry-request` when the
ordinary selector and admission have capacity. The account-switch refusal
requires the paired log entries for the proposed profile and the capacity hold.
For a retry, the gate must admit the independent reviewer's selected native profile.
If the configured gate has since changed, supply `--historical-gate` with the
absolute path to the original `mesh-runner-gate.py` from the exact archived
revision. Release hashes those bytes against the digest already recorded for
the request. The historical file is used only as evidence. Reserve, admit and
ordinary reservation release still use the configured gate.
Missing or conflicting evidence returns `native-reservation-pointer-unknown`
and keeps the original request blocked. The server journal can distinguish a
settled reservation from another lane, or a consumed checkout with a complete
writer identity in another configured binding. Such a checkout must predate
the request's recorded second or start after the logged refusal second. A
matching native lease always blocks pointerless recovery. Retain the original
gate log and reservation journals until recovery.

A separate explicit recovery is available for Codex refusing to load its MCP
transport configuration before emitting any JSON event. After repairing that
cause, repeat the unchanged dispatch with `--retry-config-refusal REQUEST_SHA256`.
It requires the original `refused/native-execution-refused` request, a stopped
recorded process group, confirmed `end-done` release and no session, verdict or
comment. Private regular single-link logs must contain an empty JSONL and only
the recognized complete `invalid transport` config-loader error. Missing, unsafe,
changed or ambiguous evidence refuses recovery. The new request retains `retry_of`
and `config_refusal` hashes; the original request, lease and logs are never changed.
Selection and all owner, stage, scope, capacity and account gates run again.

If a Codex turn started and the native account gate then refused execution, use
the identical dispatch with `--retry-interrupted-native REQUEST_SHA256` once
the original process group has stopped and its lease is released. The failed
request must still have its consumed local reservation bound to that lease and
its selected subscription profile. It must have no saved session, verdict or
comment. The private JSONL must contain exactly a complete `thread.started`
record with its thread UUID and a complete `turn.started` record. Stderr must
be empty. Extra events, including partial output or terminal events, prevent
this recovery.

The retry records `retry_of` and `interrupted_native` evidence hashes, selects an
independent reviewer again and runs all admission checks under a fresh lease.
Repeating it uses the same retry request. The original receipt, lease and logs
are kept for diagnosis. Recovery flags are mutually exclusive. Each admitted
retry starts its own model session.

## Admission and execution boundaries

The selected lane must be configured and unpaused, authenticate as the selected
reviewer in the source workspace, and have a local subscription profile. A paid
backend, route/profile drift, changed source context, owner, stage or file bytes
refuses execution or publication. Selection uses the author's actual runtime
family. A same-family selection retains the selector's explicit fallback reason.

The one-shot worker uses the lane's configured Python start/end gate pair. The
gate implementation is pinned for the request, and the gate's loaded identity and
API must match the configured reviewer. Existing maintenance, account routing,
provenance and fresh account-capacity fences still run. Its independent native
lease is the reservation writer; the owner's checkout generation is never reused.
For the bounded source assessment only, the gate uses its existing source-review
hold policy. It neither clears nor executes the owner's human/completion gates.

Before reservation and immediately before spawn, the worker checks fresh host
memory/load, a runner status snapshot no older than 120 seconds, published host
holds, the selected lane's pause/error and cap, and read-only scheduler occupancy
including `unknown`. A per-lane lock serializes these one-shot workers; unsettled
native reservations count against capacity. The account gate remains responsible
for atomic account admission. Scheduler state is read without creating, changing
or adopting attempts. This route does not participate in the daemon's in-memory
start-ramp ordering.

The environment command accepts ordinary `KEY=value` assignments with optional
`export` followed by spaces or tabs, surrounding whitespace and case-sensitive
POSIX variable names, including lowercase proxy names. Values remain literal;
shell expressions are never evaluated. A leading single or double quote must
form one matching outer pair with no matching quote inside; only that pair is
removed. Other values, including embedded quotes in raw JSON, remain unchanged.
Invalid names, NUL values and malformed lines refuse execution without echoing
the environment.

The native process receives complete pinned source, the scoped diff and criteria
through stdin. It runs read-only with command execution, browsing, MCP tools and
delegation disabled. Configured native identity/model settings and managed guard
hooks remain in effect. Codex tool overrides include names from both base and
profile configuration layers. Server and plugin names are quoted inside one
TOML table value, rather than in dotted CLI paths: the latter creates literal
quote characters in server names and an invalid partial transport. Disable-only
overrides preserve the configured transports and keep their credentials out of
the arguments. The worker excludes the host SSH agent socket,
Mesh keys and the caller's card checkout identity from the process. It
renews/revalidates admission while running, enforces a 30-minute bound, confirms
reservation release, and authenticates the
selected reviewer again before posting and reading back exactly one verdict.

## Interrupted execution

The private `state_dir/ops-prechange.sqlite3` journal records assignment, one launch
intent, reservation phase/pointer, gate hash, runtime fingerprint, PID, native
session, result and delivery. Provider event/stderr files live in `state_dir/logs`
with mode 0600. These are execution journals, not a review package. Keep them out
of messages and source control.

A repeated dispatch never retries a launched or uncertain request. After its
recorded process has stopped, the source owner may collect an already produced
native result or release an already identified reservation:

```sh
/path/to/installed/bin/mesh-runner ops-prechange collect \
  --config /path/to/runner.toml --agent owner-lane --request REQUEST_SHA256
/path/to/installed/bin/mesh-runner ops-prechange release \
  --config /path/to/runner.toml --agent owner-lane --request REQUEST_SHA256
```

Neither action starts, resumes or kills a native process. The live worker's lock
prevents concurrent recovery. Collection requires the original runtime binding,
an actual terminal native result, unchanged source/pins, confirmed release and
selected-reviewer authentication. A source card marked `hold` is refused before
assignment. Source labels are bound canonically, so adding a hold after assignment
also stops launch or publication. Release records a
refusal, never a verdict.
A validated terminal result remains collectable after a failed release attempt,
including when the worker's cleanup subsequently confirms release. An invalid
native result remains refused even if its reservation is later released.
An unknown reservation pointer or a runtime bound without a recorded PID stays
unresolved; these commands do not guess that a process or reservation disappeared.
Retain the receipt and use the existing operations recovery path.

## Isolated installation and rollback

Install a reviewed, merged commit into a separate immutable virtual environment.
Use an existing Python >=3.11 and local packaging tools; no dependencies or service
changes are needed. Build from the exact clean commit, then install its wheel:

```sh
python3 -m pip wheel --no-deps --no-build-isolation /path/to/clean/reviewed/source --wheel-dir /path/to/wheels
python3 -m venv /path/to/isolated/COMMIT
/path/to/isolated/COMMIT/bin/python -m pip install --no-deps /path/to/wheels/mesh_runner-VERSION-py3-none-any.whl
/path/to/isolated/COMMIT/bin/mesh-runner ops-prechange --help
```

Record the full source commit, wheel SHA256, installed module path and source
hashes, exact executable and help output. Check an existing receipt (when one is
available) through that executable. Keep the existing daemon executable, service
and configuration in place. Publish the exact absolute command for the source
owner only after these installed checks pass.

Rollback means stop using the isolated executable and use the prior recorded
executable for future invocations. Keep the shared journal and any unresolved
request intact; collect/release it with its pinned implementation before retiring
the isolated environment. No common daemon restart or subject installation forms
part of this installation.
