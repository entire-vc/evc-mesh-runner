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
Each file must fit within 512 KiB. Without an explicit base, the combined source
and original commit-show output must fit within 576 KiB.
Criteria are immutable and limited to 16,000 characters.

### Explicit base for merge candidates

Pass `--base-commit FULL_SHA` to dispatch a two-tree diff for the pinned paths.
The base must be an existing 40-character lowercase commit SHA and a strict
ancestor of `--commit`. The combined source and two-tree diff must fit within
1152 KiB. The reviewer receives every pinned file in full and the complete diff
for those paths, including the resulting tree changes of merge commits. The
512 KiB per-file limit and the commit, HEAD, index and working-tree checks apply.

The root launcher can reproduce the diff with the command below. Set `repo`,
`base` and `candidate` to the canonical repository and full commit SHAs and
pass the same pinned paths as positional arguments. Use the raw stdout bytes,
including the final newline, and check Git's exit status before hashing.

```sh
LC_ALL=C git --literal-pathspecs -C "$repo" --no-replace-objects \
  -c core.quotePath=true -c diff.suppressBlankEmpty=false diff \
  --no-ext-diff --no-textconv --no-color --no-renames --no-relative \
  --full-index --binary --diff-algorithm=myers --indent-heuristic --unified=3 \
  --inter-hunk-context=0 --src-prefix=a/ --dst-prefix=b/ --submodule=short \
  --ignore-submodules=none -O/dev/null "$base" "$candidate" -- "$@"
```

The launcher should independently confirm that the base is the expected strict
ancestor, then compute the expected `unit.subject` from the repository, candidate
SHA, base SHA, reviewed file pins and SHA-256 of those diff bytes. Compare the
entire object with the native receipt, including `base_commit` and `diff_sha256`.
Verify that `id` is the SHA-256 of the canonical `unit` and that the authenticated
reviewer's comment matches the expected verdict body for that receipt. The
explicit-base verdict carries both pins in its `Base:` line. The launcher's
separate authorization checks still apply.

### Native receipt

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

Large Codex reviews use app-server with the selected account's Codex home. The
app-server command does not accept `--profile`, so Runner applies the selected
profile's model, reasoning, service tier and token limits as configuration
overrides. Account and provider configuration must already be available in the
selected home. Unsupported profile overrides return
`native-app-server-profile-unsupported`. The app-server review disables hooks
and completion notifications along with the normal review tool restrictions.

### Protected Mesh completion

Use `--protected-completion` for a fresh dispatch in a host-enrolled one-shot
supervisor. Use the same switch and exact request ID for `collect` after an
interruption. A protected request uses server capacity. The worker confirms the
successful account gate end and terminal release, then publishes SHIP with the
reviewer's key through Mesh's reservation-scoped `ops-prechange-ship` endpoint.
Mesh checks for a matching existing SHIP and publishes the comment and
its reservation link in one transaction. This endpoint requires the Mesh
release of !2199. The option is off by default.

The supervisor records the exact publication request before sending it. If the
response is lost, recovery sends that same request. Mesh returns the original
UUID on an exact replay (HTTP 200) and returns HTTP 201 for a new SHIP. An HTTP
409 ends publication for that request. After recording the UUID, the supervisor
uses the writer key to record completion with the exact body hash and release
UUID. Mesh checks the published comment and terminal release in that transaction.
A failed completion write leaves the same UUID and body available for recovery.

Recovery can deliver a native verdict only when the supervisor had recorded a
zero process exit and the digest of the parsed result before releasing the
reservation. It rechecks the gate bundle, native executable, Codex profile
configuration and confinement profile before completing a protected SHIP.
Runner Mesh requests and evidence downloads in protected mode require HTTPS
and disable redirects and environment proxies. When protected evidence requires
reading comment history, Runner checks pagination, complete pages and distinct
comment IDs.

The Mini installer enrolls the service with a root-owned, mode-0444 projection at
`/private/var/db/mesh-runner/ops-prechange-supervisor.json`. Its JSON fields are
`schema` (`ops-prechange-supervisor/v1`), `supervisor_uid`, `lane_uid`, `config`,
`state_dir`, and `native_cwd`. An isolated CA can be declared with the optional
`tls_ca_file`, a physical root-owned mode-0444 PEM file. The launcher sets
`SSL_CERT_FILE` to that exact path. Runner passes the same trust to the configured
gate and account selector. When enrollment admits Codex, set `codex_configs`
to the absolute physical paths of `config.toml` and every admitted
`<profile>.config.toml` for all of its native accounts. Include these paths
even when the files are absent. Their containing directories must already
exist under `native_cwd`. Runner refuses an account whose expected paths fall
outside the enrollment list. Stop all native processes of this enrollment
before changing the list or reusing its native directory with a different
policy. The reviewer selector, account selector, and account gate also run
with the enrollment-wide configuration write restrictions. Set the supervisor UID to its dedicated non-root
service account. The lane UID on Mini is 501. Both state and native working
directory use separate mode-0700 physical directories under root-owned,
non-writable parents. Use a fresh state directory with the usual host and lane
admission inputs for the isolated run. Populate its `repositories` directory
with a supervised standalone Git checkout. For a local clone, use
`git clone --no-local` to give the supervisor its own object files. The worker
rejects Git metadata with symlinks, shared hard links, alternate object storage,
linked worktrees or configuration includes. It uses system Git with the
supervisor's repository configuration and no Git environment overrides.
The metadata tree must also be free of ACLs, grafts and shallow history.

Run the installed copy from a root-owned launcher that checks the selected
signed Runner distribution and physical Python installation before executing
Python. Start Python with `-I -S -B` in a clean environment and add only the
verified Runner package root to its standard-library import path. Use physical root-owned
installations of Runner, Python, the Python account gate and its imports,
account helpers, and the native executable. Their directories and executable
files must exclude group and other write access and ACLs. Isolated Python adds
the verified Runner package root and the gate bundle's dedicated `scripts`
directory for imports. Keep the gate's helper modules in that directory. The
supervisor home must have no `bin` entry. Control subprocesses cannot create
that entry, which the stock account selector adds to its import path. Configure
the reviewer and account selectors as absolute Python and script paths followed
by their arguments. Protected mode uses the stock `select-card-reviewer.py`;
its `--router-home` must point to the root containing the selector's verified
`scripts` directory. For the
stock gate, install the matching `config/runtime/accounts.json` in the same
bundle with mode 0444. Set `start_gate_command` and
`turn_end_command` to the same absolute Python and gate script paths.
Use Mach-O binaries for Python and the native executable. Give the
isolated Runner its own admission configuration without `lane_write_boundary`;
the one-shot process uses its supervisor's Darwin policy.

The Runner configuration is a physical root-owned mode-0444 file. Set each
agent's `key_file` to a private regular file inside supervisor state. Keep any
`env_file` there as well. The gate runs with supervisor state as its home and
reads the isolated Fiddler configuration at `.config/fiddler/fiddler.json`
under that home. Use the same isolated home for the associated account
and routing state. Install a private byte-identical copy of the projected
Runner settings at `.mesh-runner/runner.toml` for the stock gate. The account selector and gate use
`.fiddler/runtime-catalog` for reservation and routing state. Keep these paths
under the isolated home. The gate protocol rechecks the reservation's profile and
route generation. Runner checks the same configuration, gate and selector code,
trust root and reviewer identity at each gate phase, including recovery.
Release recovery requires the recorded reservation pointer.

Configure the native home and credential cache inside the separate native working
directory. The supervisor sets both `TMPDIR` and `CLAUDE_CODE_TMPDIR` for the
native process to the enrolled working directory after account selection. The
worker binds the native executable and confinement profile SHA-256 at launch
and checks them during result recovery.
The account selector must report the assigned subscription profile explicitly.
Inline settings cannot replace the account identity emitted by that selector.
The writer key is a private regular
file named `ops-prechange-writer.key` inside the supervisor state, provisioned
with the dedicated Mesh writer grant. The native process starts under a checked
Darwin policy that denies reading supervisor state and the Runner configuration
and limits writes to the native working directory. The supervisor loads the
writer key after the native process has stopped. Every launch uses the same
enrollment-wide rules excluding all listed Codex configs and their ancestor
directory entries from writes. The worker pins the selected base and profile
before launch. It checks the exact launch policy for read denial on the writer
key and Runner config. It checks Seatbelt's write and unlink decisions on
enrolled files, the creation decision on absent files, and the unlink decision
on ancestor directory entries.
The provider may use the approved local egress proxy and system resolver. Verify
this path on the isolated installation before using its output for a release.

The consuming launcher obtains its expected input from the authorized request
and the exact published SHIP. Pass it as a JSON object with `workspace_id`
(the receiving workspace), `binding_id`, `reservation_id`,
`resource_owner_workspace_id`, and `request`. The latter contains `task_id`,
`request_id` (Runner request SHA-256), `permit_request_id` (native lease UUID),
`subject` (`commit`, optional `base_commit`, `diff_sha256`, and `files`),
`criteria_sha256`, `reviewer_id`, `native_session_id`, and `ship_comment_id`.
Use the protected launcher's own pins and a private read key authorized by Mesh
for this task and reservation.

```sh
/path/to/installed/bin/mesh-runner ops-prechange verify-completion \
  --mesh-url "$mesh_https_origin" --read-key-file "$read_key_file" < "$expected_json"
```

Exit 0 returns the verified Mesh completion receipt from HTTP 200. Exit 3 returns
a fixed refusal reason. This command uses HTTPS to confirm the exact pins and terminal
release directly with Mesh. It needs no local Runner configuration or ledger.

### Mesh evidence and a retry after BLOCKED

Add references to the original Mesh objects on cards in the same workspace:

```sh
  --evidence comment:COMMENT_UUID \
  --evidence comment:TASK_UUID:COMMENT_UUID \
  --evidence artifact:ARTIFACT_UUID=ARTIFACT_SHA256 \
  --evidence-digest artifact:ARCHIVE_UUID=ARCHIVE_SHA256
```

The host reads Mesh with the source owner's identity and verifies the workspace
of each referenced card. The short comment form refers to the source card.
Supply the artifact SHA-256 when Mesh has no stored checksum. When both
checksums are present they must agree. The host checks both the downloaded byte
count and SHA-256. It reads authorship from the original record and resolves
missing uploader names through the workspace directory.

Each dispatch accepts up to sixteen references. Embedded UTF-8 contents have
a combined 256 KiB limit. Excess content returns `evidence-too-large`. Each
`--evidence-digest` reference requires an explicit SHA-256 and permits up to
16 MiB. The host hashes the stream and passes only the verified provenance,
size and digest in the `content_mode: "digest-only"` record. The reviewer
receives the records on stdin with the existing read-only tool restrictions.

The receipt records the evidence in `unit.evidence` with its object and source
task IDs, author IDs and names, creation timestamps and content SHA-256 values.
`unit.evidence_sha256` hashes the compact canonical JSON array of those metadata
records, sorted by kind and ID, with each record's keys sorted. The request ID
includes that digest. The receipt also carries `unit.criteria_sha256` and the
commit, diff digest and file pins under `unit.subject`. The verdict comment
retains its format and binds the evidence through its request ID.

After a completed `BLOCKED`, submit the same commit, base (if supplied), file pins and criteria with
new evidence to request one new native launch. An exact replay returns the
existing request. Once the second native launch is attempted, additional
evidence alone cannot authorize another attempt for those pins. A proven refusal
before the legacy retry launches can use the `--retry-request` recovery below.

For one additional review, supply `--retry-blocked-decision comment:COMMENT_UUID`
with changed evidence. The latest completed review for the same commit, base,
diff and file pins must be `BLOCKED`. Use a Mesh decision question on the
source card that names the prior request ID, followed by its confirmed answer
from the configured project lead. The source project lead can also ask another
configured project lead to decide. The question and answer must follow the
published verdict. Begin the answer with
`Approve ops-prechange BLOCKED retry @COMMIT` and include the full base
commit, when applicable, and diff SHA-256. The receipt pins the decision's
original metadata and SHA-256 to the prior request ID in `unit.blocked_retry`.
The assignment transaction consumes the decision UUID and the additional
review slot together. Read an existing receipt with `receipt --request`.

### Final review after a preliminary SHIP

The source owner can use `--final-review-decision comment:COMMENT_UUID` on
`dispatch` to request one final review with different criteria on the same
active source card. Pass the original commit, base, and every file pin. Runner
recomputes the diff and reads the preliminary request from the shared journal.
The preliminary review must have a completed, released server reservation,
an authenticated assignment comment, and a matching native SHIP on that card.

After the SHIP, use a Mesh decision question on the source card with the exact
text `Finalize ops-prechange JSON`. The independent configured project lead
answers with the exact text `Approve ops-prechange FINAL JSON`. The source
project lead can also ask another configured project lead to approve. Replace
`JSON` in both messages with the same canonical JSON object.

| Key | Value |
| --- | --- |
| `task_id` | Original active source card UUID |
| `preliminary_request_id` | Completed preliminary request ID |
| `preliminary_criteria_sha256` | Canonical criteria SHA-256 from the preliminary assignment |
| `final_criteria_sha256` | SHA-256 of the UTF-8 canonical JSON string containing the final criteria |
| `subject_sha256` | SHA-256 of the UTF-8 canonical JSON array `[commit, base_or_null, diff_sha256, files]`, using the full file-to-SHA-256 mapping |

Use sorted object keys, no separator whitespace, and literal Unicode
(`json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False)`).
Use the decision answer comment's UUID in the flag. Runner records the
authorization and links the preliminary assignment and verdict in
`unit.final_review`. The enclosing receipt gives the new request ID and the
full subject. Assignment consumes the approval and the final slot in one
transaction. The final request uses the normal reviewer selection, requires a
server reservation, and publishes the usual assignment and verdict comment
formats. Inspect the same request with `receipt --request` and recover any
native result or reservation with the documented collect/release commands.

### One-time recovery after the ordinary FINAL retry

After both the original FINAL and its one ordinary retry have reached terminal
refusal, the current source owner can request one recovery on the same active
card. The configured source project lead approves that request through Mesh.
If the owner is also the source project lead, the owner asks another configured
project lead in the same workspace to approve. The recovery reviewer must be
independent of the source owner and both FINAL decision authors. The question
must be `Recover ops-prechange FINAL JSON` and the answer must be
`Approve ops-prechange FINAL recovery JSON`. Use the same canonical JSON in both
messages and keep the original messages intact.

| Key | Value |
| --- | --- |
| `version` | Integer `1` |
| `task_id`, `owner_id` | Source card and its current agent owner's UUIDs |
| `original_request_id`, `retry_request_id` | Request SHA-256 values for the original FINAL and its ordinary retry |
| `original_reservation_id`, `retry_reservation_id` | Server reservation UUIDs whose authenticated records identify the two native leases |
| `subject_sha256`, `final_criteria_sha256` | Canonical hashes as in the original FINAL decision |
| `preliminary_request_id`, `preliminary_ship_comment_id`, `original_final_decision_comment_id` | Original preliminary request hash, SHIP comment UUID, and FINAL decision answer comment UUID |
| `pins` | Object with `commit`, `base_commit` (commit or `null`), `diff_sha256`, and the complete `files` path-to-SHA-256 object |
| `gate` | Object with the Gate card `task_id`, Gate source `commit`, installed Gate file `sha256`, and independent `ship_comment_id` |
| `canary` | Object with the verified canary `artifact_id` and the receipt file `sha256` |

The immutable Gate review on the Gate card begins with `Verify: SHIP @COMMIT`,
one blank line, and `Qualify ops-prechange Gate SHA256 SHA256`. The reviewer
must be independent of that card's owner and creator. Verify the approved
Gate file against the installed file on the same host. After the SHIP, run
the canary on a separate card in the same workspace through the installed
CLI and shared journal. Use the same Gate digest for a completed native
canary, and record its consume, successful renewal with increased expiry,
and final GET reporting `released`. Runner verifies the renewal marker in
the native journal and compares the reported final expiry with the server.

The Gate card owner uploads the verified receipt to that card as
`application/json`. The canonical object has `version` (integer `1`),
`gate_commit`, `gate_sha256`, canary `task_id`, `request_id`, server
`reservation_id`, `consume`, `renewals` (nonempty array), and `final_get`.
Each event carries integer `http_status` (`200`), `state`, `observed_at` and
`expires_at` (RFC 3339 timestamps). Consume and renewals report `consumed`,
with strictly increasing observation times and expiry. `final_get` reports
`released` and the last renewed expiry. Hash the exact uploaded bytes. Runner
also reads back the server records of the canary and both historical releases.

Submit the exact original FINAL pins, criteria and evidence flags. Replace the
original decision flag with the new decision answer comment UUID.

```sh
/path/to/installed/bin/mesh-runner ops-prechange dispatch \
  --config /path/to/runner.toml --agent owner-lane \
  --task SOURCE_TASK_UUID --repository /absolute/canonical/repository \
  --commit ORIGINAL_COMMIT --base-commit ORIGINAL_BASE_COMMIT \
  --file scripts/change.py=ORIGINAL_FILE_SHA256 \
  --criteria "$original_final_criteria" \
  --final-recovery-decision comment:RECOVERY_ANSWER_COMMENT_UUID
```

Omit `--base-commit` if the original command omitted it. Include every original
`--file` and evidence flag. The assignment preserves both earlier receipts and
stores the new decision and evidence in `unit.final_recovery`. It consumes the
decision and lineage once and requests a fresh server reservation. An exact
replay returns the same request without launching another native process. The
recovery request has no retry. Read its receipt with `receipt --request`.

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

When the full Codex review prompt exceeds the native `turn/start` limit
of 1,048,576 characters, Runner sends only the leading overflow with
`thread/inject_items` and puts the rest in the single review turn. This keeps
the bulk of the package out of history that Codex can compact before a turn.
The two parts preserve the complete files, diff, criteria and evidence.
The receipt identifies this transport as `codex-split-turn-v2`. The selected Codex profile,
tool restrictions, account admission and release checks still apply.

To continue a legacy Codex request that failed at `turn/start` with
`input_too_large`, use the original dispatch arguments and append
`--retry-input-too-large REQUEST_SHA256`:

```sh
mesh-runner ops-prechange dispatch SAME_DISPATCH_ARGUMENTS \
  --retry-input-too-large ORIGINAL_REQUEST_SHA256
mesh-runner ops-prechange receipt --request CONTINUATION_REQUEST_SHA256
```

The original process group must have stopped with a confirmed release of
its consumed reservation and no saved session, verdict or comment. Runner
requires private native logs with exactly one `thread.started` event and
the complete size refusal on stderr. The continuation must retain the
original task, repository, commit, base, file and diff pins, criteria and
evidence. The new receipt records `unit.retry_of` and the proof in
`unit.input_limit`, including log hashes and the original lease and
reservation. Repeating the identical command, including concurrently,
returns the same continuation. A changed pin, ambiguous log or unreleased
reservation prevents a new launch.

If the native account gate refused execution after Codex started, use
the identical dispatch with `--retry-interrupted-native REQUEST_SHA256` once
the original process group has stopped and its lease is released. The failed
request must still have its consumed reservation bound to that lease and
its selected subscription profile. It must have no saved session, verdict or
comment. Stderr must be empty. Extra events, including partial output or
terminal events, prevent this recovery.

For ordinary Codex execution the private JSONL must contain exactly a complete
`thread.started` record with its thread UUID and a complete `turn.started` record.
For an ordinary review with the recorded `codex-split-turn-v2` transport, the
only accepted output is its canonical `thread.started` line. The split transport
records the thread before sending the turn and writes the next event only after
receiving a verdict. The thread record alone cannot establish whether Codex
received the turn. Runner records `codex-split-thread-only-v1` and allows one
retry. A second interruption of that retry requires separate recovery.

For an interrupted final review, replace `--final-review-decision` with
`--retry-interrupted-native` and the interrupted final request ID. Pass the
same repository, commit, base, file pins, criteria and evidence. The final
request must have a confirmed server reservation release. Runner verifies
the original preliminary SHIP and lead decision again and carries the same
`unit.final_review` into the retry receipt. The approval allows one such
retry of the original final request.

The retry records `retry_of` and `interrupted_native` evidence hashes, selects an
independent reviewer again and runs all admission checks under a fresh lease.
Repeating it uses the same retry request. The original receipt, lease and logs
are kept for diagnosis. Recovery flags are mutually exclusive. Each admitted
retry starts its own model session.

## Admission and execution boundaries

The selected lane must be configured and unpaused, authenticate as the selected
reviewer in the source workspace, and have a subscription profile. Route or
profile drift, changed source context, owner, stage or file bytes refuse execution
or publication. Selection uses the author's actual runtime family. A same-family
selection retains the selector's explicit fallback reason.

The one-shot worker uses the lane's configured Python start/end gate pair. The
gate implementation is pinned for the request, and the gate's loaded identity and
API must match the configured reviewer. Existing maintenance, account routing,
provenance and fresh account-capacity fences still run. Local capacity binds the
reservation to the independent native lease. For server capacity, the source
owner authorizes the selected reviewer, profile and native request in Mesh. The
configured gate uses the resulting generation for consumption, renewal and
release. This route uses a subscription and requires a gate with support for the
independent server permit. A missing renewal confirmation stops the native
process. Release must be confirmed before a verdict is recorded. The configured
gate applies its existing source-review hold policy and preserves the owner's
checkout, human gate and completion stage.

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

For a protected Codex profile, submit the exact absolute `bin/mesh-runner`
dispatch command as data to the profile's installed `PreToolUse` hook before
executing it. Use the same checkout and literal dispatch arguments as the owner.
Record the installed hook manifest and executable hashes, the allow decision and
the denial for a dispatch that supplies a synthetic protected container through
`--config`, including with a substituted executable. Use the admitted absolute
entrypoint for the control dispatch.

Rollback means stop using the isolated executable and use the prior recorded
executable for future invocations. Keep the shared journal and any unresolved
request intact; collect/release it with its pinned implementation before retiring
the isolated environment. No common daemon restart or subject installation forms
part of this installation.
