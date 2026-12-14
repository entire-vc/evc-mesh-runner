# Named result waits

`wait_for on=result` observes an exact named artifact on an open or closed source
task. It creates no completion dependency and does not change `parent_task_id`.
It uses the ordinary typed outcome, parked attempt and READY delivery path.

The receipt must carry all five binding fields:

| Field | Accepted value |
| --- | --- |
| `target_task_id` | Source task UUID, different from the receiving task |
| `result_name` | Exact string, 1–500 characters; no trimming |
| `result_head_sha` | Full lowercase 40- or 64-character hexadecimal SHA |
| `result_preview_ref` | Exact HTTPS URL or `artifact:UUID`, at most 2048 characters |
| `result_publisher_id` | Frozen source-owner UUID, authorized by Mesh at registration |

The artifact's authenticated `task_id`, `name`, `uploaded_by` and
`uploaded_by_type` (`agent` or `user`) must match. The reserved metadata envelope
`mesh_named_result` contains exactly `version: 1`, `outcome: approved|rejected`,
`head_sha`, `preview_ref`, and an HTTPS `source_url`. Other metadata may be added.
Comments, body text, metadata actor claims and task closure are never decisions.
Unknown kinds, binding fields and malformed envelopes fail closed.

The API constructs an authoritative `result_snapshot` from the exact-bound
artifacts in one consistent read. The consumer validates the bounded snapshot
schema and retains every artifact proof; it does not select an approved subset
from paginated or truncated evidence. Revision and digest are opaque server
values. There is no registration-time cursor: an existing exact artifact is
valid, including a publication racing registration. Both outcomes deliver
`invalid/conflict; no approval`. Repeated artifacts of one outcome produce one
delivery. A later decision needs a new binding and wait.

Before resolve, the real Store commits the binding, artifact UUID, immutable
envelope digest and a unique delivery intent. Mesh atomically seals that intent
against artifact publication, cancellation and supersede. Seal commit is the
delivery boundary defined by the claim/seal contract. A publication before seal invalidates a
stale revision; a new snapshot includes the conflicting event. Publications
after seal cannot change its immutable decision, even before local READY.
The observer recovers only from the matching server proof; it never replaces
proof with a post-resolve scan or a legacy `met`/cause receipt.
READY wake text and the delivery mark commit together under a wait/session/turn
fence. Each checkout atomically persists a token-free incarnation (generation,
session and request IDs) which survives release. Both observation and the final
delivery transaction require this incarnation to match the one at arm. The
receiver's published checkout generation is also checked when available.
Cancelled or superseded receipts, a changed session or a later checkout cannot
receive an old wake. `approved` and `rejected` use transport resolution `met`; `conflict` uses
`invalid`. The wake explicitly names the outcome. It grants no merge or business permission.

## Claim/seal v1 wire

This follows the API owner's version 4 contract,
section “Claim/seal v1: atomic named-result delivery”.
Inspect adds this server-authoritative field to the existing wait receipt:

```json
{"result_snapshot":{"version":1,"revision":"opaque revision","outcome":"approved","artifacts":[{"artifact_id":"<artifact UUID>","digest":"<lowercase SHA256>","outcome":"approved","source_url":"https://evidence.example/decision"}]}}
```

Snapshot outcomes are `pending`, `approved`, `rejected`, or `conflict`. Pending
requires an empty proof list. Conflict requires proofs of both outcomes.
Artifact UUIDs are unique. The consumer accepts at most 1000 complete proofs
and a nonempty revision string of at most 2048 characters. Over-limit or
malformed snapshots are blocked without a claim; no truncation is permitted.
Digest is a server SHA256 of immutable identity and reserved envelope, excluding
unrelated metadata. The consumer validates 64 lowercase hex characters and
exact equality with the eventual manifest; it does not implement a competing
serialization or recompute the server digest.

Before the external request, the Store atomically persists the snapshot and
this exact claim with a fresh durable intent UUID:

```json
{"resolution":"met","cause":"named result claimed","result_claim":{"version":1,"intent_id":"<UUID>","expected_revision":"opaque revision","receiver_session_id":null,"binding":{"target_task_id":"<source UUID>","result_name":"<exact name>","result_head_sha":"<full SHA>","result_preview_ref":"<exact preview>","result_publisher_id":"<frozen publisher UUID>"}}}
```

`receiver_session_id` is the exact registered `wait.session_id` (string or null),
not the local Runner session or checkout lease packet. Conflict requests use
`resolution=invalid`; approved and rejected use `met`. The endpoint remains
`POST /api/v1/tasks/{receiver_task_id}/waits/{wait_id}/resolve`.

Mesh checks the exact binding, active wait, authenticated receiver/session,
expected revision, and the complete authoritative source set in one transaction
serialized with artifact publication, cancel and supersede. Stale revision
returns HTTP 409 with the wait unresolved: the consumer drops its stale intent
and obtains a new snapshot on the ordinary next scan. Transient retries keep
the same intent. A cancel after seal returns HTTP 409 already-sealed; a cancel
or supersede before seal prohibits delivery.

Resolve returns `{wait,resolved}`; inspect also returns the stored terminal
wait. Its `result_manifest` has exactly these fields:

```json
{"version":1,"wait_id":"<wait UUID>","receiver_task_id":"<receiver UUID>","intent_id":"<durable intent UUID>","receiver_session_id":null,"binding":{"target_task_id":"<source UUID>","result_name":"<exact name>","result_head_sha":"<full SHA>","result_preview_ref":"<exact preview>","result_publisher_id":"<frozen publisher UUID>"},"revision":"opaque revision","outcome":"approved","artifacts":[{"artifact_id":"<artifact UUID>","digest":"<lowercase SHA256>","outcome":"approved","source_url":"https://evidence.example/decision"}]}
```

Every identity, scalar type, binding, revision, outcome and complete proof set
must equal the durable intent and snapshot. Proof ordering is immaterial.
Terminal resolution must be `invalid` for conflict and `met` otherwise.
Missing, extra, unknown-version or mismatched proof fails closed. Cause text
and legacy `met` never substitute for a manifest. Recovery after a lost response
uses the stored manifest without rescanning later publications. Existing kinds
continue to work with a legacy API; result delivery requires server seal support.

## Operator inspection and cancellation

Run these commands on the Runner host with access to its configuration and state.
Use the configured lane that owns the receiver task.

```sh
mesh-runner result-wait inspect --config C --agent LANE --task RECEIVER_UUID
mesh-runner result-wait cancel --config C --agent LANE --task RECEIVER_UUID \
  --wait WAIT_ID --attempt ATTEMPT_UUID --reason "Source closed with a different revision"
```

Inspect reports the source status category, exact binding, wait ID and attempt
UUID. `exact_result=pending` with `exact_artifact_count=0` means Mesh found no
matching result. A closed source can still show `pending` if it published a
result for another SHA. Inspection leaves sealing to the ordinary observer.

Cancel records an intent for the exact task, wait and attempt returned by
inspect. `status=requested` means the request is durable and awaits the owning
Runner's next observation. Mesh atomically accepts cancellation or preserves
an already sealed result. After cancellation is confirmed, Runner removes the
wait constraint and queues the same attempt with the operator's reason. An
identical request is safe to repeat while it still addresses that attempt and
wait. A replacement attempt, another wait or a changed checkout is refused.
Inspect reports the server resolution and local attempt state while that wait
is current. A replacement wait needs a fresh inspection and cancellation request.

Deletion, access denial or an invalid source response persists a local
`result_blocked` reason and emits `named_result_blocked` once. The observer stops
reading that result until it is repaired and rearmed. After access is restored,
an operator can also submit a cancellation for the exact wait.

## Installed-module fixture

The bounded integration fixture uses the real persisted Store, AgentRunner,
typed settlement and ordinary `_wake_one` path. Only the external Mesh boundary
is a fixture. From a matching source checkout, point `PYTHONPATH` at the
installed package first, then `tests`, and run:

```sh
PYTHONPATH="$INSTALLED_SRC:tests" python3.12 -c \
  'import mesh_runner.named_result_wait as m; print(m.__file__); import unittest; unittest.main(module="test_named_result_wait")'
```

Check that the printed module path belongs to the installation receipt. Run the
command through the fleet package-check limiter. This verifies the installed
observer against approved/rejected/conflict, cancellation, restart, exact
binding and publication races. It does not prove a live receiving lane or
authorize enabling registration. The final API/MCP integration must separately
exercise live parent/child delivery, noise, rejection, cancellation and a true
dependency-cycle control.

Consumer installation is compatible with an older API because existing wait
kinds keep their observers and no new result wait is registered yet. Install
the consumer, then the additive API, then MCP before that live integration.
`[runner] named_result_wait_prompts` defaults to `false`: ordinary start and
full correction prompts advertise only the existing MCP commands. Enable this
boolean after the result registration API with seal v1 and MCP endpoint are installed. Typed
receipt normalization and observation are available independently of this
advertising flag.
