# Gemini spend attribution journal

The ordinary Gemini working bridge records dispatches in a private SQLite journal
under the Runner state directory. Runner anchors each turn before spawning the
bridge with its canonical lowercase lane, Mesh agent UUID, card UUID and the
review subject selected by the start gate. An MR review uses the exact
40-character HEAD. A post-merge operations review uses the exact Result comment
UUID. The bridge claims that anchor once. The payment gate rechecks the subject
before each POST. The bridge commits an
operation UUID before the provider transport sends and closes the transport after
the loopback server stops. Runner confirms settlement only after recovering the
exact successful native terminal result and matching exit status. An interrupted
turn leaves its IDs and pending entries readable. If a SQLite write lock delays
settlement, Runner keeps the same turn token in the durable prompt intent and
retries settlement after the lock clears, including after a Runner restart.

Ordinary Gemini working turns require a gate that advertises
`RES_SPEND_PROTOCOL=2` and a matching bridge that refuses the provider POST
without a schema-2 writer. Install that gate and bridge before this Runner.

## Operations review

The read-only preflight uses an authorized lane's normal Mesh access and the local
attempt journal. It accepts a waiting card and returns the exact Result and author
attempt when it can corroborate an unedited `finish_task` review with a typed
`ops` outcome. Its `session_id` and `turn_id` must identify a unique launch of
the author on that card in the local journal.

For a historical outcome with both fields null, the Runner operator can attest
to the exact launch using the native tool response and the Runner turn journal.
The response must carry the Result comment UUID and typed outcome UUID. Its
tool call ID must occur in exactly one Runner turn for the source attempt.
Confirm the launch family in that readback. Keep the readback as an audit
artifact and install the following JSON on macOS at
`/private/var/db/mesh-runner/ops-review-provenance/<outcome_id>.json`.

```json
{
  "version": 1,
  "task_id": "<source-card-uuid>",
  "result_id": "<result-comment-uuid>",
  "author_id": "<author-agent-uuid>",
  "outcome_id": "<typed-outcome-uuid>",
  "attempt_id": "<runner-attempt-uuid>",
  "turn_id": "<runner-turn-number>",
  "author_family": "<verified-launch-family>",
  "evidence_artifact_id": "<readback-artifact-uuid>"
}
```

Root owns the file (mode `0444`) and each parent directory. Use mode `0755`
for the provenance directory. The reader rejects symlinks, ACLs and
group- or world-writable ancestors. Publish the file with an atomic rename.
Each preflight verifies the exact live Result, outcome, launch and launch
family before accepting the binding. Removing the file revokes the historical
binding. A partially populated Mesh outcome is refused.

```sh
mesh-runner ops-review-preflight --config "$runner_config" \
  --agent "$reader_lane" --task "$source_task_id" \
  --author "$author_id" --result "$result_comment_id"
```

A compatible start gate emits `RES_SPEND_HEAD=ops-result:<comment-uuid>` and
`RES_OPS_REVIEW` as one line of JSON. The immutable fields are `task_id`,
`result_id`, `author_id`, `author_attempt_id`, `author_family`, `reviewer_id`,
`lane`, `profile` and `reviewer_family`. The receipt also carries UTC
`checked_at` and `expires_at`. Reserve and admit each require a current receipt,
with a later observation timestamp at admit and at most 30 minutes from
observation to expiry. Runner checks that the Result and author still match the
read-only sources. The reviewer must use the selected paid Gemini profile as a
different family from the author.

The associated board gate and bridge must support the Result reference and
verify the same immutable binding with fresh authority before each paid POST.
The tagged Result uses the journal's existing review-revision field and schema.

### Protected subscription review

The operator can enroll the protected review card and lane for Google AGY using
`/private/var/db/mesh-runner/agy-review.json`. The root projection contains
`version` (integer `1`), `agy_home` (the canonical absolute directory of the
enrolled AGY account) and exactly the nine immutable receipt fields above.
It pins one Result, one recorded Codex attempt, one reviewer and one subscription
profile. Use the same ownership, mode and atomic publication as for the Result
provenance file. The provenance file and live launch history still govern the
author binding. Removing the AGY projection revokes subscription admission.

Reserve and admit each return the exact `RES_PROFILE`, `RES_TASK_ROUTE` and
`RES_TASK_ROUTE_GENERATION` along with the Result receipt. Admit returns
`RES_ADMITTED=1`, a fresh receipt, and the same route generation. The task
environment command selects AGY and returns the same profile and generation as
`MESH_RUNNER_OPS_REVIEW_PROFILE` and `MESH_RUNNER_TASK_ROUTE_GENERATION`, and
the enrolled account directory as `AGY_HOME`. Before dispatch Runner also checks
the effective account directory, the Result and the launch history. AGY admission
commands, workspace MCP setup and native launch use the configured kernel
write boundary. The subscription route has no paid bridge or spend dispatch.

For every start and resume Runner calls the configured start gate with
`MESH_RUNNER_PHASE=agy-spawn` and the usual attempt, checkout and gate fields.
The admitted server reservation must include `RES_ID`, `RES_CONSUMED=1`,
`RES_GENERATION` matching the checkout, `RES_RELAY_SERVER_PIN` and
`RES_RELAY_INTENT`. Runner blocks dispatch during pending release.

The Board gate takes the local cleanup, route and projection locks, checks
the current review and route, and reads the reservation from the server.
It grants only an active `CONSUMED` reservation with the exact identity,
generation, fence, intent, profile and unexpired receipt. It sends a single
`AGY_SPAWN_V1` datagram over the inherited `MESH_RUNNER_AGY_LOCK_SOCKET`
descriptor with three `SCM_RIGHTS` descriptors in order. These are the cleanup
directory (exclusive), route lock file (shared) and projection parent directory
(shared). The gate closes its copies without unlocking and exits zero.
Runner holds the received
descriptors through native handoff and checks the receipt again before input.

A missing grant, failed hook or changed admission holds the turn. The ordinary
`end` hook receives the original reservation for confirmed release and retry.
Enable the matching Board gate before dispatching this route. To exercise
Runner from the release source on macOS with a fixture CLI and no live review,
run `PYTHONPATH=src:tests python3 -m unittest test_ops_review.SubscriptionSpawnTest`.

## Readback

Run this from the trusted Runner environment with its configured state directory
and the Mesh UUIDs for the subject.

```sh
mesh-runner spend-attribution \
  --journal "$runner_state_dir/spend-attribution.sqlite" \
  --lane "$runner_lane" --agent-id "$mesh_agent_id" --task-id "$mesh_task_id"
```

The command opens SQLite in read-only mode. The snapshot reports:

| Field | Meaning |
| --- | --- |
| `schema_version` | Version of the readback schema |
| `subject` | Exact lane, agent and task queried |
| `tracking_since` | Oldest anchor for this subject in the journal. Earlier activity is outside the visible history |
| `observed_at` | Time of the local snapshot |
| `coverage_since`, `journal_through` | Coverage interval for the latest recorded Runner process epoch. The end is the last confirmed transport close, and is null for unknown or incomplete journals |
| `turns` | Work turns and all tracked MR HEADs and operations Results for this subject, with dispatches, transport open and close times, Runner settlement time, coverage epoch and conflict flag |
| `operations[].status` within each turn | `pending` until the gateway ID, transport delivery and Runner settlement are confirmed, `correlated` when all three hold, or `conflict` when identities disagree |
| `journal_status` | `unknown` for a missing journal or subject, `incomplete` for unsettled turns, pending operations or conflicts, and `enumerated` once all recorded turns settle and correlate |
| `charge_reconciliation`, `reconciled_through` | `unknown` and `null` until the gateway-side accounting source establishes a fresh completeness boundary |

An operation UUID identifies the local dispatch. For the ordinary
`/v1/chat/completions` route, the gateway constructs
`gateway_usage_row.request_id` as `client:<X-Client-Request-ID>`. The bridge
accepts one canonical UUID from that HTTP **response** header and persists it
before reading the body. Edge `X-Request-ID` and SSE completion IDs are excluded.
A missing header stays pending. A malformed or repeated header, or the same
gateway ID on two dispatches, produces a conflict. Delivery completes after the
bridge validates the response and returns it over the native loopback transport.

Consumers match the exact persisted ID against the gateway ledger. Reads leave
`journal_through` fixed. Restart or reinstallation starts a new epoch with its
first anchor. Intervals beyond the returned boundaries, gaps between epochs and
gateway ingestion have unknown coverage. Schema-1 rows remain readable, with
gateway IDs preserved and settlement unknown. A failed delivery, missing call
count or uncorrelated response keeps the journal incomplete.
