# Gemini spend attribution journal

The ordinary Gemini working bridge records dispatches in a private SQLite journal
under the Runner state directory. Runner anchors each turn before spawning the
bridge with its canonical lowercase lane, Mesh agent UUID, card UUID and, for review, the exact
40-character MR HEAD selected by the start gate. The bridge claims that anchor
once. The payment gate rechecks the HEAD before each POST. The bridge commits an
operation UUID before the provider transport sends and closes the transport after
the loopback server stops. Runner confirms settlement only after recovering the
exact successful native terminal result and matching exit status. An interrupted
turn leaves its IDs and pending entries readable. If a SQLite write lock delays
settlement, Runner keeps the same turn token in the durable prompt intent and
retries settlement after the lock clears, including after a Runner restart.

Ordinary Gemini working turns require a gate that advertises
`RES_SPEND_PROTOCOL=2` and a matching bridge that refuses the provider POST
without a schema-2 writer. Install that gate and bridge before this Runner.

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
| `turns` | Work turns and all tracked QA HEADs for this subject, with dispatches, transport open and close times, Runner settlement time, coverage epoch and conflict flag |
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
