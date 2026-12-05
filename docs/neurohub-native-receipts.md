# Native usage receipts

The optional native receipt consumer accepts only complete, correlated, final cumulative provider
usage. All four counters, including explicit cache read and cache creation, need native source paths.
UNKNOWN, partial usage, gateway zeroes and successful delivery alone do not establish token counts.

`adapters/neurohub_receipt.py` is the portable validator also used by the transport and Eval. Keep
those copies byte-identical and run each consumer's behavioural checks when changing it. The Runner
retains the validated event locally, including execution and receipt IDs, revision, original request
IDs and the source digest. Private provenance is not added to the Mesh report API.

Native input can include or exclude cache. The adapter converts it to the existing separate fresh
input, cache read and cache creation buckets; Mesh receives their sum as total input. Actual model
identity determines the provider, independently of the shared harness. Existing event formats keep
their existing accounting path, including when a log contains both formats.

Each native execution has one `tokens` meter and one Mesh report ID:
`neurohub:tokens:<execution UUID>`. It is independent of the attempt, reporting turn and harness.
The durable SQLite claim freezes the first reporting lane, task, final proof fingerprint and full
report arguments before HTTP. A conflicting final cannot replace them. The original owner drains
pending reports during subsequent settles, even if the execution is absent from the next log.
Retries retain the original body and idempotency key after a restart or configuration change.

UNKNOWN does not claim a final meter. A late COMPLETE can therefore report once even when the
original UNKNOWN turn was already settled. Several executions in one tool cycle have separate
reports; these reports omit whole-turn timing to avoid multiplying duration. Completion comments
also deduplicate native executions across the attempt's logs. Notional list-price estimates remain
estimates; they do not prove an upstream charge.

With idempotency keys disabled, a report is marked before sending and cannot be repeated after an
unknown acknowledgement. A pending keyed report is held if keys are subsequently disabled. This
retains the existing rollback preference for a missing report over a double count.

This consumer does not enable any binding or establish provider capability. Native live usage and
the exact original-request join still require upstream evidence before activation.

Transport selection is explicit: set the matching lane's CLI args to
`--usage-receipt-route acp/claude-sonnet-5-5-low` or
`--usage-receipt-route acp/gemini-4-neon-low` only after rollout review. The CLI
requires the matching account/profile and the existing persisted
`MESH_RUNNER_NEUROHUB_TURN`. This intent is supplied to every headless launch
before spawning the child. Receipt journals bind it to a caller turn: recovery
of the same intent cannot dispatch again, even if the native result was saved
before a failed stdout write. An interrupted intent stays unresolved; usage
evidence alone cannot acknowledge delivery of model or tool content. New
intents may resume a completed native session with a new operation.
