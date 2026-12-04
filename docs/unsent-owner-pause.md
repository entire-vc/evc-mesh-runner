# Exact unsent owner recovery

`mesh-runner unsent-owner-pause` publishes a bounded request to the existing
owner tick. It never directly signals a process or modifies the Runner database.
The supported owner must have an exact `received` delivery journal without an
acknowledgement or contradictory native evidence. Changed evidence fails closed.

First inspect the owner with `--config <config> --agent <owner> --attempt <id>`.
Submit `--op pause --submit --request-id <uuid>` with the observed `--task`,
`--token`, `--turn`, `--pid`, `--stamp` and `--evidence-sha256`. A successful pause
proves that the old driver group is stopped and the capacity reservation is
released. It preserves the prompt, wake and a durable pause. This receipt alone
does not prove that the Mesh checkout was released.

## Release the paused owner's Mesh checkout

Inspect the paused owner again. Submit a new request using every fresh observed
identity field above, plus `--op release-checkout --checkout-sha256 <observed hash>`.
The hash binds the local checkout token, generation, session and request identity;
the token itself is never included in the snapshot or request. Only the exact
paused, ready owner with no process, unchanged native evidence, and a still-dead
original process group is eligible. The initial Mesh GET must match its lease.

The owner tick records a durable lease binding before invoking the ordinary
checkout release. A timeout retains the token in `release_pending`; ordinary
retry/backoff owns further attempts, and heartbeat cannot renew the cleared
attempt checkout. The command does not resume or replay the owner prompt.

Read a request's receipt with `--config <config> --agent <owner> --attempt <id>
--request-id <uuid>`. Only `released:owner-checkout` with `checkout_released=true`
is success: a fresh Mesh GET proves that the old holder/session/generation is
absent. An empty local checkout or a successful DELETE response alone is not
proof. A subsequent source unit may already hold a different lease; a repeat
never releases that new lease.

Requests and receipts are immutable. Repeating a request id reads its historical
receipt. After `unresolved:checkout-release-pending`, let ordinary retries settle,
then inspect and submit a fresh request id for a fresh read-back. The durable
binding supports this even after restart or a crash between DELETE and receipt
publication. `unresolved:checkout-readback` and `unresolved:checkout-still-held`
also preserve the pause and never certify release.

After the independent consumer has finished, explicit `--op resume` with a fresh
snapshot removes only this attempt's pause. Normal owner admission acquires a
new Mesh checkout. Keep the owner paused until that handover is complete.
