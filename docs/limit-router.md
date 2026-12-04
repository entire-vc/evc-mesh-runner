# Programmatic limit router

An embedding application may pass `limit_router=callback` to `AgentRunner`.
The synchronous callback receives a frozen `mesh_runner.limit_routing.LimitRequest`:
the original lane, task, attempt, turn, harness and mode, a tuple of limit evidence
pairs, and `writer_stopped()`. These values come from the current attempt and
typed turn evidence, rather than inherited environment variables.

This hook is optional and has no configuration, command-line or subprocess
activation mechanism. Without it, `on_limit_command` behaves as before. With it,
the callback replaces that command: exceptions and values other than literal
`True` hold routing and never fall through to the subprocess command.

## Release and writer checks

The callback runs only after this Runner observed a successful end hook with
`RELEASE_CONFIRMED=1` for an admitted reservation (`RES_ADMITTED=1`). The observation
is bound to the exact attempt and turn scope. An empty gate, a best-effort release,
an unconfirmed release or reconstructed state after restart provides no grant.
The normal turn-end and pre-send quota paths may supply the observation.

Before calling the router, and again before accepting its successful result,
Runner checks its full local lane inventory, persisted attempt scope, all gate
and pending-release marks for that task, open peer attempts, process groups and
child handles. Unreadable state, malformed nonempty marks, untracked children or
an unknown lane inventory hold routing. A process attached to a closed attempt
still counts as a writer. State belonging to another task does not block routing.

The callback must call `request.writer_stopped()` again inside its route store's
atomic commit guard. This check is valid only during the synchronous callback;
it returns false after callback return, including after an exception. The release
observation is consumed once and discarded when settling finishes. Neither the
request fields nor a retained callable can be serialized as later authorization.

## Consumer responsibilities

The hook supplies a local writer-state check, not a distributed lock, account
authorization, a native usage receipt or capacity admission. A consumer must
independently read server reservations, validate account and release policy,
check its route snapshot under an atomic compare-and-set, and preserve the
original task scope. It must not infer readiness from missing state. A committed
route still requires ordinary fresh selection and admission before any launch.

This interface does not install an application-specific adapter or enable any
provider route. Such an adapter must be composed explicitly within the trusted
embedding application; subprocess environment variables cannot supply this
callback's authority.
