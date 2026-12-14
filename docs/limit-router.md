# Limit router

An embedding application may pass `limit_routers={lane_name: callback}` to
`Runner` or `limit_router=callback` to a standalone `AgentRunner`. `Runner`
validates the named lanes and callbacks before opening state.

The synchronous callback receives a frozen `mesh_runner.limit_routing.LimitRequest`:
the original lane, task, attempt, turn, harness and mode, a tuple of limit evidence
pairs, and `writer_stopped()`. These values come from the current attempt and
typed turn evidence, rather than inherited environment variables.

With a callback, exceptions and values other than literal `True` hold routing.
Lanes without a callback use their configured `on_limit_command`.

## Installed Runner

The standard release ships with `PIN = None` in
`src/mesh_runner/_limit_router_pin.py`. A signed private activation build places
the package at `activation/limit-router.zip` in the same release and includes
one literal pin in the signed source tree:

```python
PIN = {"lane": "<configured lane>", "sha256": "<lowercase SHA-256 of the entire ZIP>"}
```

The ZIP contains `__init__.py` and the adapter's private Python modules at its
root. The entry point exports `build_limit_router(config_path, lane)`, which
returns the synchronous callback. Private modules use relative imports within
the ZIP. Absolute imports are for Python's standard library and `mesh_runner`.
The signed bundle executes as trusted Runner code.

The launch guard verifies the package and lane while holding the singleton and
records the pin in `activated-release.json` and the exec handoff. The CLI
revalidates the package against that receipt after adopting the lock, then
loads the verified bytes before constructing Runner. Activation refuses path,
digest or lane drift. The CLI supplies the callback only to the pinned lane.
Rolling back the release restores its corresponding adapter pin.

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
When the released reservation carried eligible work intake, a successful route
preserves that eligibility for the same attempt and turn across a restart.

Runner loads the verified adapter in a dedicated subprocess. The two processes
exchange JSON messages over a private socket. Each synchronous writer check
asks the supervisor for the current result. The adapter owns the
application-specific policy and the call to its compare-and-set.
A worker timeout or exit ends the current routing attempt. The next request
can start a fresh worker from the same verified adapter.
