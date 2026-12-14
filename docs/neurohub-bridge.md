# External NeuroHub bridges

Set `binary` on a NeuroHub-compatible agent or alternate harness to the
operator-installed bridge executable. The Runner launches it as a child
process. Operators can supply a bridge backed by OpenCode using the existing
`pi` protocol identifier for a supported account. That identifier selects the
Runner protocol and account rules. The bridge chooses the native client.

The bridge reads the prompt on stdin. The arguments include `--model`, either
`--session-id` or `--resume`, and the assigned `--add-dir` paths. A read-only
turn includes `--read-only`. The bridge maps the Runner session ID to its native
session and checks that mapping before resuming.

The bridge writes JSON Lines to stdout:

- `session` with the Runner's `session_id`.
- `model_call` for each upstream response with its `request_id`, `model`, and
  `usage`. Native accounting extensions follow the
  [receipt contract](neurohub-native-receipts.md).
- `assistant` with the completed response `text`.
- `result` with the terminal `status`.

The bridge owns provider credentials, payment admission, the native sandbox,
and the MCP relay. The native client receives a turn-local proxy credential.
Working turns use the Runner's scoped launch context. A bridge must verify
that the MCP relay is ready before dispatching upstream. It must preserve
evidence for a dispatched request even if a later tool call fails.

The MCP server records `finish_task` and `wait_for` as typed turn outcomes.
The Runner settles the turn from those records. The bridge's assistant text
and usage receipts carry delivery and accounting evidence.

The pool observer separately publishes verified capacity from current quota
receipts. Expired wallet evidence returns the pool to `unknown`.
