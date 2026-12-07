# Exact decision admission

An optional `gate_owner_admission` on one agent permits one existing work attempt to
resume its existing session for a pending decision. `human_gate_flag_holds` must stay
`false`; setting both the pin and that flag to `true` is a configuration error.

```toml
gate_owner_admission = { subject = "/absolute/path/subject.json", sha256 = "<64 lowercase hex characters>" }
```

The immutable UTF-8 JSON file has exactly these fields:

| Field | Value |
| --- | --- |
| `version` | integer `1` |
| `workspace_id`, `owner_agent_id`, `task_id` | exact identifiers |
| `attempt_id`, `session_id` | existing persisted attempt and session |
| `marker_comment_id`, `decision_comment_id` | exact current marker and decision |
| `baseline_turns` | positive integer, equal to the persisted turn count |

Identifiers are opaque strings of at most 128 ASCII letters, digits, underscores or
hyphens, starting with a letter or digit. Duplicate JSON keys, unknown fields, missing
fields, a changed digest or unreadable evidence refuse admission. A new decision or
replacement session requires a newly authorized pin.

Both the runner and a compatible external start gate use `gate_owner.py` to check a
fresh task and the existing SQLite database. The live gate must remain set, its clear
path must be `withdraw_marker`, and its pending decision, marker, owner and assignee
must match. The existing attempt must be waiting or ready with a blocking work wait,
the exact session and the baseline count. Immediately before process creation the
runner checks again, requiring its own `starting` transition.

Probes and external checks are read-only. The ordinary decision claim remains retryable
after a refused start. Only the ordinary successful process registration increments the
turn count and spends the decision. A nonblocking kernel lock protects the same attempt's
existing launch journal from concurrent retries; process exit releases the lock. The
persisted count prevents duplicate launch after restart. A missing native session refuses
instead of creating a replacement conversation.

The runner supplies a compatible external gate with `MESH_RUNNER_GATE_OWNER_CHECK`, a
JSON pair containing the interpreter and the installed `gate_owner.py` path. This pair
identifies code, not authorization. The helper independently reads the deployed config,
the pinned bytes and the existing database in read-only mode; its only successful output
is the exact decision identifier. The external gate must check both reserve and admit.

Activation and removal use the deployment's normal config transaction, including drain,
receipt verification and rollback to the saved config. Shipping these fields does not
activate admission. Removing the pin disables this exception without clearing the human
gate or modifying any claim, attempt or decision. Keep the subject file unchanged while
the pin is installed. No claim command or manual database repair is part of activation.
