# One ops start inside a configuration operation

An operator can authorize one fresh start of a specific `kind:ops` work unit after applying
configuration and its release binding. The ordinary reserve, checkout, admit and launch
checks apply. The lane-local author recovery procedure keeps its typed GitLab VCS link and
authorized checkout requirements.

## Open and arm

1. Use the existing configuration operation to quiesce the service, capture the rollback
   inputs, apply the configuration and binding, then bootstrap. Keep its exclusive
   `config-operation.lock` and its journaled `pause.d/_all/cfgop-*` token throughout.
   The installed-config writer checks must continue to recognize both fences.
2. Read back the fresh Runner PID and process start identity, release, effective configuration
   digest, raw configuration SHA-256 and release binding SHA-256. Check the post-bootstrap
   pause ACK and confirm there are zero active attempts and live process groups and no
   unresolved delivery. The ops deadline is part of the authorization window.
3. Use a permanent owner-only `ops-start.lock` in the private operation directory.
   Under its exclusive lock, atomically publish the ordinary `receipt.json` with
   `phase` equal to `OPS_START_READY`. Preserve the exact `operation`, `operation_owner`
   and journaled `token` for the held scoped apply. The journal and live token are a
   hard-link pair; the journal points to this operation's receipt and owner PID.
4. Include an `ops_start` object with the following fields. Keep the receipt bytes stable
   for the duration of the ready phase.

| Field | Value |
| --- | --- |
| `schema` | Integer `2` for a harness-bound start. Integer `1` for the original lane routing contract |
| `request_id`, `task_id` | Canonical UUIDs for the one authorization and the work unit |
| `lane`, `assignee_id` | Exact Runner lane name and Mesh assignee ID |
| `authorization` | HTTPS link to the owner decision for this operation, task and lane |
| `release`, `config_digest` | Release and effective config SHA-256 from the new Runner readback |
| `raw_sha256`, `binding_sha256` | SHA-256 of the installed config and activation binding bytes |
| `runner_pid`, `runner_started_unix` | PID and process start time from the new Runner's config receipt |
| `expires_at` | Authorization expiry as Unix seconds |
| `expected_harness` | Schema `2` only. Exact name of an already configured lane alternate, e.g. `agy` |

For schema `2`, the owner decision must name the expected harness in addition to the task,
lane, assignee, request ID, configuration digest and expiry. The work unit must carry exactly
one `runner-harness:*` label, equal to `runner-harness:<expected_harness>`, and `kind:ops`.
Runner resolves the alternate for this single use even if `task_route_harnesses` is empty.
The operator must read back the same values before arming. A schema `1` receipt containing
`expected_harness` is refused. The schema `2` permission uses a new durable record version
so older Runners refuse it during rollback.

Release the phase lock, keeping the config operation lock and pause token. Preview or arm
against the existing Runner database, using the same installed release and config:

```sh
mesh-runner single-start --config "$config" --agent "$lane" --task "$task_id" \
  --request-id "$request_id" --authorization "$decision_url" --reason "$reason" \
  --ops-receipt "$operation_directory" --apply
```

Omit `--apply` for preview. If an earlier single-start record exists on the task, inspect it
and pass its ID with `--previous`. Reusing the same operation or fence for a different request
is refused. Runner uses the paused lane's regular scheduler tick. It holds a shared phase
lock from before reservation through launch registration and revalidates the live task
and receipt before spawning. For schema `2`, it also requires the routed harness, persisted
attempt harness and selected adapter to match `expected_harness` under the lock immediately
before spawning. An unreadable task or a missing, foreign, or duplicate routing label blocks
the launch. A reserve refusal, admit refusal, later pause or crash leaves
an already claimed permission spent. The durable claim prohibits retry or resume.

## Prove, close and roll back

Correlate the single-start record's attempt ID with the Runner's `launch` event (fresh
intent, turn 1, same task and lane) or the native harness launch receipt. Verify the event's
`harness` against `expected_harness` for schema `2`. A registered
permission, claimed execution, or pre-exec `turn_launch` mark is insufficient evidence.

Before rollback or watchdog recovery, take the phase lock exclusively and revoke the ready
phase in the receipt. An in-flight start holds the shared lock. After revocation, confirm
there is no live process group and no unresolved delivery. Retain the fence and record a
hold when either is ambiguous. Use the same config operation's rollback inputs, lock and
owned token to restore config and binding, bootstrap, and repeat the fresh readback and
pause ACK. Release the token only after the operation's normal post-rollback checks pass.
