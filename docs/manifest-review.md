# Native manifest scope review

This opt-in queue delivers an immutable review unit to a configured independent
reviewer. It uses the bounded `source-review` execution mode, without product
worktrees, owner-card reassignment, status changes or owner turn commands. It has
its own `type: manifest-review`; `external-source-refresh` retains its existing
schema and purposes. Delivery never grants a scope verdict, release GO or install
permission. Existing release and scope guards still apply.

Enable `manifest_review_enabled = true` on the selected `[[agents]]` entry. The
normal running service advertises an authenticated consumer on every tick. A plan,
CLI invocation or configured flag alone cannot satisfy consumer admission. The
fleet start gate must support `manifest-review gate-check` against this service's
actual installed executable, release and configuration. An absent, paused, stale,
disabled or differently identified consumer refuses new submissions.

## Request schema v1

The request is a JSON object with exactly these fields. `job_id` may be omitted
only at CLI submission; the CLI then computes it. Unknown fields are refused.

| Field | Type and constraint |
| --- | --- |
| `version`, `type`, `purpose` | Integer `1`, string `manifest-review`, string `scope-review` |
| `source_task_id`, `result_task_id` | Canonical lowercase UUID strings; must be equal |
| `project_id`, `workspace_id` | Canonical lowercase UUID strings |
| `delivery_owner_id`, `reviewer_id` | Distinct canonical lowercase UUID strings |
| `reviewer_lane` | Configured lane, `[A-Za-z0-9][A-Za-z0-9_-]{0,63}` |
| `release` | String matching `0\.2\.[1-9][0-9]*` |
| `scope` | `private-ci`, `issuer`, `source-to-draft`, `public-head` or `catalog-release` |
| `subject` | Nonempty string, at most 512 characters, no characters below U+0020 |
| `subject_sha256` | Immutable scope subject hash, 64 lowercase hex characters |
| `source_sha` | Immutable source commit, 40 lowercase hex characters |
| `manifest` | Object with exactly `commit` (40 lowercase hex) and `path` (normalized relative POSIX path, no `..`, at most 1024 characters, no characters below U+0020) |
| `bundle` | Object with exactly `artifact_id` (canonical UUID) and `sha256` (64 lowercase hex) |
| `job_id` | SHA256 of UTF-8 JSON excluding `job_id`, sorted keys, compact separators, literal Unicode |

Each scope has its own subject/hash. A changed pin produces a different job and
cannot reuse an earlier receipt or result. Repeating the exact immutable request
returns the original durable receipt, including terminal failure; it cannot start
another attempt. The caller must authenticate as the current delivery owner in the
specified workspace. The live source must still match owner and project; if the
API supplies a workspace it must match too. The authenticated reviewer must match
the selected lane, consumer and workspace. Source gates are neither cleared nor
transferred by this route.

## Operator commands

Use the installed executable with its real configuration, not a source checkout:

```sh
mesh-runner manifest-review submit --config /path/to/runner.toml --agent owner-lane --request /path/to/request.json
mesh-runner manifest-review receipt --config /path/to/runner.toml --agent owner-lane --job-id JOB_SHA256
```

Submission accepts at most 16 KiB. Success exits 0 and prints one JSON receipt.
Refusal exits 2 with a fixed diagnostic on stderr; missing inputs, wrong identity,
changed source/pins, missing live consumer or a missing queue record remain errors.
The owner and selected reviewer may read the receipt. This is a local supported
CLI API; there is no separate HTTP submit endpoint.

The durable SQLite queue is `state_dir/manifest-reviews.sqlite3`. A receipt has
`version: 1`, `type: manifest-review-receipt`, the exact `unit`, and a `consumer`
snapshot (lane, authenticated agent/workspace, executable, version, config path,
module, config fingerprint and heartbeat/process identity). `state` is:

- `accepted`: durable intent; no execution is claimed.
- `consumed`: launch intent committed once, with `attempt_id` and `turn`; `session_id`
  is added when spawned. A failed/interrupted attempt is not automatically replayed.
- `result-recorded`: an existing, independently authored reviewer comment on the
  original result card has been authenticated; `comment_id` is the delivery proof.
- `failed`: validation or execution failed; `error` names the fixed failure class.

The reviewer posts the scope analysis under its own identity, including this exact
line (substitute the unit's values):

```text
manifest-review-result job_id=JOB_SHA256 scope=SCOPE subject_sha256=SUBJECT_SHA256
```

The prompt supplies an exact installed command for `manifest-review record
--config CONFIG --agent REVIEWER --job-id JOB_SHA256 --comment-id UUID`. It reads
the comment back from the result card and validates author, card, marker and
nonempty analysis. A different comment cannot replace a recorded result. The
consumer revalidates it against the exact attempt on completion. Process success
or worker prose alone fails delivery. The queue does not parse or manufacture SHIP.

`manifest-review gate-check --config CONFIG --agent REVIEWER --job-id JOB_SHA256`
is the fleet gate interface: it authenticates the reviewer and returns
`{version:1,status:"ready",job_id:...,unit:...}` only for exact accepted intent.
After consumption, `--attempt-id ATTEMPT` must match that consumed attempt for
runtime access rechecks. Wrong pins, identity, state or attempt fail closed.
