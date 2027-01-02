# Mesh Agent Runner

Runs Claude Code and Codex agents on their [Mesh](https://github.com/entire-vc/evc-mesh) tasks.

- **Several sessions per agent.** One Mesh agent identity works on up to its own
  `max_concurrent_tasks` tasks at once — each task in its own native session
  (Claude session id / Codex thread id). No extra agents, no copies of its rules.
- **One worktree per task, from a warm pool.** Parallel writers never share a
  checkout. Clean worktrees are reused, so dependency installs and build caches
  survive; a worktree with uncommitted or unpushed work is kept, never wiped.
- **Explicit turn commands.** Agents end each turn through Mesh commands such as
  `wait_for`, `continue_next` and `finish_task`. Mesh validates and records the
  outcome; text in a comment or final message does not end a turn.
- **Waits resume the same session.** `wait_for` declares a pipeline, merge request,
  card or external event to await; `ask_agent` and `ask_human` request a decision.
  Once the turn process exits, its execution slot is free and its session and
  worktrees are kept. The matching event resumes the same conversation; a human
  question waits for its answer or for the human gate to be lifted.
- **Independent review and a configurable merge gate.** Review routing assigns a
  reviewer from the configured registry. With a merge command configured,
  `wait_for on=merge` runs the gate for the specified MR head, then returns the
  result to the author for delivery and verification.
- **Team policy stays in configuration.** Agent profiles (`CLAUDE.md`, skills, MCP
  config), an optional preamble and the configured merge command define team
  rules. The runner schedules work, isolates checkouts and coordinates the
  turn, review and merge lifecycle.

Status: actively developed, **0.2.x** release series. For the exact version of this
checkout, see [package metadata](pyproject.toml). Python ≥ 3.11; the core uses the
standard library, with optional dependencies for signed receipts.

## Quick start

```sh
pip install .
```

Minimal `runner.toml`:

```toml
[runner]
mesh_url = "https://mesh.example.com"
state_dir = "~/.local/state/mesh-runner"

[[agents]]
name = "builder"
key_file = "~/.config/mesh-runner/builder.key"   # Mesh agent key, chmod 600
harness = "claude"                               # or "codex"
profile_dir = "~/agents/builder"                 # rules, skills, MCP config

  [[agents.repos]]
  name = "app"
  base = "~/src/app"
```

```sh
mesh-runner once   --config runner.toml   # run one poll pass and print status
mesh-runner run    --config runner.toml   # run the service loop
mesh-runner status --config runner.toml   # inspect active attempts
```

See [Configuration](#configuration) below for all `[runner]`, `[chat]`, `[gitlab]`, and `[catalog]` options.

## How it works

```
Mesh agent ── cap = max_concurrent_tasks
   └─ attempt (task) ── native session ── worktree(s) ── Mesh checkout while running
```

Each tick, per agent: settle finished turns → check wake conditions → resume
woken tasks, then start new ones while active sessions < cap → heartbeat
checkouts. Each task keeps its own native session and isolated worktrees.

1. The agent works on the task and calls exactly one Mesh turn command.
   `continue_next` records completed work and requests another turn; `wait_for`
   parks it on the declared event; `finish_task` always names its target:
   `to=done` records delivery evidence (an independent verdict on the current
   head, criteria met), `to=review` sends a live result to acceptance. Mesh
   refuses it without `to`. Questions and hand-offs have their own commands,
   listed below.
2. Mesh stores a typed outcome. The runner settles it only after the harness
   process **and all its children** exit, so a background command keeps the slot
   busy instead of racing the next writer. Waiting releases execution capacity
   while preserving the task's conversation and worktrees.
3. Review routing selects an independent reviewer for work sent to review.
   A `Verify: SHIP @<full-head-sha>` verdict applies to that MR head; a changed
   head needs a new verdict. The author remains responsible for delivery.
4. When enabled, `wait_for on=merge` invokes the configured merge command for
   that exact head. The command enforces the project's CI, review and hold rules;
   the runner re-reads the MR state and wakes the author when it is merged,
   blocked or changed. An independent SHIP on the linked, open MR can start this
   wait automatically. `wait_for on=mr until=merged` only observes an MR.
5. After merge, the author installs or publishes the result where required,
   verifies its ordinary user path, and calls `finish_task to=done` with the evidence.

See [docs/architecture.md](docs/architecture.md), the outcome contract below and
[Merge waits](#merge-waits-merge_command) for configuration and failure handling.

## Outcome contract

The agent ends each turn by calling exactly one Mesh turn command (a Mesh MCP tool, `task_id` =
the card). Mesh records the outcome as a typed row, writes the comment and keeps or releases the
checkout; a refused command writes nothing. The runner reads only these typed records.
Comments and final messages are prose, never turn commands.

```
wait_for on=card target_task_id=<card> [target_condition=shipped|deployed|accepted|artifact_published criterion=<result>]
wait_for on=mr project_path=<group>/<project> mr_iid=<iid> until=merged|green|changed [after_sha=… after_pipeline_id=… after_status=…]
wait_for on=pipeline project_path=<group>/<project> pipeline_id=<id> until=finished|green|changed
wait_for on=merge project_path=<group>/<project> mr_iid=<iid> after_sha=<full head sha>   (opt-in, see Merge waits)
wait_for on=registered registration=queue
wait_for on=time until_at=<RFC3339 with offset> event_ref=<stable reference> source=<https-url|comment:<uuid>|artifact:<uuid>> why=<…>
ask_agent to=<agent> question=<question>
ask_human to=<username> question=<one question, with the recommended default>
continue_next note=<what was done, what is next>
finish_task result_kind=change|defect|research|content|ops evidence=<proof> to=done|review
hand_off to=<agent> why=<what they must do, what is done>
```

The full grammar the agent sees each turn is `outcome.contract()`. Waits declared before this
contract (persisted with their `kind`/`target`) keep working: the runner evaluates the stored
fields and never re-reads the old line.

A time wait (`on=time`) requires a specific external event with a known, future timestamp from the
cited source: a scheduled job/window or an approved measurement endpoint. Provider quotas,
account resets and Retry-After are account routing, never a task wait. Explain why that time and
the cancellation condition in `why`. The runner validates structure, not the truth of the cited
evidence. Bare dates, relative intervals and polls are rejected; MR/CI/card/question dependencies
use their own `wait_for` kind or `ask_agent`/`ask_human`. Missing GitLab configuration
retains a visible integration-blocked event wait, without manufacturing a retry deadline.
Internal transport retries/backoff stay internal and never become task `start_after`.

A time wait on a card whose merge request is open is refused too: the MR's CI result and its
merge are the events. The runner takes the card's merge request links from Mesh and confirms the
open state with the forge; the refusal names the `wait_for on=mr`, `on=pipeline` or `on=merge`
command that fits the head pipeline's state (a failed or manual head gets its action first). A
persisted time wait is checked the same way at most every 10 minutes and its session is resumed
with that hint; only the runner's own schedule of it is removed. Links or a forge that cannot be
read, or a link no configured forge serves, accept the timer and log why. Review attempts are not
checked.

Invalid declarations get the normal bounded correction turn, then a visible failed attempt
with a repair owner and action. That correction hold survives restart, cooldown and the next
UTC day; another author's correction comment or the same identity's explicit newer
`continue_next note=<what was corrected>` releases it. Ordinary own comments, older `continue_next` outcomes and
runner notices cannot release it. It never writes task `start_after`.
Apart from provider quota and an open merge request (above), existing persisted time waits are
not retroactively guessed invalid: preserve them until an
explicit audit records the source and either confirms the external deadline or posts a
correction and clears that specific wait. The runner does not migrate old waits by itself.
The fields enforce an evidence contract; they do not prove the external source is truthful.

If no readable outcome was recorded, the runner asks once in the same session.
A second turn in a row without a readable outcome puts the task back in todo with the same lane until new input arrives (a comment,
a change to a linked merge request or pipeline, a closed dependency: the same inputs that
restart a capped task; no timer). The
third turn in a row without a readable outcome on the task (any lane; a readable outcome resets the count) hands it to the lead. A task that was handed up
for this reason is only ever kept by the lead that receives it, never handed further up.


Observable waits are polled without starting the agent while their target is healthy
and unchanged; time waits wake at their deadline. Age re-checks apply to unreadable
or unavailable targets and human gates, first after 2 hours, then every 6 hours, without counting against the daily wait budget. An `ask_human`
question to a person retains its separate one-day re-check. A pipeline or MR wait with no
GitLab/GitHub observer is not re-checked by age: it stays integration-blocked until the
observer is restored. An `on=card` wait whose card is itself waiting on this agent is woken as a cycle.
A plain `on=card` wait (no `target_condition`) waits for the target's code: it ends as soon as every
merge request linked to the target is merged or closed and at least one is merged (Mesh link status,
confirmed by GitLab), also when that is already so at the declaration. Mesh's status alone never ends
it: with no GitLab observer, or for a merge request this GitLab does not hold, it waits for the closing. Each merged set is told once:
a wait declared again on the same target sleeps until the target closes, unless another merge request
of it merges. A target without a merge request ends the wait by closing, as before.

A parked typed refill can adopt a queue
wait without a turn. The newest machine timestamp selects the source; its typed
contract must be strictly valid and all sources at that timestamp must agree.
A newer integer source can supersede an older malformed contract without editing
history. A typed source missing its machine timestamp remains UNKNOWN. Adoption
preserves an existing future time deadline and the card's fresh `start_after`:
it waits until both have passed before removing the old schedule. Markerless
legacy cards are not inferred from their title or automatically migrated.

After observing a known CI result, declare a wait with that baseline rather than
waiting for that same result again:

```
wait_for on=mr project_path=group/project mr_iid=56 until=changed after_sha=<full-head-sha> after_pipeline_id=14845 after_status=failed
wait_for on=mr project_path=group/project mr_iid=56 until=green after_sha=<full-head-sha> after_pipeline_id=14845 after_status=failed
```

The baseline is explicit machine metadata, never inferred from the explanation.
`changed` accepts a different head/pipeline/status observation; `green` requires a
changed successful pipeline on the current head. A pending pipeline does not
satisfy `green`. `on=pipeline pipeline_id=14845` takes the same fields for
retries of that exact pipeline (the baseline ID must match). Missing/malformed CI
observations remain UNKNOWN and do not acknowledge a result. A wait without a baseline
keeps its existing behavior, including an immediate wake on an already failed CI.

The `after_*` fields may be left out: `wait_for on=pipeline project_path=group/project pipeline_id=14845 until=green`
(also `until=changed`, and `on=mr` with `until=green|changed|merged`) takes the
CI/MR state read at the moment the wait is declared as its baseline. A target that is
already final (a pipeline in any terminal status, a merge request merged or closed), or that
cannot be read, leaves the plain wait; only a non-final target keeps a typed baseline.

A wait can name the jobs it is about: add `required_jobs=[<job>,<job>]` (GitLab job
or trigger bridge names) to `until=changed|green`, with or without the baseline:

```
wait_for on=pipeline project_path=group/project pipeline_id=22634 until=green after_sha=<full-head-sha> after_pipeline_id=22634 after_status=manual required_jobs=[browser-tests]
wait_for on=mr project_path=group/project mr_iid=56 until=green required_jobs=[e2e]
```

The predicate is then read from those jobs (the latest try of each), not from the
pipeline status: once every named job is final the wait wakes, `until=changed` on any
final result and `until=green` when all of them succeeded; a failed, canceled,
skipped or manual named job under `until=green` wakes once with an action-required
notice. Jobs outside the list are ignored, so a pipeline left `manual` by unstarted
sibling jobs no longer holds back a target job that has finished. A retried job is a new
observation. A named bridge is resolved from the pipeline's trigger jobs and its exact
attempt ID is retained across checks and restarts. Its success means the trigger succeeded;
it does not certify the downstream pipeline or deployment. Ambiguous bridge names, missing
pinned attempts and incomplete job/bridge reads cannot satisfy the wait.
An `on=mr` wait reads the jobs of the MR's current head pipeline. A name the
pipeline has no job for, `required_jobs=[]`, a GitHub run, or a result already delivered to the
agent is sent back at declaration. On a pipeline, `required_jobs` with `until=finished` (the
default) is read as `until=changed` with the state of the moment as its baseline. Sibling jobs are never started and no timer replaces the event.

An ordinary `on=pipeline until=green` wait with a baseline also gives one
action-required notice when that exact pipeline and SHA have finished with
`failed`, `canceled`/`cancelled`, or `skipped`, or are blocked in aggregate `manual`
status. Optional manual jobs in a running or successful pipeline do not
trigger it. This notice does not satisfy `success`, close the request, waive a
budget, retry a pipeline or start a manual job. It asks the owner to inspect the
outcome and take the next authorized step or wait on a new concrete action;
manual status requires arranging the required review or authorized action while
preserving project and human gates. Its durable receipt
is separate from completion and is acknowledged only with an actual writer
launch; a pending READY notice survives restart and admission refusals. The same
pipeline/SHA/status observation is not delivered again, but a new requested identity
can be. Later success still has its normal, separate wake. Missing/stale identity
never produces this notice or success; existing bounded UNKNOWN-error recovery
remains diagnostic only. Review and exhausted-budget observers do not use this
action path.

A typed wait that nobody will bring about is sent back at declaration instead of
being parked, and counts against the daily wait budget like any idle wait:
`on=pipeline until=green` on a pipeline that is already `manual`, `failed` or
`canceled`, and `on=mr until=merged` or `until=changed` on the task's own open merge
request whose head pipeline is `success` or `manual` and which has no label starting
with `verified-by:`. The merge
request is the task's own when it is linked to the task, names the task id in its
title, description or source branch, or was authored by the agent's GitLab user:
`gitlab_username` in the agent's block (default: the agent name lower-cased; `''`
turns the author rule off). A merge request authored by anyone else is not the
task's own unless it is linked or names the task. The returned turn says what will not happen and the next step (run the review
and the merge, or fix/retry and wait on the new result). A target that cannot be read
keeps the wait as before.

An `on=mr until=merged` wait on any open merge request that will not merge as is is sent back
too: one that GitLab reports in conflict with its target (`has_conflicts`, or
`detailed_merge_status` `conflict` / `need_rebase`), and one whose head pipeline is
`failed`, `canceled` or `skipped` once that result was already delivered to the agent
(a red head not yet delivered is accepted once, so the owner notice reaches it). The
turn names the way out: fix and push (or merge the target branch into the MR branch and push;
never rebase or force-push a pushed branch), get the review verdict on
the new head, then `wait_for on=merge` when a merge gate is configured. While such a
wait is parked, the owner is told once per head when the MR enters a merge conflict.

These owner notices and send-backs (red head, conflict, behind, failed named jobs) go only to the
MR's own task, by the rule above. A task that waits on someone else's MR is not asked to push into
it: it is told once per head and cause whose MR it is (the card the MR is linked to in Mesh, found by
the ids the MR names and the agent's other open cards) with a ready
`wait_for on=card target_task_id=<card>`, and a merge or success wait it declares again on that MR
stands. An `until=changed` wait on its already red head is still sent back, with the same owner text
and no push instruction; one woken by a new red result carries that owner text too. Two sessions pushing the same fix into one branch is the failure this
prevents.

An `on=pipeline` wait (`until=changed` or `until=green`) on a pipeline in the
terminal `canceled` or `skipped` state with no queued or running job is sent back once
per target and status: no retry is coming, so nothing will change it. The turn names the
newer pipeline of the same ref when GitLab has one, with a ready `wait_for on=pipeline` for it.
If the agent declares the same dead wait again, it is kept as an ordinary wait and the
runner records a `dead_pipeline_rewait` mark instead of bouncing again.

To wait for the merge itself rather than CI, declare an explicit MR-state wait:

```
wait_for on=mr project_path=group/project mr_iid=56 until=merged after_sha=<full-head-sha> after_status=opened
```

Copy the observed opened MR's SHA; it records the baseline and is **not an approval
pin**. A different head may merge. Green/manual CI, new pipelines and new heads do
not complete this predicate. `merged` completes it; `closed` without merge wakes
once as terminal failure, never as successful merge. A missing/invalid terminal
RFC3339 timestamp (full date/time with seconds and explicit timezone) or unavailable
observer remains visible as `wait_observation: unknown`;
it neither acknowledges the result nor triggers an age wake. Restore observer
access to recover observation; existing addressed comments and human/ownership
gates retain their normal behavior. Malformed explicit fields are rejected, never
silently treated as legacy waits.

MR-state delivery uses the existing atomic receipt transition, scoped to agent,
source task and exact MR target. State plus terminal timestamp suppresses the same
terminal event across replacement attempts/review/restart; reopening and closing
again with a new timestamp is a new event. No additional poller or schema is added.
This is opt-in too: the current owner declares it on a normal turn after
checking the actual MR. Existing legacy or typed CI waits are not rewritten.

#### Merge waits (`merge_command`)

Once a review verdict covers the MR head, the only thing left is often a deterministic merge
script that may answer "queued behind pipeline N" several times. `wait_for on=merge` hands that loop
to the runner so no model turn is spent on it. It is off unless `[runner] merge_command` is set
(and a `[gitlab]` section exists); otherwise the declaration is sent back with a clear message.

```
wait_for on=merge project_path=group/project mr_iid=56 after_sha=<full-head-sha>
```

While the wait is open the runner runs `merge_command` (an argv template, no shell; placeholders
`{target}` `{project}` `{iid}` `{sha}`) in `merge_command_cwd`, with the same environment it builds for
that agent's sessions (so it acts under the lane's identity), and judges the result by a fresh read of
the merge request, never by the command's text:

- MR state `merged`: the agent is woken once ("MR !56 merged at `<sha>`: deploy / verify ...").
- The merge command reports a queued pipeline through its output protocol
  (separate from the agent's Mesh turn commands): the agent stays asleep. The
  command is run again when that pipeline or the MR's head pipeline reaches a final
  status, and in any case every `merge_rerun_minutes`; once the wait has been
  queued for 24 hours the agent is woken with the run history.
- The last line is `⛔ MERGE RIGHTS <project>!<iid> ...` with a non-zero exit (every check passed, but
  the lane's GitLab identity may not merge into the target, e.g. a Developer on a protected branch):
  the merge goes to the card's nearest lead that this runner runs (its `lead`, then
  `project_leads`), as one merge-only card (`docs/reviewer-merge.md` § Merge rights). The agent stays
  asleep and is woken when the MR is merged, closed or moved, or when that card closes without the
  merge, or when the lead's own gate on that card ends with the same line (the lead may not merge
  either). No such lead: the agent is woken with the reason.
- MR head differs from `after_sha`, MR closed, a non-zero exit, a refusal, a timeout, or any other
  output: the agent is woken with the tail (last 40 lines) of the command's output.

| key (`[runner]`) | default | meaning |
|---|---|---|
| `merge_command` | unset (feature off) | argv template, e.g. `["tools/merge", "{iid}", "{project}", "--expected-sha", "{sha}"]` |
| `merge_command_cwd` | runner cwd | working directory of the command |
| `merge_rerun_minutes` | `5` | fallback re-run interval while queued |

One run of the command is killed (with its process group) after 15 minutes.

**Merge on an exact job's start.** To arm the same gate before a downstream deploy starts,
declare the ordinary merge wait with this reserved, exact `note` value:

```
wait_for on=merge project_path=group/app mr_iid=56 after_sha=<full-target-head-sha> note="merge-on-job: group/deploy#71/91@<full-source-sha>"
```

Here `71` is the source pipeline ID and `91` its exact job ID, both in `group/deploy`.
The source SHA is that pipeline's own commit SHA, including for a downstream pipeline;
it must match the job's embedded pipeline and commit. Names, latest pipelines and retried
job IDs are never substituted. The target must already have an independent review on
`after_sha`, required CI and all other ordinary gate prerequisites. Keep it held while
preparing the pair, register the wait while the source job is still pending/manual,
then remove the target's blocking labels before allowing the source job to start.
A SHIP can itself arm an ordinary immediate merge wait, so finish that preparation
before releasing the hold. A source that already started before registration is refused.

In service mode a dedicated observer checks these registrations every five seconds,
independently of lane ticks, without starting an owner session. On a fresh `running`
job with a valid `started_at`, it claims the event durably in SQLite and invokes the
unchanged configured merge command under the target lane's fresh identity. The normal
SHIP, required CI, hold, Draft, no-merge, pause and merge-order checks still apply.
The target SHA is pinned: this wait never follows a rebase to another HEAD.

Each source/target/HEAD pair is dispatched at most once per card, including after a
restart, registration replay or a change of the card's owner lane. Refusal, queued CI,
merge-rights handoff and an ambiguous crash consume the event; there is no delayed retry
or alternate merge path. Check the
result and prepare a new exact source if another attempt is needed. A source that ended
before it was observed is refused. API outages retain the registration; they cannot
establish overlap. Ordinary comment/ownership/pause behavior remains in effect.

The wake text and stored wait contain a `merge-on-job receipt` with `runner_version`,
source, target SHA, registration/start/observation times, gate exit and fresh target/source
results. `overlap=true` requires an actual exact-HEAD merge with `merged_at` inside the
observed source job's interval and a successful gate exit. Gate dispatch or exit zero alone
does not establish overlap. A crash before completion persistence leaves `overlap=false`
and never repeats the command. The five-second observer is not a timing guarantee: a
short job, slow gate or unavailable API can yield no merge or no overlap proof.

**Merge order.** A card that may merge only after other code names it in its description, one line
per predecessor (the line may sit in a list item or in backticks; prose is not read):

```
merge-after: #0123abcd
merge-after: group/project!12
```

A merge request may also be given by its GitLab URL. While any predecessor is unmerged the gate is not
run and the merge wait stands, whoever declared it (the author, or the runner on a SHIP verdict, whose
declaration note then names what it waits for). A predecessor card is merged when every merge request
linked to it is merged or closed and at least one is merged, each confirmed by this GitLab (a request
on another forge holds until the card is done), or when the card is done; a named merge request when it
is merged. The author's own `wait_for on=mr ... until=merged` on another merge request, replaced by the
runner's merge wait on a SHIP, is carried into it as one more predecessor, with or without a baseline
(`after_sha`) and also when that merge request cannot be read; when Mesh cannot say which wait the
author holds, the runner declares nothing and the verdict reaches the author. The author is woken with the
reason, and nothing is merged, when the order can no longer be met: a predecessor card cancelled before
its merge, a named merge request closed without merge, a `merge-after:` line that names nothing
readable (a bare `!12`, a typo, an empty `merge-after:`), or a card Mesh does not find on three checks in a row. Anything else
unreadable holds: the order is never assumed met. The line is read afresh before every run, so one
added while the wait stands holds the next run.

After a review verdict of someone else (`Verify: SHIP @<sha>`) names the head of the card's one
open, non-draft GitLab merge request, the runner does not start the author only to declare this wait:
it first runs the configured `glab-merge` on that exact head with `--check-only`. The gate resolves
the official review route and any other eligible evidence, including a saved lead acceptance when
`--use-lead-accept` is configured. The author follows the ordinary session path if the gate cannot
confirm evidence or its command lacks a supported read-only check. The runner logs the reason.
When the check admits the head, the runner declares `wait_for on=merge` through its own checkout
and parks an attempt without a session. The gate runs on the next wake check; the author's first session starts on
the gate's answer, with that answer as its event. The same applies when the reviewer hands the card
back to the author (todo / in progress) instead of leaving it in review: the work start declares the
wait instead of starting the author, and the author's earlier session goes on, when it can, on the
gate's answer. The author's own verdict, a verdict naming no commit, several open merge requests, a
draft, `merge_command` unset, a declaration Mesh refuses or a comment of someone other than the
reviewer after the verdict keep the ordinary path (the author is started with the verdict); each
verdict is tried once. Explicit merge waits use the configured merge command directly.

This is an explicit opt-in contract, not a migration of existing stored waits. Stored
pipeline / MR waits declared without a baseline retain their current completion semantics;
switching those untyped aliases can still repeat an already known failed result.
For a live affected task, its current authorized owner should read the exact current
MR head/pipeline/status and, on its next normal turn, declare `until=changed` or
`until=green` with that baseline. Do not rewrite other tasks, mutate Runner state,
force a wake, or substitute a guessed baseline. Updated instructions reach existing
sessions only when the normal harness/prompt lifecycle supplies them; an operator
may give the specific owner a scoped migration note, respecting human/ownership gates.
Confirm the next stored wait carries `ci_change`, that the unchanged baseline starts
no new writer, and that a qualifying subsequent observation does. Historical legacy
loop suppression is not claimed until that task has adopted the typed contract.

Delivery receipts belong to the agent/source task and canonical project/pipeline,
so MR/pipeline aliases, restarts and replacement attempts cannot redeliver the
same last observation. A waiting wake and its receipt commit together with the
durable `ready` state and wake text. Review eligibility only observes; its receipt
commits with the successfully spawned attempt's `running` state. A crash between
process creation and that commit may replay; this is not distributed exactly-once
delivery. Unrelated linked pipelines and review age cannot bypass a typed wait;
addressed comments, review verdicts and existing ownership/human gates still apply.
No new service, configuration, query cadence or database schema is introduced.

A wait declared right after the previous wait was met (the time came, the card
closed, the pipeline or merge request moved, the gate lifted, the awaited answer came)
is the next step of the work, not churn: it counts against `daily_step_budget` (24)
instead of `daily_wait_budget` (8), so a task moving through several CI rounds is not
stopped for the day while an endless retry loop still is. The idle-wait budget counts
waits since the last verified CI step that day, across attempts and runner restarts.
A changed terminal pipeline result (on the current head for MR waits) or an MR
merge/close delivered by the watcher resets it only when the next outcome is a new
step. Each pipeline identity counts once per agent/task, shared across MR/pipeline
spellings; status flapping cannot reset it again. Already-final seeds, timers,
comments, card/decision steps and unknown observations do not reset idle waits.
Previously recorded outcomes have no CI receipt and are not reclassified. The daily
`continue_next` and step caps still apply; UTC midnight starts a new daily budget.

By default any comment by someone other than the agent wakes a waiting session
(`comment_wake = "all"`). With `[runner] comment_wake = "addressed"` a comment written by
another agent no longer ends a pipeline, MR, merge, card, time or decision wait early unless it
@-mentions the waiting agent, comes from an author listed in `comment_wake_always_from`,
or (decision waits) is written by the addressee or carries an `Answer:`/`Decision:`
marker. A comment that opens with an FYI marker (`FYI`, `**FYI`, `[FYI]`, `fyi:`, or a first
bold or heading line with `(FYI`) does not wake by authorship alone, so an `always_from`
author's cross-posted note stays quiet unless it @-mentions the waiting agent. A person's
comment always wakes on these comment-driven paths, and so does a comment whose author kind
the API does not state. Card and merge waits still end on their own event (the
awaited card closing or shipping, the MR merging or closing). A held-back comment is
not lost: the session reads every comment since its previous turn when the wait ends for
its own reason. Measured on one fleet over a week, such a wake ended in an unchanged
re-declared wait in about a quarter of the cases.

An active human gate keeps a blocking `ask_human` wait asleep until a person comments or the
gate lifts. Operators can set `author_id` (an agent UUID) and `prefix` in
`[runner.human_gate_return]` to recognize a producer's return of the current ask. This wakes
the assigned ask owner once in its saved session on lanes whose start gate handles human
admission (`human_gate_flag_holds = false`). The owner keeps control of the open human gate.
A subsequent human reply or pending decision follows the ordinary start gate.

A decision wait whose addressee has a request card still wakes on every comment the addressee
writes on the waiting card, progress notes included. `decision_wake = "answer"` on one
`[[agents]]` block narrows that to an answer for that lane: a comment on the
request card from its addressee or a person, or the request card closed; or, on the waiting card,
a person's comment, an @-mention of the waiting agent, a comment that opens with `Answer`,
`Decision`, `Ответ` or `Решение` (or contains `Answer:`/`Decision:` at a line start), one that
quotes the request card id, or an author listed in `comment_wake_always_from`. Other notes stay
in the thread and are read at the next wake, or at the wait's first re-check interval if nothing else ends it. The request text then tells the addressee to start
the answer with `Answer:`. A wait without a request card keeps the default (`"any"`). Measured,
the filter removes the repeated-wake waste for a lane whose addressee posts many notes, and
delays real answers that arrive as plain comments, so enable it per lane, not fleet-wide.

A decision request belongs to its source task, resolved recipient and question
(with whitespace normalized). An observational comment or periodic re-check wakes
the session but keeps the unanswered request. Restarting or replacing an attempt
reuses it; changing the recipient explicitly supersedes it. Source-task
completion or cancellation closes it, while an infrastructure failure or source
reassignment retains it. Ownership is checked again before reuse or supersession.
Failed closes and terminal sources are reconciled at most once per five minutes
per retained question, with at most ten questions checked per pass.

Within 24 hours of filing a request, a new
question from the same source to the same agent does not file another card: the question is
added as a comment on that request, which is reopened (assignee kept) if it was closed, and the
wait is bound to it. A different source or addressee files a new request as before. When the
new question repeats the previous one verbatim (whitespace collapsed, case ignored) and the
addressee has already commented after it was asked, the wait is sent back at declaration with
the start of that answer: the same question gets the same answer, so the agent waits on the
event that changes it or asks something else. People are never asked here.

Three kinds of decision wait to an agent file no request at all (always so; the former `[runner]`
switches for them are retired, see [Retired options](#retired-options)):

- Live task: the question names exactly one other task (`#<8hex>` or its
  uuid) that the addressee holds and is working on (todo, in progress or review), such as "pass
  the handback from #x when ready". The addressee could only answer "not ready yet", so the wait
  becomes a card wait on that task (its `blocks` edge included): it wakes when the task closes or
  ships, or when the addressee comments on it. Nothing is posted to the addressee. A task held by
  someone else, a closed or backlog task, or several named tasks file the request as before.
- Identical question: the same question again (case, whitespace, trailing punctuation
  and trailing references to the asking task ignored) from the same asker and source to the same
  agent is attached to the request that already carries it, open or closed within
  24 hours: no new card, no comment, no reopen, since each of those starts a new
  session for the addressee. Only a changed question is asked on that request (and reopens it) as
  above. A closed request attached this way hands the question back to the asker after the
  first re-check interval (2 hours) unless a comment answers it first.
- Asker's default: the question states the asker's own proposed default (`default:`,
  `proposed:`, `if no objection`, `дефолт:`, `по умолчанию:`, `предлагаю`, `рекомендую`) and no
  hard rule (the built-in keyword and label lists in `asks.py`) matches it. The runner posts the question on
  the asking task, @-mentioning the addressee, which may object there, and the asker continues
  with its default at once (counted like a `continue_next`). Hard questions and questions to people are
  asked as before.

Each is logged in `runner.log` and recorded as an attempt event (`decision_to_card_wait`,
`decision_attached`, `decision_default_proceeds`); the first and the last are also written to
`events.jsonl`.

New decision requests can opt into no-Git metadata admission for explicit resolved
recipient UUIDs with `[runner] decision_request_metadata_only_recipients = [...]`
(default `[]`, OFF). Existing and ambiguous requests are never relabelled. This
setting is loaded at Runner startup; see [rollout and rollback](docs/decision-metadata-producer.md).

The existing answer contract is unchanged: a comment from the addressed recipient,
or an explicit `Answer:`, `Decision:`, `Ответ:` or `Решение:` marker, is an answer.
The runner does not infer approval from language or distinguish automated noise
from other comments by that recipient without an explicit API contract.

A decision create with an ambiguous API result (timeout, 5xx, crash before the
returned ID was recorded) is held in state `creating` and settled by the runner. The
request body carries `[runner decision-key:<hash>]` and a per-create
`[runner decision-create:<id>]` marker. Each reconcile pass searches the source
task's project for a card with that marker: a match is adopted and the normal
lifecycle continues. Only when the create window (10 minutes) has passed, two
searches found nothing, the source is still open and the lane still waits on the same
question, the create is repeated once with the same marker. A card found for a lane that moved on is closed, not adopted. A failed search never
triggers a create. The Mesh API offers no server-side idempotency; this is
search-before-retry, not exactly-once.

## Configuration

```toml
# runner.toml
[runner]
mesh_url = "https://mesh.example.com"
state_dir = "~/.local/state/mesh-runner"

# interactive_idle_minutes = 60           # a warm interactive session idle this long is closed
# interactive_max_sessions = 20           # live interactive sessions on this host, all agents
# interactive_close_on_wait_kinds = ["decision", "blocking", "human", "gate"]
# interactive_evict_free_pct = 0          # soft eviction below this free RAM percentage
# interactive_evict_swap_mb = 0           # soft eviction at or above this used swap in MiB
# turn_first_output_minutes = 0           # end a turn whose harness has not replied this long (0 = off)
# turn_idle_minutes = 0                   # end a turn with no progress this long (0 = off)
# basic_auth_file = "~/.config/mesh-runner/mesh-basic-auth"   # "user:pass", a Mesh behind HTTP basic auth
# review_own_hold_hours = 1               # own work in review waits this long for someone else
# comment_wake = "all"                    # "addressed": agents' unaddressed comments do not end a pipeline/MR/merge/card/time/decision wait
# comment_wake_always_from = []           # author names that always wake, with comment_wake = "addressed"

[chat]                                    # optional: Agent Chat (interactive sessions or isolated native agy)
# enabled = false
# agents = ["builder"]                    # agents whose chats this runner serves
# credential_file = "~/.config/mesh-runner/chat.credential"   # runner credential, chmod 600
# max_chat_sessions = 3                   # live chat sessions per agent
# host_cap = 6                            # live sessions on this host, chats and cards together
# session_idle_minutes = 10               # an idle chat session is stopped; the next message resumes it
# chat_workspace = "none"                 # "none" | "read" | "write" | "lane"; none/read: no repository checkout (read-only tools);
                                          # write: a slot of the card worktree pool (first repo) for the life of the session;
                                          # lane: no checkout, the tools the lane's own arguments allow (commands and
                                          # writes included where its card turns have them): everyone who may chat
                                          # with the agent can then make it use them
# mcp_command = ["/usr/local/bin/evc-mesh-mcp", "--transport", "stdio"]   # Mesh MCP of a chat, run with the
#                                         # thread's token (MESH_CHAT_TOKEN_FILE), never the agent key; it
#                                         # replaces the profile's `evc-mesh` server in the session.
#                                         # Required to offer native agy to the API chat router.
# mcp_url = ""                            # MESH_API_URL for it; empty = [runner] mesh_url

[gitlab]                                  # optional: pipeline/mr waits
base_url = "https://gitlab.example.com"
token_file = "~/.config/mesh-runner/gitlab.token"

[[agents]]
name = "builder"
key_file = "~/.config/mesh-runner/builder.key"   # Mesh agent key, chmod 600
harness = "claude"                               # or "codex"
profile_dir = "~/agents/builder"                 # the agent's rules, skills, MCP config
args = ["--model", "sonnet"]
# gitlab_username = "builder"                    # its GitLab user (default: name lower-cased; "" = off)

  [[agents.repos]]
  name = "app"
  base = "~/src/app"                             # an existing clone
```

```sh
pip install .
mesh-runner once --config runner.toml     # one pass, prints what it did
mesh-runner run  --config runner.toml     # service loop
mesh-runner status --config runner.toml   # local view of attempts
```

### `[runner]` options

All `[runner]` settings except `mesh_url` are optional. The table also includes the two
native-result adoption paths and the installation tables described below.
The identity pin and retained pool path are described in [Runtime identity](docs/runtime-identity.md).
The Darwin broker endpoint is described in [Artifact peer admission v1](docs/artifact-peer-admission-v1.md).
The Bob installation policy is described in [Operator-confirmed checkout scope](docs/repository-access.md#operator-confirmed-checkout-scope).

| group | keys |
|---|---|
| Mesh and state | `mesh_url`, `state_dir`, `workspace_pool_root`, `basic_auth_file`, `poll_seconds`, `announce_controllers`, `idempotency_keys` ([repeat-safe writes](docs/idempotent-writes.md)), `checkout_fence` ([checkout fence](docs/checkout-fence.md)), `completion_comment` (below) |
| Daily budgets and caps | `daily_start_cap`, `daily_next_budget`, `daily_wait_budget`, `daily_step_budget`, `max_compactions`, `context_rotate_tokens`, `agy_context_rotate_tokens` (below) |
| Work slots | `work_class_rules`, `fast_reserve_slots`, `long_max_slots`, `interactive_fast_reserve_sessions` ([work slots](#work-slots)) |
| Interactive sessions | `tmux_binary`, `interactive_idle_minutes`, `interactive_max_sessions`, `interactive_close_on_wait_kinds`, `interactive_evict_free_pct`, `interactive_evict_swap_mb`, `turn_first_output_minutes`, `turn_idle_minutes` ([turn watchdog](docs/turn-watchdog.md)) |
| Waits and wakes | `comment_wake`, `comment_wake_always_from`, `hold_labels` (below), `time_wait_ignore_names`, `deploy_inventory` (below), `workspace_wait_release_minutes`, `gmail_watch_v1`, `gmail_watch_reader` ([Gmail watch](docs/gmail-watch.md)), `named_result_wait_prompts` ([named results](docs/named-result-wait.md)) |
| Questions and reviews | `login_ask_check`, `repo_access_contacts` ([repository access](docs/repository-access.md)), `decision_request_metadata_only_recipients` ([metadata producer](docs/decision-metadata-producer.md)), `cardless_question_lanes` (answer desk, below), `review_own_hold_hours`, `review_label_prefix`, `review_verdict_pattern`, `reviewer_select_command` ([reviewer merge](docs/reviewer-merge.md)) |
| Merge waits | `merge_command`, `merge_command_cwd`, `merge_rerun_minutes` |
| Host gates | `min_free_gb`, `archive_root`, `archive_require_mount`, `memory_hold_free_pct`, `memory_release_free_pct`, `memory_hold_swap_mb`, `memory_release_swap_mb`, `load_hold_per_cpu`, `load_release_per_cpu`, `host_release_settle_seconds`, `host_ramp_seconds`, `host_ramp_start_interval_seconds` |

#### Work slots

The runner classifies each new attempt once. Resumes keep the saved class. Existing attempts
receive `standard` on upgrade. The first matching rule wins. Within a rule, all specified
selectors must match, with any one label sufficient. Unmatched work is `standard`.

The following rules are the defaults. An agent can replace the entire list in `[[agents]]`.

```toml
[runner]
work_class_rules = [
  { work_class = "fast", labels = ["auto-incident", "kind:ops"] },
  { work_class = "fast", priority = "urgent" },
  { work_class = "fast", priority = "high", mode = "review" },
  { work_class = "long", labels = ["wake:manual", "epic", "migration"] },
]
fast_reserve_slots = 0
long_max_slots = 0
interactive_fast_reserve_sessions = 0
```

Set `fast_reserve_slots` below the lane cap (`max_parallel` or the Mesh concurrency limit).
If the Mesh limit falls to the reserve or below, the lane reports an error in `status.json`
and admits only fast work up to the new cap.
Only fast work can use the last reserved slots. Set `long_max_slots` to limit concurrent long
attempts. Zero disables that limit. Both settings can be overridden per agent. A positive
`interactive_fast_reserve_sessions` reserves space within `interactive_max_sessions` across
the host. Chat windows and native editor leases use general capacity.

With either reserve enabled, fast candidates precede other work within a lane. With both
reserves at zero the original queue order applies. In `status.json`, `slots_by_class` counts
starting, running and unknown attempts. The agent's fast reserve is its lane setting and
the runner's fast reserve is the host setting. Attempt rows and lifecycle events include
`work_class`.

#### Other runner options

`hold_labels` (list of label names, default `["awaiting-owner"]`): a card carrying one of them is never
continued automatically by a starvation or queue wake, like a card labelled `no-runner`,
`rescue-exhausted` or `park:*`. Set it to the label your team puts on a card that waits for a person;
the list replaces the default.

`named_result_wait_prompts` (default `false`): advertise named-result waits in ordinary start and
correction prompts. Keep it off during the consumer-first rollout; enable it after compatible API
and MCP support is installed. Disabling it removes the guidance without changing existing waits.

`completion_comment` (default `true`): when an attempt completes, the runner writes one line on the
task: `[runner] ✅ completed in ~<minutes>m · session=<id> · <turns> turns · <harness or cost> · <token
counts>`. Set it to `false` on a runner whose board people outside the team read (a partner's
instance): the line names the harness, the session and the token counts, and nothing else on the
task needs it.

`context_rotate_tokens` (default `200000`, below `250000`, `0` = off): the context control of Claude and
Codex sessions, in both headless and interactive mode. The peak is the largest input of one model call,
including cache, never the sum over a turn. Claude includes input, cache read and cache creation;
Codex uses `token_usage_record` input (cache already included), read from the launch home's native
rollout when exec's stream reports only totals. Missing per-call usage stays unknown and cannot rotate
a session. `agy_context_rotate_tokens` remains an independent limit with the same default and range:
agy counts fresh input plus implicit cache read. When a turn's call reached its limit, the runner writes
a `context_overheat` event (turn, peak, limit, session) to its state database and does not resume that
session again: the card's next launch starts a fresh session, in the same turn, with the card, its latest
comments, a "where you stopped" block naming the rotation and the event that woke it
(`context_rotation` event; launch `restart_reason` `context_rotation`). Setting it to `0` also cancels a
rotation still pending. The agy start and review prompts also tell the session to find its place in a
`.d.ts` file or a file over 1000 lines with `rg -n`/`grep -n` and read only that range.

Spend reports (`session_reports`, default `true`): after each turn the runner reports its tokens and
cost on the agent's Mesh record. The separate `[spend_report]` table (`turn_fields`, default `false`)
adds the turn's id, times, provider, account, billing mode and cache split: [spend report](docs/spend-report.md).

TokenLedger delivery is off until you add this table and restart the runner.

```toml
[tokenledger]
url = "https://ledger.example.com"
token_file = "~/.config/tokenledger/ingest"
send_calls = true
send_diagnostics = true
```

Use a private file (mode `0600`) with the workspace ingest token or a `TOKENLEDGER_INGEST_TOKEN`
assignment. Alternatively set `token_env` to the name of the environment variable holding the token.
TokenLedger selects the workspace from the token. Set `host` to a stable, unique host label if the
default hostname contains characters outside ASCII letters, digits, dots and hyphens.

The runner sends one usage row per metered turn and computes six diagnostics locally at attempt end.
Both switches default to true and work independently of `session_reports`. Use one source per lane
to avoid counting the same usage twice. The background sender retries pending batches from
`state_dir/tokenledger/` on later turns or ticks. Defaults are a 3-second socket timeout and a spool
of 1024 rows or 4 MiB (`timeout_seconds`, `spool_max_rows`, `spool_max_bytes`). A full spool drops
the new row. HTTP 4xx drops the rejected batch. Both cases log a warning.

Docker ACP sends one row per metered turn using the effective model and `provider_calls` from
the turn envelope. Upgrade TokenLedger to ingest schema 1.3 before deploying the runner with
ACP and `send_calls` enabled. ACP sends usage only.

`deploy_inventory` (path, default unset = off): the deploy inventory JSON a deploy marker reads
(`{"repos": {"<group>/<project>": {"components": {"<name>": {"source": {"type": ...}}}}}}`). Mesh
releases a card wait `until=deployed` only once every open or merged merge request of the target carries
a deploy record; a repository listed with no component whose sources all read (`type: none`, or no
source) never gets one. Such a wait is sent back once with the reason and the wait to use instead;
declared again, it is accepted. The sent-back wait ends in Mesh as `cancelled`, and the blocks edge
Mesh made for it is removed when the receipt says this wait owns it. A repository the inventory does
not list is not checked.

`cardless_question_lanes` (list of lane names, `["*"]` = every lane of this runner, default `[]` = off):
a question one lane asks a listed lane of the same runner with `ask_agent` gets no `[decision]` request
card. The addressee's answer desk (`src/mesh_runner/answer_desk.py`) reads its open requests
(`GET /agents/me/decision-requests`, at most every 30 s) using that lane's workspace-scoped key. When an
agent has several lanes, the desk selects the lane serving the asking card's workspace. Interactive and
headless lanes use their routed profile and share the host session cap, in a session keyed by the asking
card. It answers with `answer_decision` or an ordinary answer comment on that
card; the desk records a fresh answer from the addressee through Mesh's answer transaction. Older comments,
progress notes, questions and program-generated comments do not count. A request still open after that turn
gets one reminder turn. An explicit `Needs work:` reply goes straight to the work-card fallback.
Addressed questions and requests in comments use the same desk; notifications and program-generated
mentions create no request card. The queued mention survives its feed acknowledgement and a restart;
failed or expired desk delivery falls back to a request card. Explicit operations for configured
metadata-only recipients go straight to an `access-request` card with `runner:workspace-required`, under
the recipient's normal permissions and approval requirements. Ordinary decisions keep their confinement.
The asker files the request card as before when the desk
fails the request, when 20 minutes pass after the first delivered turn, when the addressee is paused or
no longer listed, when Mesh has no such list (404: the desk is off for 10 minutes) or when no recipient
lane has a key for the asking card's workspace. A turn that finds no room on the host (every slot of
`interactive_max_sessions` busy, or the memory floor) spends no turn: the request stays queued and the
answer deadline starts only once the question reaches a session. Reminders and restarts preserve that
deadline. `status.json`
shows an `answer_desk` block per listed lane; `events.jsonl` has `answer_started`, `answer_done` and
`answer_failed`.

Before creating a decision fallback, the runner checks for a recipient's answer to the exact question
on the asking card or an explicitly named open incident. Progress notes and answers from another actor
do not settle the request. An order naming a merge request or branch can instead reach the recipient's
matching active card in the same project. The match must be unambiguous; delivery leaves the asking
card waiting for the recipient's answer. A named card labeled `no-runner` is skipped for direct delivery.
If no named recipient card is available, the ordinary request card carries the existing Mesh request ID
and instructs the recipient to answer it with `answer_decision`.

To recover an open decision previously delivered to a card held by `no-runner`, give the recipient
the asking card and the request ID from the original `ask_agent` comment. The recipient can read the
question on the asking card or in their open Mesh decision inbox and call `answer_decision` with that
ID from an available session. Mesh writes the answer on the asking card and wakes the asker. Use
the original request and leave the held card's label in place.

`native_result_dir` and `native_result_channels_dir` are also read from `[runner]`, but they are
not ordinary options: the native-result adoption protocol checks them in the file itself
([native-result config](docs/native-result-config.md)).

### Environment variables

Optional runtime overrides and integration switches (all defaults are neutral; omit or leave empty unless needed by your deployment):

| variable | purpose and default |
|---|---|
| `MESH_RUNNER_MAIN_HOST` | Primary Mesh hostname (e.g. `mesh.example.com`) used by `main_route` admission; empty/unset disables main-host matching. |
| `MESH_RUNNER_GITLAB_HOST` | GitLab hostname (e.g. `gitlab.example.com`) for compact `org-a/app!123` pre-change MR references; empty/unset disables compact MR parsing. |
| `MESH_RUNNER_COMPACT_MR_ORGS` | Optional comma-separated organization allowlist (e.g. `org-a,org-b`) for compact MR references when `MESH_RUNNER_GITLAB_HOST` is set. |
| `MESH_RUNNER_RUNTIME_HOME`, `RUNTIME_ROUTE_HOME` | Directory containing `prechange-routes.json`; falls back to workspace catalog config, `<state_dir>/runtime-catalog`, or `~/.config/mesh-runner/runtime-catalog`. |
| `MESH_RUNNER_ROUTER_PREFIXES` | Comma-separated extra automation comment prefixes ignored alongside built-in prefixes during pre-change verdict extraction. |
| `MESH_RUNNER_CONTROLLER_POOLS_FILE` | Path to external controller quota pool observations; defaults to `~/.config/mesh-runner/runtime-controller/pools.json`. |
| `MESH_RUNNER_LAUNCH_BINDINGS` | Path to runtime launch bindings JSON; defaults to `~/.config/mesh-runner/launch-bindings.json`. |
| `MESH_RUNNER_LAUNCH_CACHE` | Path to runtime launch observation cache JSON; defaults to `~/.config/mesh-runner/launch-observations.json`. |
| `MESH_RUNNER_CHECKOUT_POOL` | Checkout pool name used when `[runner.bob_checkout_scope].pool` is not set in `runner.toml`; empty/unset disables checkout-scope pinning. |
| `MESH_RUNNER_QA_CHECK_BASE` | Custom base URL for requests to the QA check API (e.g. `https://mesh.example.com/api/v1`); defaults to `<mesh_url>/api/v1`. |
| `MESH_RUNNER_LIFECYCLE_PROFILE` | Observer profile name enabling host lifecycle waits; empty/unset leaves lifecycle wait registration/scanning disabled. |
| `MESH_RUNNER_REVIEWER_POLICY` | Path to reviewer selection policy JSON consumed by `scripts/select-reviewer.py`. |

`[runner.bob_checkout_scope]` also accepts `pool = "<name>"` alongside `policy_file` to configure the admitted checkout pool directly in `runner.toml` (`MESH_RUNNER_CHECKOUT_POOL` acts as fallback).

### Container ACP lane

`harness = "acp"` requires `launch_mode = "headless"`, `api_optin = true` and an absolute
`binary` path to the installed `evc-cli`. Set `[agents.acp]` to `backend = "docker"` and
`mode_id = "build"`. Set `sidecar_image` and `workspace_image` to the local images' full
`sha256:` IDs. The lane requires one leased Git worktree and starts from its committed tree
in the workspace container. Container edits can return to the host through the fenced checkpoint
bridge. ACP rejects host write mode, interactive chat, an alternate harness and extra native arguments during configuration.

Set `provider` (`openai`, `neurohub` or `anthropic`), HTTPS `endpoint`, `model` and `secret_env` (the name of
the provider credential variable), plus `max_turn_usd`, `max_task_usd`, `max_wall_minutes`,
`input_usd_per_mtok` and `output_usd_per_mtok`. Optional `tokenledger_url` and
`tokenledger_token_env` configure sidecar export. The Runner journals scrubbed tool and plan
updates as they arrive, and `evc-cli` writes the turn's `.trace.jsonl` and `.eval.json` artifacts
beside its Runner log. On an uncertain native result, the Runner holds the turn for
reconciliation. It uses the same session and next turn number after a confirmed result.

Optional `skill_file` names a `SKILL.md` mounted at `/etc/evc/SKILL.md` in read-only mode.
Optional `routing_policy_file` names a version 2 policy with one base route and at most one
escalation route. Both paths can be relative to `runner.toml`. Set `routing_verifier_job` to a
single exact GitLab job name or an array of distinct names, including spaces within a name.
For example, `routing_verifier_job = ["frontend:check-test", "test:backend 1/3", "test:backend 2/3", "test:backend 3/3"]`.
One required script failure in a listed job on the current head of the task's linked GitLab
MR enables escalation on resume. A standalone pipeline wait must match that MR's current
head pipeline. For an aggregate wait, Runner checks the jobs of the exact failed pipeline.
Set `routing_reviewer_ids` to the Mesh agent UUIDs of the designated
reviewers. One fresh `Verify: DO-NOT-SHIP @<full SHA>` on the first line of a review comment
or the first line of a typed handoff to the author enables escalation. The SHA must match
the current head of the linked open MR and, during an MR wait, the wait baseline. A newer
allowlisted SHIP for that head clears the rejection.

On a review return, Runner can pass `--routing-verdict review_failed` on turn 1 of a fresh
session. Upgrade evc-cli to support this flag on turn 1 before upgrading Runner.
The policy is pinned to each session. Start a new ACP session to use a different policy.

Three consecutive ACP `continue_next` outcomes without a verified HEAD or diff change
trigger TURN CAP before the fourth launch. A verified change or another outcome breaks
this streak. The count spans attempts and UTC days. The 24-outcome cap still applies
even when every turn changes the worktree.

Optional `submodule_paths` lists repository-relative paths to approved submodules. Initialize
these submodules in the leased host worktree before starting the lane. The workspace snapshot
contains the committed files from each submodule at the superproject's pinned revision.

The workspace reaches Mesh through `evc-sidecar`, which holds the agent key and binds writes to
the current task, attempt and turn. Set `mesh_checkout_fence = true` after the Mesh REST
enforcement is installed. For host checkpoints, set `identity = ["Agent Name", "agent@example.com"]`
in the lane's `[[agents]]` table. Both the Git name and email are required even when GitLab
publication is disabled. Each turn can record one terminal command, such as `wait_for` or
`continue_next`, after the host saves the bounded Git checkpoint. The fenced Mesh tool
`upload_artifact` takes inline scrubbed text for the current card.

Optional `gitlab_publish = true` requires `mesh_checkout_fence = true` and fenced Mesh VCS links.
The Runner pins publication to the GitLab project and branch from the lane's authorized repository
inventory. The leased checkout needs the corresponding SSH remote and the host needs Git SSH
access and an authenticated `glab` account matching the lane's `gitlab_username`. After editing
and testing, the workspace can call `mesh_publish_gitlab_mr` with an empty argument object. The
host promotes the checkpoint and publishes it to a branch reserved for that task and attempt.
The sidecar records the draft MR link on the current card before the terminal command.

### Retired options

These `[runner]` keys are no longer options. The loader does not read them; retained runtime
fields keep their defaults, and removed observers have no runtime fields. A file that still
sets one loads, and the runner logs one warning per key (`[runner] <key> is no longer an option and
is ignored (...)`). The list, with each fixed value, is `RETIRED_RUNNER_OPTIONS` in
`src/mesh_runner/config.py`. The per-agent `launch_mode`, `decision_wake`, `review_verdict_pattern`
and `review_own_verdict_pattern` in `[[agents]]` are not affected.

`abort_backoff_minutes`, `background_wait_minutes`, `basic_auth_env` (use `basic_auth_file`),
`checkout_ttl_minutes`, `checkpoint_budget_gb`, `checkpoint_exclude_names`, `checkpoint_gc_grace_hours`,
`dead_slot_hours`, `decision_default_proceeds`, `decision_identical_no_reopen`,
`decision_live_task_card_wait`, `decision_reuse_hours`, `decision_wake`, `failed_cooldown_hours`,
`gmail_watch_interval_seconds`, `gmail_watch_timeout_seconds`, `hard_ask_labels`, `hard_ask_patterns`,
`heartbeat_seconds`, `ignored_cleanup`, `ignored_cleanup_idle_hours`, `ignored_cleanup_interval_minutes`,
`launch_mode`, `loop_streak_limit`, `max_failures`, `max_no_outcome`, `max_startup_failures`,
`max_turn_minutes`, `max_turns`, `max_wait_hours`, `merge_max_runs`, `merge_queue_hours`,
`merge_timeout_minutes`, `mesh_effects`, `metrics_file`, `no_outcome_route_after`,
`ops_review_wait_notifier_id`, `ops_review_wait_registry` ([retired ops review](docs/ops-review-wait.md)),
`provider_outage_backoff_cap_seconds`, `provider_outage_backoff_seconds`, `provider_outage_giveup_minutes`,
`provider_outage_lanes`, `receipt_wait_v1`, `recovery_supersede_authors`, `review_gate_hold_minutes`,
`review_gate_hold_pattern`, `review_own_verdict_pattern`, `review_refeed_hours`,
`review_starts_per_tick`, `review_unstartable_retry_minutes`, `session_reports`,
`straggler_grace_minutes`, `turn_cap_progress_min`, `turn_external_wait_minutes`, `unanswerable_ask_to_lead`,
`unanswerable_users`, `wait_first_recheck_hours`, `wake_budget_seconds`, `wake_poll_seconds`,
`workspace_readiness_v1`.

With their fixed values, the features behind `receipt_wait_v1`, `workspace_readiness_v1`,
`ignored_cleanup` and `metrics_file` stay off, and `launch_mode` can only be changed per agent.

Set the agent's **Max concurrent tasks** in Mesh to choose how many sessions run
at once. Cost of parallel sessions is the operator's choice.

An exact terminal Claude authentication banner (expired OAuth session or the
CLI's `Not logged in … Please run /login`) creates a durable local hold for the
profile used by that task process. The hold gates task admission and resumption;
standing chat sessions keep their existing, separate lifecycle. The runner preserves the attempt/session/worktrees,
releases its checkout and gate reservation, and does not hand product work to a
lead or invoke the quota-switch hook. Other profiles remain eligible; processes
already running are allowed to finish. `status` and `plan` list safe profile
fingerprints and the command to clear each hold. No credential content is read.

After repairing authentication outside the runner, explicitly clear only that
profile using the command from `status`, for example:

```sh
mesh-runner clear-auth-hold --config runner.toml --profile <exact-fingerprint-from-status>
```

Normal routing, ownership and budget checks still apply. The ready attempt is
eligible on the next admission check (an existing two-minute admission backoff
can still apply). This command does not log in, rotate accounts or start work.
Reauth in the same profile does not lift a hold implicitly. If a process started
before this runner version has no recorded launch profile, its attempt is held
under a separate fingerprint; no current account is guessed or quarantined.
Physical turn counts remain intact. Only auth-only turns with no assistant/tool
work (except the CLI repeating the exact auth banner) are excluded from the
per-attempt product turn cap; other budgets and real work remain counted.

After repairing a harness startup failure, clear its host-wide start hold and
recorded startup failures with the harness name shown in `status`.

```sh
mesh-runner clear-start-hold pi --config runner.toml
```

Add `--dry-run` to preview the operation. Normal admission checks still apply.

Optional hooks per agent:

- `env_file` must point to a regular file with no group or other permission
  bits. Runner reads it again before each spawn.
- `env_command = ["..."]` runs before every spawn and prints `KEY=VALUE` lines
  for the session (identity, the account the agent is routed to now). A failure
  stops the start. The command receives the Runner's environment allowlist and
  explicit routing inputs. `MESH_RUNNER_PROFILE=<name>` is taken out of the env and
  becomes the harness profile (`codex --profile`) for that spawn.
  `MESH_RUNNER_API_PROFILE=<account>/api` is taken out too: it routes the turn
  to API mode (below), never reaches the session env.
- `api_optin = true`, `api_primary_profile = "<account>/api"`,
  `api_reserve_providers = ["anthropic"]`: API mode. A headless Claude turn runs
  under the key of the account's `credential_ref` (`[api.credentials]`) within its
  spend pool's cap (`[api.pools]`, `cap_usd` / `run_usd`); without `api_optin` the
  lane stays on its subscription. Details: `docs/architecture.md` "API mode";
  `mesh-runner api-budget --config runner.toml` shows the pools.
- `on_limit_command = ["..."]` runs when the harness reports a usage limit;
  exit 0 means it moved the agent to another account and the turn is retried.

- `on_auth_command = ["..."]` is an explicit opt-in routing policy for an exact
  held Claude authentication profile, after the writer stops and its checkout and
  admission reservation are released. It receives `MESH_RUNNER_AGENT/TASK/MODE`
  and `MESH_RUNNER_AUTH_PROFILE` (a fingerprint, never credentials). Exit 0 means
  the next turn may read a changed route; it still passes normal admission and
  checkpoint restoration. Exit 78 holds a proven policy/configuration refusal.
  Other failures and timeouts retry the routing hook with durable exponential
  backoff from two minutes to at most one probe per 15 minutes per lane/profile.
  A routing probe creates no provider turn. Auth remains held until explicitly
  repaired and cleared; switching never clears it. Task-specific QA/capacity or
  transport refusals should return 75, so they cannot permanently hold the lane.
  With no hook configured, authentication retains its existing operator hold.
  An alternate harness must be configured in `[agents.alt]`. Cross-harness turns
  start a fresh session with the task's workspaces and checkpoint context; native
  model/effort overrides are preserved for restoration and do not override the
  alternate harness profile.

- `launch_probe_command = ["/abs/codex_launch_probe.py"]` (headless Codex only) connects account
  capacity to the real launch. The runner sends ONE JSON (<= 131072 bytes, then EOF) through a private
  anonymous pipe: `{version:1, nonce, context:{executable, argv, codex_home, cwd, profile, env}}`;
  nothing goes through arguments, logs or the store. The helper answers one line
  `{version, nonce, status, reason, account_ref, quota_bucket, observed_at, cleanup_ok}` with
  `status` in `available|quota_blocked|account_unknown` (<= 8 s shared deadline, bounded group
  cleanup). Early, once per candidate after the env command and route selection, the opaque result
  reaches the start gate as `MESH_RUNNER_LAUNCH_*` in `reserve`/`admit`; it is evidence, never a grant.
  The final observation runs inside the spawn supervisor on the exact argv/env/cwd handed to the native
  `Popen` (transport variables removed) and refuses exec on any non-`available`, unclean or
  identity-changed answer; the attempt stays `ready` with the same session and a local retry hold.

- `launch_probe_version = 2` (opt-in; default 1) sends `version: 2` and requires the reply to also carry
  `primary_used_percent` / `secondary_used_percent` (int 0..100 or null; unknown carries both null; never a
  synthesized 0). Both reach the gate as `MESH_RUNNER_LAUNCH_{PRIMARY,SECONDARY}_USED_PERCENT` (empty = null).
  Percents are evidence, not admission authority.

- `start_gate_command = ["..."]` is the operator's admission control (routing,
  capacity reservations). It runs in phases, `MESH_RUNNER_PHASE` =
  `reserve` (before a session starts or resumes), `admit` (the Mesh checkout is
  held: `MESH_RUNNER_CHECKOUT_REQUEST/GENERATION/SESSION` identify the writer) and
  `renew` (every heartbeat of a running turn), with `MESH_RUNNER_AGENT/TASK/MODE/
  ATTEMPT/HARNESS`. Exit 0 = go; `KEY=VALUE` lines are kept for the turn and passed
  to later phases as `MESH_RUNNER_GATE_<KEY>`. Exit 75 holds new starts for the
  agent: repeated refusals back off for 2, 4, 8, then at most 10 minutes. Exit 76
  holds only that task for 10 minutes. An observed update of the refused task permits a fresh gate decision; a
  successful local turn release also rechecks a capacity refusal. Neither event
  authorizes a start. Successful admission resets the backoff.
  A named quota refusal at `admit` (`pool_exhausted:<pool>`, `pool_threshold:<pool>`, or
  `pool_transfer:<pool>`) holds ordinary first starts across ticks and restarts. A verified
  change for that pool or a change in the task's route permits a fresh reserve and admit.
  Runner snapshots each source before calling `admit` and remembers verified blocks visible when it returns.
  The lane workspace's catalog or the fleet gate's local file can confirm recovery with fresh
  verified availability newer than that source's saved observation and any verified block.
  A source absent from the snapshot can confirm recovery even if its measurement predates publication.
  The runtime controller pools file (`~/.config/mesh-runner/runtime-controller/pools.json`, overridable
  via `MESH_RUNNER_CONTROLLER_POOLS_FILE`) also works with `[catalog]` disabled. With
  `quota_observations_file` set to an absolute path, Runner reads that file alongside the pools file
  and uses the configured file in place of the catalog.
  Records use `state`, `verified`, `observed_at`, and optional
  `window` / `reset_at`. A timestamp refresh, missing evidence, or elapsed backoff keeps the quota wait.
  An exit 76 may name a wake file: `HOLD_WAKE_FILE=<absolute path>` and
  `HOLD_WAKE_SIG=<what the gate read there before deciding>` (`[A-Za-z0-9_.:-]`,
  at most 128; `absent` for a missing or empty file). The hold then ends on the
  first tick at which the file's first line reads differently, or on an update of
  the task, and otherwise lasts two hours. The pair
  is never part of the public reason. A missing, relative or malformed pair keeps
  the ordinary task hold; an unreadable file is no event.
  `start_gate_implementation_files = ["/opt/gate.py", "/opt/gate_helper.py"]`
  optionally declares the installed hook and all helpers whose changes require
  a recheck. The Runner fingerprints their actual bytes before a refused
  `reserve`/`admit` call. Changed bytes make that task's cached refusal stale on
  the next ordinary cycle; the full gate and checkout admission still run.
  Unchanged bytes or an unreadable file keep the hold. With an empty list
  (the default), implementation changes do not trigger rechecks. List absolute
  paths (home/environment expansion is supported), including imported helpers;
  source checkout revisions and mtimes are not implementation evidence.
  Chat starts use a separate `transport` phase (15-second hook timeout), with
  empty task/attempt and mode `chat`. It must check only transport, without
  reserving capacity or reading a task. Any refusal leaves a standing pane
  unchanged and Mesh turns queued before claim; it does not spend task failure
  budgets. Active turns, commands, idle reap and lease renewal continue. Deploy
  support for this phase in the operator hook first; older hooks may allow an
  unknown phase. This phase does not reconfigure or restart live chats.
  `HOLD_REASON_CODE=human|profile|capacity|review|unknown` selects a fixed public
  diagnostic; emit exactly one code. Unknown or duplicate codes stay generic.
  Legacy plain text remains supported; recognized routing text containing `=`
  is reduced to a safe category, preserving finite QA tags. Never print secrets:
  hook key/value outputs are stored in the runner database. These caches are
  process-local; restart permits a fresh decision. Board discovery and running
  turn renewals retain their normal cadence. Other exits hold too. Hooks get only the allowlisted
  environment, in their own process group.
  QA infrastructure refusals (`qa_artifact_unresolved:*`, `qa_fail_closed:*`, and
  exactly `qa_no_selection:sibling_evidence_unknown`) use the durable, bounded
  retry (every 60 minutes) even without a card change: pool or
  controller evidence can recover externally. Every retry still runs admission
  control. Reviewer identity and independent-reviewer absence refusals keep their
  existing hold until an observable card change; they are not infrastructure failures.
  Older generic `qa_no_selection: review admission unavailable` marks retain that
  hold: their original subtype is unknown, so a card event must request a new gate decision.
- `turn_end_command = ["..."]` runs once when that turn ends or a start is
  abandoned (`MESH_RUNNER_PHASE=end`, `MESH_RUNNER_OUTCOME`) with the gate's output:
  release the reservation. A gate must be phase-aware: reserve once in `reserve`;
  `admit` and `renew` must be idempotent.

Several harnesses (`[agents.alt.codex] profile = "…"`, or `[agents.alt.claude] args = […]`):
when the env command prints `MESH_RUNNER_HARNESS=codex|claude`, a new task starts on
that harness, and a waiting task the agent was moved away from continues in a new
session there (a session cannot move between harnesses). Each attempt keeps its own.

A provider refusal of a Claude turn's content (the turn's last assistant message has
`stop_reason: refusal`) is not retried: the same session is refused again. The refusal is
recorded as `provider_refusal` (harness, `stop_details.category`, the route taken) in the
attempt's events and in `events.jsonl`. When the agent also runs the other harness of the
Claude/Codex pair (native or `[agents.alt]`), that one card continues there in a new
session and stays there; other cards keep the agent's route. A card moves once: a refusal
after that, or an agent without the other harness, hands the card up at once with
`provider refusal: <category>`. The refusal is read before the turn cap (a review is capped
at settle), and the refused turn that moves the card is outside the turn budget, so a refusal
on the last turn still moves the card or names its category, never a bare "stopped after N
turns". The provider's text and the prompt stay in the local turn log. For a card on its own harness (this route or the `runner-harness:<h>` label), the env
command gets `MESH_RUNNER_TASK_HARNESS=<h>` next to `MESH_RUNNER_TASK`, so it can print
that harness's environment.

Standing chat session (`[agents.chat]` `session = "lead"`, optional `command`
(required for non-Claude harnesses), `idle_command`, `max_age_hours`, `adopt`):
for an agent that a person talks to through a bridge typing into a tmux session.
The runner keeps that session alive in the agent's profile dir with only the
agent's environment and account (`env -i`; nothing from the tmux server), with a
back-off when it keeps dying, and restarts it when the account changes or it is
too old, only while `idle_command` exits 0 (without one: only when it is gone).
The session records its owner, routing digest and start time as tmux options, so
a runner restart keeps them. A same-named session the runner did not start is
left alone unless `adopt = true`. The environment goes through a 0600 file the
shell reads and deletes.

When the routing moves the agent to another harness than the chat command's, the
session needs a command for that harness: `commands = { codex = ["codex", "--profile",
"lead"] }` in `[agents.chat]`. A gone session then starts with the routed harness's
command, and a live one switches (while idle) when the route moves away or comes back.
Without a command for the routed harness the session is held (a live one keeps running on
its current harness, a gone one is not started): the runner logs
`chat session … held` once, reports `chat_hold` / `chat_hold_since` in its status and
exports `mesh_runner_chat_hold_seconds{agent}` (0 = not held) for alerting.
A restart that waits for an idle moment asks `idle_command` on each check and builds the
environment (env command) only when the session is idle or once per 5 minutes. The hold's start
is kept in `state_dir/chat/<agent>.hold.json` across runner restarts; a hold older than 30
minutes raises one `operator_alert` (`chat_hold:<agent>`). Every env command run sees
`MESH_RUNNER_ENV_REASON` (`chat-check`, `start`, `resume`, `probe`, `merge-gate`, `lane`).
The chat's own env read tells the env command which harnesses the chat can run:
`MESH_RUNNER_STANDING_CHAT_HARNESSES=claude,codex` (the chat command's harness first, then
the keys of `commands`). A lane whose cards go to a harness without a chat command (agy,
kimi) may answer it with the env of one of those harnesses; card and card-less reads never
pass it. The answer's raw `MESH_RUNNER_HARNESS` must be in that list, else the chat is held
as above: a chat command never starts with another harness's env.

Host memory gate (`[runner] memory_hold_free_pct = 15`, `memory_release_free_pct = 20`,
`memory_hold_swap_mb`, `memory_release_swap_mb`): no new or resumed sessions while
the host is short of memory; running turns are never touched. Off by default.

On a reaper tick and before admitting a new turn, the runner closes sleeping card
windows in order of oldest completed turn until memory pressure subsides or there are
no eligible windows. It checks memory after each close and logs `reason=memory_pressure`.
Windows with running Claude background tasks are kept until the native work ends.
The eviction thresholds are the memory gate's hold thresholds plus any configured
soft thresholds. `interactive_evict_free_pct` triggers below that percentage of
free RAM. `interactive_evict_swap_mb` triggers at or above that amount of **used** swap in
MiB. The memory gate's swap thresholds measure **free** swap. A soft threshold of
`0` disables that threshold. The next turn can resume the same native session from disk.

`interactive_close_on_wait_kinds` lists the wait kinds that close a window as soon as the
turn parks. It defaults to `["decision", "blocking", "human", "gate"]`. For a host
where CI waits usually outlast the benefit of a warm window, append `"mr"`, `"merge"`,
`"card"`, or `"ci"` (`"ci"` covers pipeline waits). A restart applies these settings.

Host load gate (`[runner] load_hold_per_cpu = 4.0`, `load_release_per_cpu`): the same hold
for CPU. No new or resumed sessions while the 5-minute load average divided by the CPU count
is over `load_hold_per_cpu`; released below `load_release_per_cpu` (0 = three quarters of the
hold value). On by default at 4.0; `0` turns it off. An overloaded host starts a session so
slowly that the driver's start-up waits run out, and every failed start adds load. The
runner logs `host load: HOLD new sessions (...)` / `host load: resume new sessions (...)`
(the memory gate logs `host memory: ...`) and reports `load_hold` in its status.

Both gates are read again, uncached, right before a session's window opens, for a new card and
for a resumed one alike: a start admitted by an earlier tick does not open a window into a hold
that began while it was being prepared; the attempt is held as a memory hold holds it and the
card is not changed. A hold lifts only after its release condition has held for
`host_release_settle_seconds` (120; the runner logs `release condition met, new sessions wait
...`); a reading that fails during a hold keeps the hold and starts that wait again, since a
host short of memory is also when its readers fail. For `host_ramp_seconds` (300) after that
the host starts at most one session every `host_ramp_start_interval_seconds` (20), so the cards
held meanwhile do not all start at once.
`0` turns the settle or the ramp off.

The ramp's slots go to wait roots first, across lanes. While the host holds or ramps, each lane
tells the ramp which roots it would start or resume now (a card of the lane, or its attempt
ready to resume, with other cards' `WAIT card:` chains ending there) and how many cards wait
behind each. The radar recounts the chains every three minutes; an attempt of the lane that
turned ready in between claims at once if the last count knew its card as a root of any kind
(it waited on a pipeline, a merge request or another card), with the cards counted behind it.
A start lighter than the heaviest such root is refused until that root starts
(`host ramp: next start kept for wait root #… (N waiting behind it, lane …)`, then
`host ramp: start #… goes first: a wait root with N waiting behind it`). A lane that is paused or
full, or whose root a local hold stops, claims nothing; neither does a ready attempt whose card
has `human_gate` (the start gate would refuse its resume). A claim not renewed for three intervals
lapses, and a root that keeps a free slot that long without starting is passed for the rest of
that ramp (`... did not start within 60s; the slot goes on`).

Codex start-up: a resumed Codex shows its prompt box before it is done starting
(`Resuming session…`), and a prompt entered then is queued under `Waiting for startup`.
The driver does not call Codex ready while those lines are on screen (the `ready` wait is
180 s), and while the queued prompt waits for start-up it extends the accept wait up to the
driver's `startup_wait` (300 s). Past that the turn fails with `start-up stalled` and the
window is kept, not closed.

For a fresh Codex start without a bound thread, the driver waits up to `startup_wait` from
the single paste for the first native receipt. The queue marker can disappear before Codex
writes the rollout. Only a matching native turn and prompt confirm delivery. If the receipt
never arrives, the send remains unresolved and the driver does not submit it again.

A `model:<name>` label on a task runs every turn of that task with
`--model <name>` (Claude; a Codex agent takes its model from the profile). The label
is read when the task starts; a value that is not a plain model name is ignored.

Review cards (`feed_review = true`, the default) are fed to their assignee in review
mode. A card the agent itself just moved to review is its own work and waits for
someone else to review it for `review_own_hold_hours` (`[runner]`, or per agent;
default 1), measured from the agent's last comment in that attempt. It comes back to
the agent earlier, with what changed in the prompt, when something happens that the
agent has not seen: someone else comments, a review verdict is posted, a linked merge
request is merged or closed, gets a new head or a finished pipeline (Mesh VCS links;
with `[gitlab]`, GitLab itself), or the wait the agent declared in its last comment is
over. A question sent with `ask_human` ends only with someone's comment or with
the human gate being lifted, not with code news. If nothing happens for the whole
window, the author gets it once to route it on (0 = at once). On its own work the
author never gets the accept protocol, at any age, unless someone else commented or a
SHIP verdict came after that work: its prompt forbids moving the card to done and asks
it to fix (after DO-NOT-SHIP or a failed pipeline), route the card to a reviewer, an
acceptor or its lead, or wait. An attempt that ended because the task left the agent
while it was parked is not the agent's work. A fed review card is not fed again for a
day without a new comment.

A verdict is a line matched by the verdict pattern in anyone's comment and by the
stricter own-verdict pattern in the author's own (it may run the reviewer
itself and post the verdict; its requests and plans must not count). Both are regexes
with a `verdict` group and an optional `sha` group; an agent block may replace them with
`review_verdict_pattern` / `review_own_verdict_pattern` (`""` = off). The defaults read `Verify: SHIP @1a2b3c4` and `Verdict: DO-NOT-SHIP on
1a2b3c4d`; the verdict word is case-sensitive, and a line naming both verdicts
(`reply SHIP or DO-NOT-SHIP`) is a request, not a verdict. A verdict naming a commit
counts only on the head of a linked merge request when GitLab is configured.

A task blocked by a card in backlog shows `blocked by a card in backlog` on the board
(reason code `blocker_in_backlog`; a Mesh that does not know the code gets the text
only): nobody feeds backlog, so it would otherwise wait silently. The runtime states
the runner writes on tasks it holds but does not run are kept in its database and
cleared after a restart too, once a task is done, cancelled, in backlog or another
agent's; a state someone else wrote since is left alone.

Hand-offs (`daily_start_cap`, the turn budget, a detected loop, `max_compactions`, a runner give-up) go
to the agent's `lead`, that lead's `lead` while it is an agent of this runner, then the
project's lead (`[project_leads]`). A lead that itself started the task
`daily_start_cap` times today is passed over. A task this agent already handed up
today that came back is kept, as is one whose leads are all passed over or not in this
workspace (a hand-off cannot cross workspaces): no start before the next UTC day, said
once on the task. A blocker card the agent may not read (403) is read through another
agent of the same runner when one can; otherwise the task shows `blocker card is not
readable by this agent` (reason code `dependencies_unreadable`). Each new reason a
task is held for is logged once (`<agent>: #<task> held: <reason>`).

### Loops are caught by repetition, not by a count

A streak limit of 6 is the loop guard. The runner keeps, per task and agent, a streak
of consecutive turns that made no progress (a store mark, so it survives attempts and restarts). At
the limit the task is stopped like any other cap (back to the queue until new input; the lead chain
only when that cannot be done) under the
banner `🔁 LOOP`, whose text lists the last turns (NEXT, which wait was sent back and declared again).
A loop is never held to the next UTC day by this path.

A turn extends the streak when nothing moved and it is one of:

- a `continue_next` after which the leased worktrees have the same HEAD and diff
  as at the turn start and the agent wrote nothing new on the card;
- a wait that the runner sent back (the time, dead, stale, unattended, card and repeated-decision
  bounces) and the agent declared again unchanged;
- a wait the agent already declared in the current window but not just before it (alternating
  between waits A and B);
- the same wait as the previous one, accepted, declared again in a turn the agent started itself
  with `continue_next`.

An accepted wait declared again right after itself, after a wake that was not the agent's own NEXT,
leaves the streak as it is: a runner re-check of a standing wait (a person's answer, a decision, a
slow pipeline, a scheduled time) that the agent correctly keeps is not an agent loop, and the cost of
waking it is the wake policy's concern. It neither extends nor resets the streak.

Any of these resets it:

- a comment of the agent's own that is news. The text (declaration lines and `[runner]` notes
  removed) is reduced to its gist: lowercase, URL query strings, dates, times, hex ids and shas
  (7+ hex characters) and numbers removed, punctuation and whitespace collapsed. The gist must be at
  least 40 characters and not seen among the agent's comments in the window. "still waiting for
  pipeline 21234 (checked 14:05)" an hour later is the same comment, and so is a short status line;
- a change in the worktrees (HEAD or diff; an unreadable digest counts as a change);
- a change of the card's status;
- a wake by a met event (a pipeline finished, a card closed);
- a wait the agent has not declared in the current window (the first wait is new).

The window is the turns since the last change in the worktrees, the card's status or a met event.
A new wait or a new comment resets the count but joins the window, so alternating between two waits
or two comments is a repeat, while a succession of new waits (A, B, C, ...) never is. A task that
keeps waking and waiting with real progress is never stopped by this guard, however many turns it
takes.

Not seen by the streak: an agent that writes a genuinely different comment (40+ characters of
new gist) on every turn, and work that leaves no trace in the worktree, a comment or the card
status (a task without a worktree has only the last two). The per-day counters
`daily_next_budget` (6), `daily_wait_budget` (8) and `daily_step_budget` (24) remain in the code and
the config as a backstop; they count turns whether or not the task progresses, so a
fleet that relies on the streak sets them high.

### Caps without a clock, questions without a wait

What happens when work stalls on a cap or a question. Everything here restarts on an event,
never on a timer. Details: `docs/requeue-on-event.md`.

- A task that hit START CAP, TURN CAP, LOOP or COMPACTION CAP goes
  back to `todo` with the same assignee (no `start_after`, no backoff) and starts again only when
  its inputs change (a comment by someone else, a linked merge request's state, pipeline status or
  head commit, a closed dependency, a new assignee). A free peer of the agent's pool (`pool` in the
  agent block; without it, another agent with the same repos and the same `lead`) takes it at once
  for a fresh start. `RUNNER GAVE UP` still goes to the lead. A capped task of an agent without a
  lead also restarts on the next UTC day. A give-up for missing outcomes on a card of an agent that
  ends its escalation chain (no lead, or it leads the project itself) starts again once a day in a
  fresh session, told the previous one gave up, instead of waiting for a comment.
- A work attempt that reaches the turn cap (30 turns) but kept
  making progress (at least 3 of its last 10 declared outcomes are
  `step` or `next`) ends as `turn cap: continued in a fresh session` and the same agent starts the
  task again in a new session instead of `RUNNER GAVE UP` to the lead. The restart counts as a start,
  so `daily_start_cap` (required, > 0) bounds the loop; with no recent progress, a spent start cap or
  `daily_start_cap = 0` the task goes to the lead. The cap is applied
  when the attempt resumes, after the capped turn's own outcome is recorded (a `wait_for` waits first). Both paths log `turn cap: ...` and record
  a `turn_cap` attempt event.
- An `ask_agent` question whose addressee cannot answer (not run by
  this runner, paused, or itself) is put to the project lead.
- An `ask_human` question that no hard rule matches
  (the built-in keyword and label lists in `asks.py`: money, secrets and access, irreversible actions, publishing, legal, actions only the person can take)
  is put to the project lead instead of raising a human gate; the person can still override by
  commenting on the card.

An `ask_human` question is classified by Mesh itself with the same rules
(`asks.gate_class`): a question no hard rule matches, whose author stated
a default, arms a soft gate, and Mesh applies that default at the deadline.

`mesh_runner.cli asks classify --config runner.toml` lists the human gates open now with the
verdict, the rule that decided it and the class Mesh holds (`held:`). `AUTO` is a gate Mesh holds
soft (its default applies at the deadline); `SOFT` is one the rule calls soft but Mesh still holds
hard, a count that should stay at zero. It only reads.

## Mesh extension

`mesh-extension.json` declares the runner as an external plugin. With `[extension] enabled = true`
the runner serves the endpoints Mesh needs for the install handshake:

- `GET /healthz`
- `POST /mesh/install` — body `extension_id`, `version`, `workspace_id`, `signing_secret`, `events`,
  `events_path`. The secret is stored in `state_dir/extension-signing-secret.json` (mode 600) and never
  logged. A repeated install with the same secret is idempotent; a different secret is refused (409)
  until that file is removed or `allow_rekey = true`.
- `POST /mesh/events` — `task.assigned`, `task.updated`, `comment.created` wake the poll loop instead
  of waiting for `poll_seconds`; other events are acknowledged and ignored. The event type is read from
  the `X-Mesh-Event` header (an `event`/`type` field in the body is accepted as a fallback).

Every request must carry `X-Mesh-Timestamp` and `X-Mesh-Signature` (hex HMAC-SHA256 of
`"{timestamp}.{body}"`); a wrong signature or a timestamp more than `tolerance_seconds` (300) off is
refused with 401. The install signature is made with the secret that arrives in the same body, so it does not
authorise the installer by itself. Create the workspace secret `EXT_AGENT_RUNNER_SIGNING_SECRET` in
Mesh first (the handshake reuses an existing one) and give the same value to the runner with
`signing_secret_file` / `signing_secret_env`: an install with any other secret, or for another
`workspace_id`, is refused (403). `trust_first_install = true` drops the pre-shared secret and lets the
first install win; use it only on a private link nothing else can reach.

```toml
[extension]
enabled = true
workspace_id = "00000000-0000-0000-0000-000000000000"   # the workspace this runner serves
signing_secret_file = "~/.config/mesh-runner/extension-signing.secret"   # mode 600; same value as in Mesh
host = "127.0.0.1"
port = 8787
# authenticate to Mesh as the extension actor instead of basic auth + agent key
token_file = "~/.config/mesh-runner/extension.token"   # mode 600; or token_env = "NAME"
rotate_days = 30                                       # POST /ext/me/token/rotate; 0 = never
```

`runner_url` in the Mesh extension settings must reach `host:port`.

### Updating the runner

One command on the runner's host installs a release and one command goes back. No fleet drain is
needed: agent turns run in their own sessions and write their event stream to a file, the attempt
registry is SQLite, and a restarted runner re-attaches to live turns. Stopping the runner stops
scheduling, not work.

```sh
# install: the release commit, the head of release/<version> (= <release-merge>^2), never the merge
git archive <release-sha> | tar -x -C <dir>
python3 <dir>/ops/install.py --source <dir>            # catalog name = mesh_runner.__version__
# go back to a version already in the catalog
python3 ops/install.py --activate 0.1.44
# what is configured (with the commit it was exported from), what runs, what the catalog holds
python3 ops/install.py --status
```

`git archive` writes the exported commit and its parents into `SOURCE_COMMIT` (`export-subst`);
`--status` shows it as `commit.sha`, and `--source` refuses a tree exported from a merge commit
(`--allow-merge-commit` overrides). A tree copied from a checkout has no sha (`commit.why`).

`install.py` copies the tree into the catalog (`~/.mesh-runner-catalog/agent-runner/<version>`),
loads the live config with the new code, points the launchd job at the new release, stops and
starts it, and waits for the new process to publish its receipt in `status.json`. If the receipt
does not appear, the previous job definition goes back and the command exits non-zero. It never
reads or writes the attempt registry, leases, pause tokens or the config. Tests:
`tests/test_ops_install.py`.

The job always starts through the release's own launch guard:

```sh
python3 /absolute/release/src/mesh_runner/launch_guard.py \
  --target-release /absolute/release --config /absolute/runner.toml
```

The guard holds `runner.lock` across exec into the normal CLI and binds the state to the release
tree and the config bytes (`activated-release.json`, fsynced). Both `mesh-runner run/once` and
`python -m mesh_runner.cli run/once` enter it before opening the registry. `--check` performs the
preflight without changing the binding; it refuses while a runner owns the lock.

**Pending delivery rows across an update.** A row is pending when its prompt delivery could not be
proven (state UNKNOWN, or an unproven `interactive_prompt_intent`). The ordinary tick reconciles
such rows from the delivery journal. That depends on the journal contract, which
`launch_guard.CAPABILITY` versions, and not on the release tree or the config bytes: a target
enters with the rows still pending when the previously activated release on the same state
declared the same `CAPABILITY`. Nothing is declared safe; the rows stay fenced by the target's own
tick, as on a same-target restart. A never-activated state, a previous release that is gone or
unreadable, another state, or another `CAPABILITY` is refused with
`pending-delivery-target-change`. Bump `CAPABILITY` when the journal contract changes.

Releases up to 0.1.44 refuse any change of target or config while a row is pending. `install.py`
keeps the activation marker of the release it leaves (`activated-release.<version>.json`) and
puts it back before such a release starts, so going back to one works with a row pending; the
config must be the one that release was activated with.

Never clear queues, set READY by hand or replay a possibly accepted prompt.

The Mesh extension catalog (`Extensions → Updates`) records which version an instance wants; a
host on another version is reported as `version_mismatch` in the catalog state and nothing else
follows from it.

A fresh Codex session has no thread id before its first input: the installed CLI (0.159.x) creates
the rollout together with the first user message (no rollout without a user message in 400 local
sessions). The launch is therefore registered with PID, birth and turn but an empty session id, and the
session, rollout path, cursor and prefix digest are bound into the delivery journal as soon as the
rollout appears, together with the accepted phase. A driver death between stdin and that binding
stays UNKNOWN (`session-unbound`) with a resolution owner; it is never reported as success and the
prompt is never pasted again.

For a pending attempt, `mesh-runner recheck-delivery --config /absolute/runner.toml --agent NAME
--attempt UUID` reads a redacted native-evidence snapshot. Add `--submit --task TASK_UUID
--token TOKEN --turn TURN --evidence-sha256 SHA --request-id REQUEST_UUID` to request a recheck of
that exact snapshot. The command writes only an immutable private request. The owning tick
validates agent/task/attempt/token/turn/prompt digest, expiry, evidence SHA and whole-group death,
then runs the existing native proof validator. Its durable receipt reports exact terminal ACK,
proven pre-send retry through normal admission, or `unresolved:<reason>`. A request or an evidence
hash alone never authorizes delivery. Missing native IDs, unbound sessions and ambiguous native
send/exec remain pending with their diagnostic reason; this command cannot resolve every UNKNOWN.
Archive completed request/receipt pairs only when the bounded spool is full; a retry uses a new
request ID and fresh snapshot, never a renewed deadline for the old request.

An operator can restrict one task on one lane to a single fresh start with
`mesh-runner single-start --config /absolute/runner.toml --agent NAME --task TASK_UUID`.
Without extra options this reads the durable fence. Add `--request-id REQUEST_UUID
--authorization HTTPS_DECISION_LINK --reason "one new useful intent"` to preview a restriction;
add `--apply` to arm it in the existing runner database. By default this restricts an ordinary
start. Normal assignment, reserve/admit, writer, role and provider checks still apply. Arming refuses
any open attempt on the task, including UNKNOWN; resolve that attempt without replay first.

The permission is spent before the first reserve, even if admission fails or the runner crashes,
and the bound attempt gets at most one process launch. Subsequent ticks, restarts, fallback and
resume cannot launch it again. Refused prompts, delivery journals, usage, wakes and working
changes remain available for recovery. Other tasks and other lanes, including independent
review, keep their ordinary route. Repeating an ordinary request is idempotent and preserves its spent state.
A separately authorized new intent needs a new request ID, `--previous OLD_REQUEST_UUID`, and
no open attempt; the previous record remains in the audit history. Do not clear the fence or
rewrite attempt state to retry. Keep an existing operator pause until this command and its
enforcement are installed and preflight has confirmed the exact restriction.

A spent scoped Codex permission can be replaced when its bound attempt reached a known
terminal state before admit or launch. Use the same `--role tester`, `--codex-profile-ref`,
`--repository` and `--pause-token`, the spent permission ID in `--previous`, a new request ID,
and the approved decision's HTTPS link with `?comment=COMMENT_UUID` in `--authorization`.
The preview opens the registry read-only. Applying saves one armed permission with its
predecessor ID and retains the earlier permission and attempt records. The command refuses
an open attempt or a previously used decision, including a repeated replacement request.
The new permission still requires reserve, admit and a fresh checkout recheck before launch.

A separate decision can authorize one fresh author start during a recovery pause. Include
`--role author --pause-token TOKEN --repository GROUP/PROJECT` when previewing and applying
the decision. `TOKEN` is the basename of the lane's exact operation token in `pause.d/NAME/`.
It must be the sole pause, including config, legacy and host-wide pauses. The task must be
assigned to the lane in a work status and have a live typed GitLab MR link to the named
repository, which the lane must be admitted to lease from the matching host clone. The
token and any archived attempt stay in place. The fence is spent before reserve and allows
only the matching fresh launch, even if admission is refused.

When the fresh author scope is disjoint from a completed ownership checkpoint, first
run `single-start --checkpoint-plan --checkpoint-generation SOURCE_ATTEMPT --repository GROUP/PROJECT`
with the same config, agent and task. The read-only plan verifies every saved checkout
by replaying it in scratch and returns the generation SHA-256. It includes the manifest,
bundle and original clone ref pins for each saved repository. Review the repository scope
and proof before authorizing a replacement.

Pass `--checkpoint-generation SOURCE_ATTEMPT --checkpoint-digest SHA256` with the
authorized scoped replacement. The runner rechecks the digest and admission before
sealing every original checkpoint as detached in one handover transaction. The saved
trees and refs stay outside the checkout and remain available for recovery. A changed
generation, a live checkout of the original generation, or an overlapping repository
refuses the start.

## Service processes

Agent Chat and the Gmail observer can run as processes of their own,
so they keep working while the task loop is busy, restarting or crashed, and cannot slow a lane's
tick down. One top-level key, above `[runner]`, chooses them:

```toml
service_processes = ["chat", "gmail"]   # default [] = every service in the runner process

[runner]
...
```

`mesh-runner run` then starts nothing of a listed service in its own process. Its supervisor runs
`mesh-runner service <name> --config <the same runner.toml>` in a process session of its own,
starts it again with a backoff (1 s doubling to 5 min, back to 1 s after a run of a minute) when it
exits, and stops the ones it started when the runner stops (SIGTERM, SIGKILL after 15 s).
`status.json` gains `services`: per service `mode`, `state` (`running`, `watched`, `waiting`,
`stopped`), `pid`, `started_at`, `restarts`, `last_exit` (`code`, `signal`, `at`) and
`next_start_in`. Removing a name from the list (and restarting the runner) is the rollback.

A service runs once per state directory: `<state_dir>/services/<name>.lock` is held for the life of
the process and `<name>.pid` names it; a second copy exits with code 3. A runner that finds a
service already running (its previous run was killed, or the operator runs the service under a
launchd job of its own) watches that process instead of starting another and leaves it running
when it stops. The service's output goes to `<state_dir>/services/<name>.log`.

| Service | As a process | What the operator sets |
|---|---|---|
| `gmail` | reads mail on its own schedule (every `poll_seconds`) and writes the `gmail_*` rows and the outbox; the lanes only wake on the wake rows | `gmail_watch_v1 = true` and `gmail_watch_reader`, as before |
| `chat` | the claim loops and turn workers, over the chat agents' routing, adapters and start gate | `[chat] enabled = true`; `chat_workspace` `"none"` or `"read"`: a `"write"` chat leases card worktree slots, whose lock holds only inside one process, so the config refuses it as a process |

A chat process that starts (after a crash, or a runner stop) stops the chat windows a previous
chat process left, as a runner restart did: a session resumes on its next message, a turn that was
running is not finished. A runner restart alone no longer touches chats when the chat process is
not started by that runner.

**A dedicated instance** runs one service without a task loop: a config with the agents the
service needs, the service listed in `service_processes`, and a launchd job running
`mesh-runner service <name> --config <that config>` (`KeepAlive`, its own log). The entry point
needs no supervising parent. On a dedicated chat instance set `announce_controllers = false`: the
chat process then announces its own agents.

## Runtime catalog

With `[catalog] enabled = true` the runner is the catalog controller of the listed workspaces: it
reads its slice of the runtime catalog, checks that this host can execute it and reports what it
applied, under its own name (`mesh-runner`, the same name its agent leases carry) and version.
Off by default.

Every `interval_seconds` (120), per `[[catalog.workspace]]`:

- `GET /api/v1/workspaces/:ws/runtime/controllers/mesh-runner/desired` with `If-None-Match`; 304 keeps
  what is applied.
- The slice is checked against the host manifest (`manifest`): references resolve, every profile
  belongs to this controller and names an account, mode and harness the manifest knows with
  capabilities this host offers, and every account carries the manifest's own `credential_ref` and
  asks only for pools the manifest gives that mode. Credentials never travel in the slice.
- A slice that passes becomes `applied.json` (revision + digest; never an older revision than the
  one applied). A slice that fails is reported `rejected` for exactly its revision and digest, and
  `applied.json` stays as it was.
- `POST .../controllers/mesh-runner/report` (schema v2): the applied revision and digest, the
  controller's capabilities, `emergency_paused` (a file `emergency-pause` in `home`), pool states
  and profile models.

Pool states are read from files other host jobs write; the runner never probes a provider for them.
`observations` (`quota-observations/v1`: provider numbers per window) is mapped with `thresholds`
(default: block new launches and transfer at 99 %, readmit below 95 % after 10 min).
`harness_limits` (`harness-limits/v1`) holds usage limits a lane's own session printed: while one is
in effect the account's pools are `exhausted`. No data, stale data or an error is `unknown`, never
0 %. Without `observations` every pool is reported `unknown`.

A blocked pool whose reset time is known (`reset_at` of the reading, or the end of a harness limit)
does not depend on readings until then: without a fresh reading it stays blocked (source
`reset_pending` in `pools.json`) until that time, and is `available` after it (source
`reset_elapsed`) until a fresh reading says otherwise. The first launch on it then refreshes the
login and the reading. A blocked pool without a reset time is `unknown` once its reading is stale.

A lane the start gate holds with one `route:` reason for 30 minutes gets one `operator_alert`
(`route_hold:<lane>`) in `events.jsonl`, once per episode: a passed start gate or any other hold
reason, route or not, ends it.

Each pass writes `home/state.json` (`status: ok|error`, `outcome`, `revision`, `last_report_at`, and
`version_mismatch` when the catalog's controller version differs from this host's) and
`home/pools.json`; `desired.json` and `applied.json` go to `catalog_dir`. All files are mode 600.

```toml
[catalog]
enabled = true
manifest = "~/runtime/accounts.json"
observations = "~/runtime/quota-observations.json"
harness_limits = "~/runtime/harness-limits.json"
thresholds = "~/runtime/thresholds.json"
# interval_seconds = 120

[[catalog.workspace]]
id = "00000000-0000-0000-0000-000000000000"
reporter_key_file = "~/.config/mesh-runner/reporter.key"   # mode 600: an agent with the reporter grant
# home = "~/.local/state/mesh-runner/catalog/<id>"
# catalog_dir = "<home>"
# manifest = "..."                                        # this workspace's own manifest
```

## Accounts

The publisher of this extension holds no accounts and receives none of yours. The runner uses, on
the operator's machine: a Mesh agent key for each agent it serves (or the extension actor token,
`token_file` / `token_env`); the operator's own Claude Code / Codex logins for the sessions it
starts; and, optionally, the operator's GitLab token for merge and pipeline checks. All of them are
read from files or environment variables the operator provides and are never logged.

## Network

The runner talks only to the Mesh instance in its config, the git remotes of the repositories the
operator lists (it fetches them) and, if configured, the operator's GitLab. The harnesses it launches (Claude Code, Codex) reach their own providers under their own
configuration. With `[extension] enabled = true` it listens on `host:port` (`runner_url`) for
`/healthz`, `/mesh/install` and `/mesh/events`, signed requests only.

## Telemetry

Nothing is sent to the publisher or to any third party. The runner writes local state only:
`runner.sqlite`, `status.json`, and the event and turn logs under `state_dir`.

## License

Apache 2.0 — see [LICENSE](LICENSE).

### Held slots of finished attempts

A slot with uncommitted tracked edits is `held`, never wiped on release. A held slot is
not leased again, and a WAIT restores into a fresh lease, so such a slot only keeps the
pool smaller. About once an hour per slot (at most three per maintenance pass) the runner
frees a held slot when its attempt is finished (`completed`, `failed`, `aborted`) and its
task can no longer resume there: the task is done, cancelled or deleted, or is no longer
assigned to the agent, or the slot has been held longer than 24 hours with no newer attempt of the agent on the task.
A task still assigned to the agent with an open (running, waiting, ready) attempt is never
touched.

Before the slot is freed its uncommitted state (tracked edits and untracked files that are
not ignored) is committed, on top of the slot's HEAD, to `refs/mesh-runner/archive/<attempt>-<slot>-<UTC stamp>`
in the base clone. The ref lives outside `refs/heads` and `refs/tags`, is never pushed by
the runner, and is recorded in the log and as a `slot-archived` event of the attempt. If the
work cannot be saved and verified the slot stays held and the reason is logged.

`mesh-runner free-slot --config runner.toml --path <slot> --archive` does the same for one
held slot on demand; without `--archive` an unsafe slot is still refused.

### External archive root

Untracked, non-ignored slot files are archived before a slot is freed. By default they go to
`<state_dir>/slot-archive/<owner>/<UTC stamp>-<slot>`. To keep them off the internal disk:

```toml
[runner]
archive_root = "/Volumes/fleet/mesh-runner/slot-archive"   # archive goes to <archive_root>/<owner>/...
archive_require_mount = "/Volumes/fleet"                   # optional guard, needs archive_root
```

With `archive_require_mount` the archive is written only if that path is a mounted volume (its
device differs from its parent's), the archive root resolves inside it, and the volume is not on the
`state_dir` device. Otherwise (volume missing, check error, destination substituted) the archive raises,
the slot stays held, the source files stay in the slot, and nothing is created on the internal disk.
`archive_root` itself is never created by the runner when a mount is required: create it once on the
volume (an operator step), otherwise slots stay held. Internal logical pool roots with slots
symlinked onto the SSD work. Without `archive_root` behaviour is unchanged (per-owner directories
under `<state_dir>/slot-archive`, so existing recovery and inventory by path keep working).

All archive writes (mkdir, create, copy, read-back) go through directory fds opened under the verified
volume, so a lost or substituted mount can only make an operation fail; the path is never resolved
again through the internal disk. Before every source rename and before the `complete` receipt the
configured mount and `archive_root` are re-checked against the held descriptors (still a mount point,
same device and inode, root path unchanged); an unmount, replacement or check error refuses, returns
the moved entries to the slot (no replace) and keeps the slot held. The archived copy is read back and compared (bytes, symlink targets,
tree) before anything in the slot is touched.

Sources are never deleted by the runner. After the read-back each entry is renamed (atomic, same
device) into a quarantine `<real slot parent>/.quarantine-<slot>/<UTC stamp>-<n>/`, beside the real slot
directory on the slot's own device. A `manifest.json` is committed first (temp file, fsync, rename,
directory fsync): slot, owner, attempt, archive reference, and per entry the original relative path,
type and sha256 / symlink target. It goes `renaming` -> `complete`. Any error leaves the data in the
slot or in the quarantine and the slot held. A run left in `renaming` is reconciled at the next free:
every entry must be in the quarantine or still in the slot (it is then archived again), otherwise the
slot stays held; once accounted for the manifest becomes `recovered`, which is the recovery receipt.
The quarantine is outside the slot, so it is never re-archived, reset or reused.

```
mesh-runner quarantine-list --config runner.toml --path <slot> [--verify]
mesh-runner quarantine-restore --config runner.toml --path <slot> --run <run>
```

`quarantine-list` prints each run's state, attempt, archive reference and where each entry is now
(`quarantine` / `slot` / `missing`; `--verify` recomputes the checksums). `quarantine-restore`
checksum-verifies every entry of a run and moves it back to its original place; an occupied target or a
mismatch refuses the whole run. Restore works only on a `held` or `free` slot (never a leased one, where an
agent is writing) and holds the slot row by compare-and-swap while files move. There is no automatic purge and no TTL: retention and deletion of
quarantines are a separate contract (their bytes stay on the SSD until an operator removes them after
comparing with the archive). Any external cleaner must leave `.quarantine-*` directories alone.

Guarantee boundary: recoverability when the archive fails or is substituted *during* the operation. It
is not a cross-device transaction, and the quarantine sits on the same SSD as the slot, so it is not an
independent backup and does not protect against loss of the SSD or deletion of data after the
operation succeeded. After a restart an entry copied by an interrupted run may exist twice in the archive.

### Worktree disk admission

`[runner] min_free_gb = 0` disables the disk admission floor by default. Set a
positive value explicitly (GiB, e.g. `15`) after measuring the filesystem that
contains `state_dir/worktrees`. Below it, new task admission waits before Mesh
checkout; leasing also rechecks before fetch, free-slot reuse and worktree
creation. Ready attempts with existing leases also wait before reserving writer
authority; session preparation and process creation recheck the floor. Their
leases, checkpoints and WAIT context remain intact. Existing writers are not
stopped. This is a free-space floor, not a
reservation or a limit on growth by writers already running. No automatic
cleanup runs. WAIT checkpoints and held slots remain intact. On restart, an
interrupted checkpoint release (`verified`/`releasing`) may finish below the
floor after verifying its durable snapshot; this returns the source lease and
can free space. The journal reaches `released`, but checkpoint restore checks
the floor before acquiring a target or replaying files. A low-floor hold does
not admit a new writer, discard the checkpoint, or erase its WAIT context.
Release verification itself performs a temporary scratch replay with a separate
budget of snapshot bytes + twice object bytes + 512 MiB; the configured floor
guards target restore and new writers, rather than forbidding all writes.
Below the floor, resume finishes release only when every remaining leased repo
already has a `verified`/`releasing` journal entry; a partial inventory needing
a new snapshot is retained until sufficient space returns.

New WAIT captures also reserve `min_free_gb` (at least the existing 512 MiB
technical reserve) beyond their estimated snapshot/replay peak: twice the tree
bytes plus three times the shared Git object bytes. Free space is checked again
before scratch replay. A capture that cannot fit retains its source lease and
WAIT, without starting a harness; another smaller WAIT can still be captured.
Checkpoint capture and replay allocations are serialized across lane threads
inside one Runner process. External writers are not locked or reserved, so a
later loss of space fails the capture safely and removes its pending copy.
Restart recovery of already `verified`/`releasing` checkpoints keeps the technical
replay budget above: it may finish returning a lease below the configured floor,
but subsequent target restore/new work still requires the floor.

`mesh-runner pool --config runner.toml` reports `pool_size_mb`, slot counts,
`disk_free_gb` and durable `evicted_total`. The same `pool` object is added to
`status.json`. Size sampling uses a bounded `du` and is cached for 60 seconds;
`null` means the sample failed/timed out. Size includes checkpoint data under
the pool root, which eviction never touches.

Preview a conservative batch:

```
mesh-runner pool --config runner.toml --evict --idle-hours 6 --keep 2 --max-evictions 4
```

Only detached, registered, idle **free** managed slots with no tracked edits,
untracked files, ignored files/directories, index flags that can hide tracked
edits, or commits missing from local remote refs qualify. Index-flagged slots
are quarantined for operator inspection. Thus a warm slot containing `node_modules`, build outputs or
ignored evidence is preserved. There is no `git clean`, forced removal or cache
delete. The lowest numbered `--keep` slots of each pool are retained regardless
of state. Inspection is bounded (64 rows/10 seconds per pool, 30 seconds per
command); the result is a batch, not an exhaustive inventory.

For an approved batch, stop the service, ensure no other slot maintenance tool
is running, then repeat with `--apply`. Apply refuses while another Runner owns
its exclusive lock, reinspects and claims each free row as held before normal
`git worktree remove`. Removal failure or interruption leaves a durable held
row requiring explicit operator inspection; automatic held-slot recovery will
not free it after restart. There is no deletion fallback and no lease is stolen.
Restart normally afterward. Eviction is
irreversible checkout removal; it is intentionally explicit and conservative.

Roll out separately from the software update: inspect current disk and pool;
review the dry run; obtain capacity safely before enabling a floor above current
free space; apply a bounded approved batch with the runner stopped; remeasure;
then opt in to the measured floor and verify `plan`/`pool`/`status.json` and one
normal admission. To roll back the policy, set the floor back to `0`. Removed
clean worktrees are recreated on demand, while the base clone's refs remain.
This feature alone does not prove any host's pool is below a size target.

### Rearm one start after infrastructure recovery

Preview an explicit, scoped permission after repairing infrastructure:

```
mesh-runner rearm-cap --config runner.toml --agent my-agent --task <full-task-uuid> --reason "transport repaired and verified"
```

Add `--apply` to record the permission; `--dry-run` is the default. Only a current
start cap with no open attempt or declared WAIT qualifies. One permission may
be issued per exact cap record. The next attempt atomically consumes it and
records its ID, reason, time and attempt in durable audit history. Failed launch
also spends the permission: there is no retry loop or counter reset. Normal
authentication, human, dependency, WAIT and turn-budget admission checks still
run. Holds before attempt reservation leave it pending; later refusal, including
authentication at launch, spends it without bypassing the hold. A changed cap invalidates
it. This command never edits Mesh or clears other holds.

### Review attempts without a verdict: hand-up and `rearm-review`

A review attempt that ended without a verdict is fed to the reviewer again, at most
`daily_start_cap` attempts per card since UTC midnight. Only attempts that held a round count: a
turn the runner read to its end (a readable outcome, or a turn that ended without one). An attempt
the infrastructure stopped first (a quota or limit switch, a harness error, a spawn failure, a
prompt never proven delivered) is not counted.

At the cap the card is not held silently until midnight. The runner writes a `REVIEW CAP` note on
the card (each attempt and how it ended, the open merge requests with their head, the reviewer)
and files a request card for the next lead up the agent's chain (`lead`, its `lead`, then the
project lead). The card stays in review with the same reviewer. The count starts again from:

- a comment on the card after the hand-up from anyone but the reviewer (runner notes do not count);
- assigning the card to another reviewer (each reviewer has its own count);
- an operator's `rearm-review`;
- the next UTC midnight.

Two hand-ups in a row without a verdict and the next one goes one level up the chain; a verdict
ends the run. Each reset is stored with its author and reason (marks `review_cap_reset` and
`review_cap_reset_audit:<id>`).

```
mesh-runner rearm-review --config runner.toml --agent my-reviewer --task <full-task-uuid> --reason "account restored"
```

Without `--apply` it is a preview and writes nothing. It is refused when the agent has an open
attempt on the task or there is nothing to reset. Normal admission still runs at the next start.

## Optional start order (`queue_order_command`)

Per agent, absent = off (no subprocess). The command gets `{"version":1,"agent","candidates":[{id,priority,created_at,version,workspace_id,project_id}]}`
on stdin (runner order; never title, body or labels) and prints `{"version":1,"order":[ids]}`. The runner accepts `order` as an
exact permutation of the input; exit != 0, timeout (`queue_order_timeout_seconds`, default 3, process group killed), non-JSON,
another version or a bad permutation fall back to the runner's order (logged on the edge). Results are cached for
`queue_order_cache_seconds` (default 60) per agent + ids + priority/version. It reorders the ordinary class only: decision
requests stay first, cap-waiting cards last, reviews untouched; every admission rule still runs per card before its start.
An accepted reply can include `fair_ids`, a list of distinct IDs from `order` selected for fairness.
For ordinary attempts the runner writes `queue_order` in its local attempt database with that
task's fairness flag and the IDs it tried and passed over earlier in the same dispatch. A null
flag means there was no accepted fairness assignment, including on fallback.

## Optional external source reviews (`source_review_command`)

A selected reviewer can execute a pinned external review while its delivery card
keeps its owner and workflow status. This per-agent helper is disabled by default.
`source_review_timeout_seconds` bounds each subprocess call (default 60 seconds).
The helper receives JSON version 1 with `agent_id`, `lane` and `phase` on stdin:

- `list` returns `{"version":1,"jobs":[...]}` (at most 64 distinct source cards).
- `check` also receives `unit`; it returns version 1, the exact `job_id`, and
  `status: "ready"` after authenticating the selected reviewer and current evidence.
- `result` revalidates the same unit and returns `status: "verified"` and a positive
  `note_id`. Worker prose or a successful process exit cannot complete a unit.

Each unit pins `source_task_id`, `project_id`, `delivery_owner_id`, `reviewer_id`,
`reviewer_lane`, `mr_url`, `head_sha`, and six SHA256 fields: `binding_sha256`,
`contract_sha256`, `package_sha256`, `criteria_sha256`, `manifest_sha256`, and
`source_context_sha256`. It has `version: 1`, `scope: "external-source-refresh"`,
`purpose: "delta-review"` or `"verify-admission"`, and `inputs` containing absolute
paths for `contract`, `package`, `files_root`, and `brief`. `job_id` is SHA256 of the
UTF-8 JSON object without `job_id`, sorted keys, compact separators, and literal
Unicode. A verification unit also pins `existing_note_id`; it must return that note
and may run on a completed delivery without reopening it or publishing another note.

The configured helper is a trusted local integration. It must validate the immutable
package, bound independent identity and roles, original and current source evidence,
receipt attribution, native subject/head, workflow context and gates on every check.
The runner supplies the lane's own key and identity; discovery alone is not admission.
It checks again before checkout and immediately before spawning the ordinary harness.
Account capacity, host limits, a real Mesh checkout, durable prompt delivery and process
supervision still apply. Product repository worktrees and owner turn commands are excluded.
The worker receives the descriptor in `MESH_RUNNER_SOURCE_REVIEW`; the start gate also
receives it and must revalidate the same scope instead of the delivery card's merged MR.

Launch intent is persisted before spawning. Failed, interrupted or unverifiable units
are not automatically replayed; an operator must inspect the attempt and explicitly
stage another unit. `source_review_launch_intent`, `source_review_started`, and
`source_review_verified` events link the job, attempt, subject/head and verified note.
Normal owner completion comments, workflow changes and task turn outcomes are suppressed
for these bounded units. Ordinary task and review queues retain their existing behavior.

Native manifest scope reviews use a separate typed queue and strict opt-in
`manifest_review_enabled`. See [the request schema and operator commands](docs/manifest-review.md)
for immutable submission, authenticated consumer admission and durable delivery receipts.

For an active operations card, `mesh-runner ops-prechange` selects and delivers an
independent review of pinned Git files while retaining the source owner and stage.
See [active-card pre-change review](docs/ops-prechange.md) for dispatch, receipts,
interrupted-run recovery and an isolated installation without a service restart.
