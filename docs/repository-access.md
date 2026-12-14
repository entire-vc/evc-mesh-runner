# Repository access from Mesh, host inventory apart

## Two separate things

**Host inventory**: the top-level `[[repositories]]` section of `runner.toml`, not a `[runner]` option.
It lists which base clones exist on this host, each with its canonical project stated explicitly:

```toml
[[repositories]]
name = "evc-mesh"                 # pool name: worktrees/<agent>/<name>/slot-N
provider = "gitlab"               # default gitlab
host = "git.example.com"          # lowercased; scheme, userinfo and default port dropped
project_path = "entire-vc/evc-mesh"   # leading/trailing '/' and '.git' dropped
base = "/srv/repos/evc-mesh"
remote = "origin"
branch = "main"
max_slots = 4
# fetch_url_overrides = { ... }   # as in agents.repos
```

Names and primary projects are unique. Explicit pool aliases may share a primary's canonical
project, with separate base clones. The canonical project is never derived from a git remote, so a
clone that is missing is still known. Neither a clone nor another lane's config grants anything.

**Permission**: `GET /agents/me` -> `repository_access`, read by `refresh_me()`, the first action
of every tick, before `resume_ready`/`start_new`:

| Mesh answer | Lane leases |
|---|---|
| `null` / field absent, never seen an explicit state | legacy `agents.repos` (temporary fallback) |
| `{revision, repositories: [{provider, host, project_path}]}` | inventory entries whose canonical project is listed |
| `{revision, repositories: []}` | nothing: an explicit deny-all |

Matching uses normalized `(provider, host, project_path)` only; the same `project_path` on another
host or provider is a different repository.

## Last known good

- A valid explicit state is stored in the runner's Store (`marks`, task `_repository_access`). A
  restart during a Mesh outage starts from it, not from legacy.
- Mesh unreachable, a malformed answer (whole answer refused, never a partial list), or a later
  `null`/missing field after an explicit state: the last valid state stands. Logged once per
  revision/payload. A damaged stored record denies everything until Mesh answers.
- Mesh raises `revision` on every change, so only a strictly greater revision replaces the current
  state (and the stored record). An older revision, or different content at the same revision, is a
  stale or reordered answer: ignored and logged once, so it can never undo a newer revoke.
- Where Mesh and legacy `agents.repos` differ, it is logged once per revision/composition.

## Admission

- Preflight (`repo_requirements.check(..., access=...)`): not allowed by Mesh -> `no_membership`;
  allowed but no inventory entry or no clone on disk -> `missing_approved_clone`. Both name the
  Mesh / inventory action. The fingerprint carries the source, so a lane moving to Mesh hands the
  new action off once.
- A new revision drops the held-card cache at once (`_repo_hold_checked`), also when the lane's
  local repository names did not change (e.g. `no_membership` -> `missing_approved_clone`).
- Grant: newly allowed inventory clones are registered in the pool hot, and the failed-start backoff an
  access refusal set is dropped; the next tick starts the card. A deadline another
  failure set since stays. A waiting attempt gets the granted repository on its next resume
  (`docs/repo-preflight.md`).
- A Mesh grant is the runner's permission only: the lane still fetches with its own forge identity.
  Give that user at least Reporter on the project before the `PUT`, else the start fails on
  `git fetch` and the whole lane's starts pause for `abort_backoff_minutes`.
- Revoke: a running process is not stopped and its leases are not released; the repository stays
  registered in the pool while the lane holds slots of it. New starts, and resumes whose card needs
  it, are checked against the current permission. Under Mesh access a config entry alone does not
  pass `admit-workspace-repo`.
- `admit-workspace-repo` pins the permitted host inventory spec under Mesh access, including its
  slot limit; a never-migrated lane still pins `agents.repos`. The CLI reads the persisted permission
  without modifying the registry; the tick checks the current permission again.
- An admission exception returns `failed_preserved` with a bounded, credential-masked `error`
  (`stage`, `type`, `message`) in the receipt and a matching request ID in the log. Preconfigured
  pool entries and existing workspaces, sessions and leases stay intact. Repair the reported cause,
  then submit a new request ID for the same attempt with its current wait generation; an existing
  admission intent adopts a lease created before an interrupted commit.
- `status.json` per lane: `repository_access` = `{source: legacy|mesh, revision, repositories, lane_repos}`.

For fenced Docker ACP GitLab publication on a legacy lane, keep the repository in
`agents.repos` and declare its canonical project in `[[repositories]]`. The two entries
must agree on pool name, base, remote, branch and fetch URL overrides. The registered
clone's selected remote must identify that exact project on the configured GitLab host.
ACP still requires one checkout leased to the current attempt and uses the lane's GitLab
username. To remove the legacy publication binding, remove the inventory entry if it is
dedicated to this binding, or disable ACP GitLab publication for the lane. The lane's
repository permissions are independent of this binding.

Operator-registered local bare canonical sources use a separate, attempt-scoped
registry and `--local-canon` admission/revocation. They never enter the forge
inventory or widen Mesh permissions; see [local canonical admission](local-canon-admission.md).

## Operator-confirmed checkout scope

To enable exact checkout for the registered `riker-workspace` local canonical repository, add
the optional installation table with an absolute, normalized policy path.

```toml
[runner.bob_checkout_scope]
policy_file = "/path/to/bob-checkout-scope.json"
```

Use an operator-managed path that worker identities cannot write or replace. The Runner opens
the file read-only. Each ancestor must be root-owned and non-writable by group and others.
The file must be root-owned with mode `0444` and one hard link. Symlinks and extended ACLs
are refused. Confirm the publication path and its permissions before enabling the option.

The JSON document contains `version: 1` and a `bindings` array with at most one row per task.
Each row has these fields.

| Field | Value |
|---|---|
| `workspace`, `project`, `task`, `owner` | Mesh UUIDs for the task and its current assignee |
| `stage` | `author` or `pre-change` |
| `repo` | `riker-workspace` |
| `source` | Local canonical source fingerprint from the installed Runner |
| `revision` | Positive integer for the binding version. Advance it when a binding changes. |
| `active` | Boolean. Set it to false to close the binding. |

Use the installed Runner's Python environment to read the fingerprint from the configured source.

```sh
python - "$CONFIG" <<'PYTHON'
import sys
from mesh_runner.config import load
from mesh_runner.local_canon import fingerprint

source, = (source for source in load(sys.argv[1]).local_canon_repositories
           if source.spec.name == "riker-workspace")
print(fingerprint(source))
PYTHON
```

An active row requires the registered local canonical source in the lane's current authorized
inventory. The same source registration serves WAIT and handback. An explicit Mesh ACL takes
precedence over the legacy lane inventory and can remove a local-only pool from it.
Exact checkout requires a complete VCS list with no conflicting links. Preflight still checks any
visible MR links when the response is incomplete. A PRE-CHANGE binding requires a typed
PRE-CHANGE task and a reviewer distinct from the original assignee. Existing source and runtime
pins still apply.

The Runner reads the binding again after Mesh checkout and records an attempt pin before
leasing. If the binding becomes unavailable or changes after use, resume holds the attempt
with its checkpoint intact. New attempts with unavailable scope use ordinary admission.

## Who is told about a refusal

`undeclared_repo`, `no_membership` and `missing_approved_clone` need whoever grants repository
access and creates host clones. That addressee is `[runner] repo_access_contacts`: Mesh agent names
in order of preference, e.g. `repo_access_contacts = ["<infra agent>", "<fallback lead>"]`. The
handoff comment then opens with the line

    @<contact> repository access for lane <lane>: <reason> <group/project>

followed by `[runner] repository preflight: ...; next_actor=<contact>; action: <full action>` and the
`repo_preflight={...}` facts. It does not start with `[runner`, so the contact's runner files a
request card from the mention (`deliver_mentions`). A lane never addresses itself (its own mention
files no card): the contact's own lanes address the next name in the list.

- Once per fingerprint and addressee. The same refusal on later ticks writes nothing; a changed
  fingerprint writes one new signal: another repository or reason, or a new Mesh `revision` of the
  lane's access that still leaves the card blocked.
- A card held by a release without addressing (bare fingerprint mark) is addressed once after the
  upgrade, and once more if the addressee changes.
- Runner-side reasons (`checkpoint_conflict`, `no_assigned_checkout`) keep the plain `[runner]`
  comment with `next_actor=runner`; `no_free_slot` writes nothing. Neither addresses anyone.
- An access reason sorts before a runner-side one, so a checkpoint never hides it.
- `repo_access_contacts` unset or `[]`: the plain `next_actor=operator` comment, as before.

## Install and rollback (parent card)

1. Mesh API with `repository_access` merged and deployed; the Runner reads `null` until then.
2. Add `[[repositories]]` for every base clone of `agents.repos`, keeping the same `name`s (pool
   names and checkpoint journals refer to them).
3. Install the release by the ordinary path; check `status.json` -> `repository_access.source == "legacy"` for every lane.
4. Per lane, write the initial list through `PUT /agents/{id}/repository-access` (operator, or
   runtime_manager for another lane). The next tick shows `source: "mesh"`, the revision and `lane_repos`.
   Each granted project needs the lane's forge user as a member (Reporter or above) first. A lane
   whose `agents.repos` include a clone without a forge origin (a local bare repository) cannot
   move to Mesh access: the inventory has no entry for it and the explicit list would drop it.

Ownership snapshots captured under a previous pool name can return through ordinary admission if
the old clone remains configured and its selected remote identifies exactly one already granted
inventory project. The inventory clone and the pool's registered clone must agree with that identity.
Only the new attempt's journal uses the current pool name; snapshots and the source journal's names
stay unchanged. Two source pools resolving to one destination, ambiguous inventory, or a revoked
project refuse before adoption or a new lease. Keep both snapshots for an explicit resolution.

If two source pools hold independent work for the same granted project, declare both in the host
inventory instead of renaming both into one destination. Keep the primary entry and add the old
pool with its original name, base clone, selected remote and the same canonical project:

```toml
[[repositories]]
name = "app-old"
provider = "gitlab"
host = "git.example"
project_path = "group/app"
base = "/srv/repos/app-old"
remote = "origin"
pool_alias_of = "app"
```

Here `app` is the primary inventory entry for `gitlab:git.example/group/app`. Aliases point directly
to that primary; missing targets, chains, different projects, shared base clones and implicit
duplicate projects are refused. This is an explicit operator inventory choice, not a Mesh grant:
only lanes already granted that project receive both pools. Legacy `agents.repos` cannot declare
aliases. Admission still verifies each source and destination's selected remote. Two restored pools
must use different Git common directories, even if their base paths differ.

Ordinary ownership return restores each snapshot into its own named pool, including distinct HEADs,
identical branch names, index state and uncommitted work. It never selects a winning HEAD or merges
the pools. The launch prompt carries an explicit receipt with each pool, alias target, canonical
project, issued workspace, HEAD and branch. Source snapshots stay immutable. Remove an alias only
after its separately preserved work and inherited ownership snapshots no longer require that pool.

Rollback: reinstall the previous release. It ignores `[[repositories]]` and the stored record and
goes back to `agents.repos`. The Mesh API cannot set a lane's list back to `null`, so one lane
cannot return to legacy on its own: to give it its old reach without a rollback, `PUT` the projects
its `agents.repos` named. A full return to legacy is the release rollback above.
