"""Seal a completed ownership generation for an explicitly scoped author start."""
import hashlib
import json
import tempfile
from pathlib import Path

from . import checkpoint_admission, repo_access
from .checkpoint import Checkpoints, base_objects_dir, manifest_digest
from .store import OPEN
from .workspace import InventoryError, git


def digest(sources):
    return hashlib.sha256(json.dumps(sources, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def local_origin(spec, env):
    """Some legacy host clones have an absolute local origin rather than a forge identity."""
    origin = git(spec.base, "config", "--get-all", f"remote.{spec.remote}.url",
                 env=env, recover_locks=False, check=False)
    if not Path(origin).is_absolute() or "\n" in origin:
        return None
    for mode in ((), ("--push",)):
        if git(spec.base, "remote", "get-url", *mode, "--all", spec.remote,
               env=env, recover_locks=False) != origin:
            return None
    canonical = Path(origin).resolve(strict=True)
    common = Path(git(canonical, "rev-parse", "--path-format=absolute", "--git-common-dir",
                      env=env, recover_locks=False)).resolve(strict=True)
    return [str(common), common.stat().st_dev, common.stat().st_ino]


def source_refs(path, manifest, spec, env=None):
    """Prove the durable objects and their pins belong to this configured clone."""
    project = checkpoint_admission.clone_identity(spec, env) if spec else None
    local = local_origin(spec, env) if spec and not (project or spec.project) else None
    objects = base_objects_dir(spec.base, env) if project or local else None
    if (objects is None or not manifest.get("objects")
            or not Path(manifest["objects"]).samefile(objects)
            or spec.project and spec.project != project):
        raise InventoryError("archive source clone binding differs")
    base = f"refs/runner-checkpoint-bases/{path.name}"
    stash = f"refs/runner-checkpoints/{path.name}"
    refs = dict(line.split(" ", 1) for line in git(
        spec.base, "for-each-ref", "--format=%(refname) %(objectname)", base, stash,
        env=env, recover_locks=False).splitlines() if line.rpartition(" ")[0] in (base, stash))
    bundle = manifest.get("bundle")
    if bundle and refs.get(base) != bundle["base"]:
        raise InventoryError("archive checkpoint base ref differs")
    return {"project": project, "local": local, "refs": refs}


def bundle_digests(path, manifest):
    bundle = manifest.get("bundle")
    parts = [] if bundle and bundle["mode"] == "none" else [Path("commits.bundle")]
    parts.extend(Path("submodules") / str(i) / "commits.bundle"
                 for i, sub in enumerate(manifest.get("submodules", [])) if sub["gitdir"])
    digests = {}
    for part in parts:
        file = path / part
        if (not file.is_file() or file.is_symlink()
                or file.resolve(strict=True) != path.resolve(strict=True) / part):
            raise InventoryError("archive bundle path differs")
        with file.open("rb") as stream:
            digests[str(part)] = hashlib.file_digest(stream, "sha256").hexdigest()
    return digests


def source(store, owner, task, generation, *, allow_sealed=False):
    attempt = store.get(generation)
    mark = store.mark(owner, task, "ownership_loss")
    try:
        note = json.loads(mark[0]) if mark and mark[0] else {}
    except (ValueError, TypeError) as e:
        raise InventoryError("archive ownership note is unreadable") from e
    saved_paths = note.get("workspaces") if isinstance(note, dict) else None
    rows = [dict(row) for row in store.db.execute(
        "SELECT * FROM workspace_checkpoints WHERE owner=? AND attempt=? ORDER BY repo",
        (owner, generation))]
    try:
        handover = store.mark(owner, task, f"ownership_handover:{generation}")
        receipt = json.loads(handover[0]) if handover else None
    except (ValueError, TypeError) as e:
        raise InventoryError("archive handover receipt is unreadable") from e
    sealed = (isinstance(receipt, dict) and receipt.get("archive_sha256")
              and (receipt.get("owner"), receipt.get("task"), receipt.get("previous")) == (owner, task, generation)
              and all(row["phase"] == "detached" for row in rows))
    owns = (isinstance(note, dict) and note.get("checkpointed")
            and (note.get("attempt"), note.get("task"), note.get("lane")) == (generation, task, owner)
            and isinstance(saved_paths, list) and all(isinstance(p, str) for p in saved_paths)
            and attempt and sorted(saved_paths) == sorted(attempt.workspaces))
    if (attempt is None or attempt.agent != owner or attempt.task_id != task
            or attempt.state != "completed" or not rows
            or not (owns or (allow_sealed and sealed))
            or (handover and not sealed)
            or len({row["checkpoint"] for row in rows}) != len(rows)
            or len(set(attempt.workspaces)) != len(rows)
            or sorted(row["source"] for row in rows) != sorted(attempt.workspaces)
            or any(row["phase"] not in ("released", "transferred", "detached") for row in rows)):
        raise InventoryError("archive ownership generation changed or incomplete")
    if store.db.execute(
            "SELECT 1 FROM slots WHERE attempt=? AND state='leased'", (generation,)).fetchone():
        raise InventoryError("archive ownership generation still holds a lease")
    if store.db.execute(
            "SELECT 1 FROM workspace_checkpoints original JOIN workspace_checkpoints other "
            "ON other.checkpoint=original.checkpoint AND other.attempt!=original.attempt "
            "JOIN attempts active ON active.id=other.attempt "
            f"WHERE original.owner=? AND original.attempt=? AND active.state IN ({','.join('?' for _ in OPEN)})",
            (owner, generation, *OPEN)).fetchone():
        raise InventoryError("archive generation has a live adopter")
    return mark, rows, receipt


def entry(root, row, task, generation, spec, wanted, env=None):
    repo, path = row["repo"], Path(row["checkpoint"])
    if path.parent != root:
        raise InventoryError(f"{repo}: archive snapshot owner/path differs")
    sha = manifest_digest(path)
    manifest = Checkpoints.parse_manifest(path, expected_sha256=sha)
    metadata = manifest["metadata"]
    if ((metadata.get("task"), metadata.get("attempt"), metadata.get("repo"), manifest["source"])
            != (task, generation, repo, row["source"])):
        raise InventoryError(f"{repo}: archive snapshot binding differs")
    try:
        refs = source_refs(path, manifest, spec, env)
        bundles = bundle_digests(path, manifest)
    except (InventoryError, OSError) as e:
        raise InventoryError(f"{repo}: {e}") from e
    if refs["project"] == wanted:
        raise InventoryError(f"{repo}: archive overlaps the requested repository")
    return [repo, str(path), row["source"], sha, refs, bundles]


def plan(store, pool_root, owner, task, generation, configured, gitlab_url, repository, *, replay=False):
    """Read the exact journal and pins. The operator plan also replays each saved tree."""
    wanted = repo_access.card_identity(gitlab_url, repository)
    specs = {spec.name: spec for spec in configured}
    if not wanted:
        raise InventoryError("archive target must be a canonical repository")
    targets = [spec for spec in specs.values() if (not spec.project or spec.project == wanted)
               and checkpoint_admission.clone_identity(spec) == wanted]
    if len(targets) != 1:
        raise InventoryError("archive target does not have exactly one configured clone")
    mark, rows, receipt = source(store, owner, task, generation, allow_sealed=True)
    root = pool_root.parent / "checkpoints" / owner
    entries = [entry(root, row, task, generation, specs.get(row["repo"]), wanted) for row in rows]
    pin = digest(entries)
    if receipt and (receipt["archive_sha256"] != pin or receipt.get("sources") != entries):
        raise InventoryError("sealed generation no longer matches its handover receipt")
    if replay:
        with tempfile.TemporaryDirectory(prefix="runner-checkpoint-plan-") as temp:
            proof = Checkpoints(Path(temp))
            for item in entries:
                proof.verify_pinned(Path(item[1]), item[3])
        if (checkpoint_admission.clone_identity(targets[0]) != wanted
                or source(store, owner, task, generation, allow_sealed=True) != (mark, rows, receipt)
                or [entry(root, row, task, generation, specs.get(row["repo"]), wanted) for row in rows] != entries):
            raise InventoryError("archive changed during replay proof")
    return {"owner": owner, "task": task, "generation": generation, "repositories": [repository],
            "snapshots": entries, "sha256": pin, "replay": replay}


def adopt(runner, attempt, recovery, targets):
    """Commit the archive receipt and all detached rows in the normal handover transaction."""
    from .checkpoint_handover import adopt_reduced

    pin = recovery["archive"]
    owner, task_id = runner.agent.name, attempt.task_id
    original = source(runner.store, owner, task_id, pin["generation"])
    _, rows, _ = original
    specs = [*runner.cfg.host_repositories, *runner.agent.repos]
    wanted = repo_access.card_identity(runner.gitlab.base_url, recovery["repository"])

    def validate():
        from .single_start import pause_matches

        if (not runner._still_ours(runner._task(task_id), "work")
                or not pause_matches(runner, recovery)
                or source(runner.store, owner, task_id, pin["generation"]) != original
                or checkpoint_admission.read_required_repositories(runner.mesh, task_id) != {wanted}
                or targets is None or len(targets) != 1
                or checkpoint_admission.clone_identity(
                    runner.pool.repos[next(iter(targets))], runner.pool.env) != wanted):
            raise InventoryError("archive task, repository or source generation changed")
        return runner.access.stamp()

    return adopt_reduced(runner.pool, pin["generation"], attempt.id,
                         dict.fromkeys(row["repo"] for row in rows), validate, specs,
                         archive=(pin["sha256"], wanted))
