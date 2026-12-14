"""Admit a bounded config delta without changing the signed startup binding."""
from __future__ import annotations

import json
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

from . import config_reload_admission, headless_enrollment, launch_guard


def _safe_clone(base: Path, protected: tuple[Path, ...]) -> bool:
    try:
        physical = base.resolve(strict=True)
        if not physical.is_dir():
            return False
        # Compare actual ancestors to cover symlinks and case-insensitive filesystems.
        identities = {(info.st_dev, info.st_ino)
                      for info in (path.stat() for path in (physical, *physical.parents))}
        for path in protected:
            info = path.stat()
            if (info.st_dev, info.st_ino) in identities or any(physical.samefile(parent) for parent in path.parents):
                return False
        # A Git file, symlink or external common directory can redirect supervisor writes.
        gitdir = physical / ".git"
        if gitdir.is_symlink() or (gitdir.exists() and not gitdir.is_dir()):
            return False
        metadata = gitdir if gitdir.is_dir() else physical
        common = metadata / "commondir"
        entries = ("HEAD", "objects", "refs", "config", "logs", "worktrees", "packed-refs")
        return ((metadata / "HEAD").is_file() and (metadata / "objects").is_dir() and (metadata / "refs").is_dir()
                and not (common.exists() or common.is_symlink() or any((metadata / name).is_symlink() for name in entries)))
    except (OSError, RuntimeError):
        return False


@dataclass(frozen=True)
class GuardedConfig:
    startup_binding: str
    raw: bytes = field(repr=False)
    loaded_sha256: str
    signed: bytes = field(repr=False)
    previous_sha256: str | None = None

    @classmethod
    def start(cls, binding: dict, raw: bytes, *, accepted: config_reload_admission.AcceptedReload | None = None
              ) -> GuardedConfig:
        loaded = launch_guard.digest(raw)
        if accepted is None and loaded != binding["config_sha256"]:
            raise launch_guard.GuardRefused("verified-config-mismatch")
        signed = raw if accepted is None else accepted.signed
        previous = None if accepted is None else launch_guard.digest(accepted.previous)
        return cls(json.dumps(binding, sort_keys=True), raw, loaded, signed, previous)

    def verify_delta(self, from_sha256: str, to_sha256: str) -> None:
        binding = json.loads(self.startup_binding)
        launch_guard.verify_dispatch_admission(Path(binding["release"]), binding)
        launch_guard.verify_config_reload_admission(binding[launch_guard.DISPATCH_PLAN_SHA256], from_sha256, to_sha256)

    def accept(self, to_sha256: str) -> None:
        binding = json.loads(self.startup_binding)
        accepted = config_reload_admission.AcceptedReload(self.signed, self.raw)
        launch_guard.publish_marker(Path(binding["state"]),
                                    accepted.receipt(binding[launch_guard.DISPATCH_PLAN_SHA256], to_sha256),
                                    filename=config_reload_admission.ACCEPTED_RELOAD)

    def publish_headless_marker(self) -> None:
        if self.previous_sha256 is None:
            return
        binding = json.loads(self.startup_binding)
        proof = headless_enrollment.VERIFIED_CONFIG
        if proof not in binding:
            return
        state = Path(binding["state"])
        current = json.loads((state / launch_guard.MARKER).read_bytes())
        if proof not in current or {**current, proof: binding[proof]} != binding:
            raise ValueError("startup binding changed")
        if current[proof] != self.loaded_sha256:
            launch_guard.publish_marker(state, launch_guard.activation_marker(binding, self.loaded_sha256))

    def changed_profiles(self, cfg) -> set[str]:
        binding = json.loads(self.startup_binding)
        settings = cfg.lane_write_boundary
        release, config_path = Path(binding["release"]), Path(binding["config"])
        profiles = settings.profile_digests(release, config_path, cfg.state_dir, cfg.pool_root,
                                            pool_owners=(agent.name for agent in cfg.agents))
        return {key for key, value in profiles.items() if binding.get(key) != value}

    def unsafe_repos(self, previous: bytes, candidate) -> set[str]:
        binding = json.loads(self.startup_binding)
        settings = candidate.lane_write_boundary
        protected = (Path(binding["release"]), Path(binding["config"]), candidate.state_dir,
                     settings.provenance_socket.parent, *settings.protected_paths,
                     *(target for _, target in settings.workspace_pool_aliases))
        result = set()
        source = tomllib.loads(previous.decode())
        by_agent = {item["name"]: item for item in source.get("agents", [])}
        groups = [("host_repositories", source.get("repositories", []), candidate.host_repositories)]
        groups.extend((f"agents.{agent.name}.repos", by_agent[agent.name].get("repos", []), agent.repos)
                      for agent in candidate.agents)
        for path, old, new in groups:
            existing = {repo["name"] for repo in old}
            by_name = {repo.name: repo for repo in new}
            for repo in new:
                if repo.name in existing:
                    continue
                if not _safe_clone(repo.base, protected):
                    result.add(f"{path}.{repo.name}.base")
                if repo.pool_alias_of and not _safe_clone(by_name[repo.pool_alias_of].base, protected):
                    result.add(f"{path}.{repo.name}.pool_alias_of")
        return result

    def readback(self, cfg, marker: dict) -> str:
        binding = json.loads(self.startup_binding)
        if marker != launch_guard.activation_marker(binding, self.loaded_sha256):
            raise ValueError("startup binding changed")
        config_path = Path(cfg.config_path)
        if (str(config_path.resolve(strict=True)) != binding["config"]
                or launch_guard.configured_state(config_path) != (cfg.state_dir.resolve(), self.loaded_sha256)
                or self.changed_profiles(cfg)):
            raise ValueError("loaded config or effective policy changed")
        if self.previous_sha256 is not None:
            self.verify_delta(self.previous_sha256, self.loaded_sha256)
        else:
            launch_guard.verify_dispatch_admission(Path(binding["release"]), binding.copy())
        return self.loaded_sha256
