#!/usr/bin/env python3
"""Read a real Mesh test edge through the installed runner's wait consumer.

Opt-in integration companion to test_named_artifact_human_gate. Provision two
unassigned cards titled 'TEST named-artifact-wait ...' and an artifact_published
edge with a nonempty criterion using Mesh. Check --expected waiting after bare
evidence, a mismatched evidence_criterion, and exact evidence without attest.
Check --expected ready after exact evidence_criterion + evidence_url + attest.
No checkout, turn command, task write or harness process is used by this probe.

Set PYTHONPATH to the installed package's src directory to check that consumer.
"""
import argparse
import json
import tempfile
from pathlib import Path

from mesh_runner.config import AgentConfig, RunnerConfig, read_secret
from mesh_runner import runner as runner_module
from mesh_runner.mesh import MeshClient
from mesh_runner.runner import AgentRunner
from mesh_runner.store import Store, iso


class ReadOnlyMesh(MeshClient):
    def request(self, method, path, *args, **kwargs):
        if method != "GET":
            raise RuntimeError("The integration probe permits only Mesh GET requests")
        return super().request(method, path, *args, **kwargs)


def check(mesh, source_id, target_id, criterion, expected):
    source, target = mesh.task(source_id), mesh.task(target_id)
    source, target = source.get("task", source), target.get("task", target)
    for card in (source, target):
        if not card.get("title", "").startswith("TEST named-artifact-wait "):
            raise ValueError("Only explicitly named test fixture cards may be probed")
        if card.get("status_category") in ("done", "cancelled") or card.get("status") in ("done", "cancelled"):
            raise ValueError("Fixture cards must remain open during evidence checks")
    edges = mesh.dependencies(source_id)["outgoing"]
    matches = [e for e in edges if e.get("depends_on_task_id") == target_id
               and e.get("dependency_type") == "blocks"
               and e.get("condition") == "artifact_published" and e.get("criterion") == criterion]
    if not criterion.strip() or len(matches) != 1:
        raise ValueError("Expected exactly one real named artifact edge")
    edge = matches[0]
    with tempfile.TemporaryDirectory(prefix="named-artifact-wait-") as tmp:
        root = Path(tmp)
        agent = AgentConfig(name="integration-fixture", key="", harness="claude",
                            profile_dir=root, repos=[])
        cfg = RunnerConfig(mesh_url=mesh.base.removesuffix("/api/v1"), state_dir=root,
                           agents=[agent], mesh_effects=False)
        store = Store(root / "probe.sqlite")
        try:
            runner = AgentRunner(cfg, agent, store, mesh=mesh)
            attempt = store.create(agent.name, source_id, agent.harness)
            runner.life.to_running(attempt)
            runner.life.to_waiting(attempt, wait={"kind": "card", "target": target_id[:8],
                "card_condition": "artifact_published", "card_criterion": criterion,
                "observe_edge": edge["id"], "since": iso(), "started": iso()})
            attempt = store.get(attempt.id)
            runner._wake_satisfied_card_edge(attempt, source)
            result = store.get(attempt.id)
            print(json.dumps({"handler": runner_module.__file__,
                "source": source_id, "target": target_id, "edge": edge["id"],
                "criterion": criterion, "condition_satisfied": edge["condition_satisfied"],
                "state": result.state, "expected": expected}))
            assert result.state == expected, result.wake_text
            assert edge["condition_satisfied"] is (expected == "ready")
            if expected == "ready":
                assert "artifact_published" in result.wake_text
        finally:
            store.db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mesh-url", required=True)
    parser.add_argument("--key-file", required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--criterion", required=True)
    parser.add_argument("--expected", choices=("waiting", "ready"), required=True)
    args = parser.parse_args()
    key = read_secret(args.key_file, None, "integration fixture agent")
    check(ReadOnlyMesh(args.mesh_url, key), args.source, args.target, args.criterion, args.expected)


if __name__ == "__main__":
    main()
