"""Regression guard for import-graph SCC separation in ``mesh_runner``."""
from __future__ import annotations

import ast
from collections import defaultdict
from pathlib import Path
import unittest


SRC_ROOT = Path(__file__).resolve().parents[1] / "src" / "mesh_runner"

BROKEN_RT_SCC2 = frozenset({
    "mesh_runner.access_recovery",
    "mesh_runner.answer_desk",
    "mesh_runner.attempt_lifecycle",
    "mesh_runner.auth_recovery",
    "mesh_runner.chat_host",
    "mesh_runner.chat_lane",
    "mesh_runner.chat_machine",
    "mesh_runner.config_reload",
    "mesh_runner.effects",
    "mesh_runner.gate_coordinator",
    "mesh_runner.mention_replay",
    "mesh_runner.merge_coordinator",
    "mesh_runner.review_coordinator",
    "mesh_runner.runner",
    "mesh_runner.runner_status",
    "mesh_runner.service_process",
    "mesh_runner.services",
    "mesh_runner.start_gate",
    "mesh_runner.task_env_hold",
    "mesh_runner.wake_dispatcher",
    "mesh_runner.workspace_coordinator",
})

BROKEN_RT_SCC4 = frozenset({
    "mesh_runner.adapters.base",
    "mesh_runner.lane_write_policy",
    "mesh_runner.rendezvous",
})

EXTRACTED_LEAF_MODULES = frozenset({
    "mesh_runner.adapters.interactive_dialect",
    "mesh_runner.adapters.metadata",
    "mesh_runner.adapters.registry",
    "mesh_runner.marks",
    "mesh_runner.platform_boundary",
    "mesh_runner.proc_stamp",
    "mesh_runner.runner_env",
    "mesh_runner.service_supervisor",
})

COORDINATOR_MODULES = frozenset({
    "mesh_runner.attempt_lifecycle",
    "mesh_runner.gate_coordinator",
    "mesh_runner.merge_coordinator",
    "mesh_runner.review_coordinator",
    "mesh_runner.wake_dispatcher",
    "mesh_runner.workspace_coordinator",
})


def _runtime_import_graph() -> tuple[list[str], dict[str, set[str]]]:
    files = sorted(SRC_ROOT.glob("**/*.py"))
    nodes: list[str] = []
    file_to_mod: dict[Path, tuple[str, list[str]]] = {}
    for path in files:
        rel = str(path.relative_to(SRC_ROOT))[:-3].replace("/", ".")
        if rel.endswith(".__init__"):
            rel = rel[:-9]
        mod_name = f"mesh_runner.{rel}" if rel else "mesh_runner"
        pkg_parts = (rel.split(".") if rel else []) if path.name == "__init__.py" else (rel.split(".")[:-1] if "." in rel else [])
        nodes.append(mod_name)
        file_to_mod[path] = (mod_name, pkg_parts)

    node_set = set(nodes)
    edges: dict[str, set[str]] = defaultdict(set)
    for path, (mod_name, pkg_parts) in file_to_mod.items():
        tree = ast.parse(path.read_text(encoding="utf-8"))

        def walk(node: ast.AST) -> None:
            if isinstance(node, ast.If) and isinstance(node.test, ast.Name) and node.test.id == "TYPE_CHECKING":
                return
            if isinstance(node, ast.ImportFrom):
                base = ""
                if node.level > 0:
                    up = node.level - 1
                    base_parts = pkg_parts[: len(pkg_parts) - up] if up <= len(pkg_parts) else []
                    if node.module:
                        base_parts = base_parts + node.module.split(".")
                    base = "mesh_runner" + ("." + ".".join(base_parts) if base_parts else "")
                elif node.module:
                    base = node.module
                if base in node_set:
                    edges[mod_name].add(base)
                for alias in node.names:
                    cand = f"{base}.{alias.name}" if base else alias.name
                    if cand in node_set:
                        edges[mod_name].add(cand)
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name in node_set:
                        edges[mod_name].add(alias.name)
            for child in ast.iter_child_nodes(node):
                walk(child)

        walk(tree)
    return sorted(nodes), edges


def _tarjan_sccs(nodes: list[str], edges: dict[str, set[str]]) -> list[set[str]]:
    idx = 0
    stack: list[str] = []
    on_stack: set[str] = set()
    index: dict[str, int] = {}
    low: dict[str, int] = {}
    sccs: list[set[str]] = []

    def strongconnect(v: str) -> None:
        nonlocal idx
        index[v] = low[v] = idx
        idx += 1
        stack.append(v)
        on_stack.add(v)
        for w in sorted(edges.get(v, ())):
            if w not in index:
                strongconnect(w)
                low[v] = min(low[v], low[w])
            elif w in on_stack:
                low[v] = min(low[v], index[w])
        if low[v] == index[v]:
            comp: set[str] = set()
            while True:
                w = stack.pop()
                on_stack.remove(w)
                comp.add(w)
                if w == v:
                    break
            if len(comp) > 1 or v in edges.get(v, ()):
                sccs.append(comp)

    for node in nodes:
        if node not in index:
            strongconnect(node)
    return sccs


class ImportGraphRegression(unittest.TestCase):
    def test_broken_sccs_and_extracted_leaf_modules_have_no_cycles(self):
        nodes, edges = _runtime_import_graph()
        sccs = _tarjan_sccs(nodes, edges)
        scc_members = {mod for comp in sccs for mod in comp}
        protected = BROKEN_RT_SCC2 | BROKEN_RT_SCC4 | EXTRACTED_LEAF_MODULES
        self.assertEqual(sorted(protected & scc_members), [])

    def test_coordinators_do_not_import_runner_or_each_other_at_runtime(self):
        _, edges = _runtime_import_graph()
        forbidden = COORDINATOR_MODULES | {"mesh_runner.runner"}
        for coord in sorted(COORDINATOR_MODULES):
            self.assertEqual(sorted(edges.get(coord, set()) & forbidden), [], coord)

    def test_runner_env_stays_free_of_runner_and_coordinators(self):
        _, edges = _runtime_import_graph()
        self.assertEqual(
            sorted(edges.get("mesh_runner.runner_env", set()) & (COORDINATOR_MODULES | {"mesh_runner.runner"})),
            [],
        )

    def test_adapter_registry_stays_free_of_runner_coordinators_and_config(self):
        _, edges = _runtime_import_graph()
        forbidden = COORDINATOR_MODULES | {"mesh_runner.runner", "mesh_runner.config", "mesh_runner.runner_env"}
        self.assertEqual(
            sorted(edges.get("mesh_runner.adapters.registry", set()) & forbidden),
            [],
        )


if __name__ == "__main__":
    unittest.main()
