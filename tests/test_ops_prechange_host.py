"""Optional host integration: real configured gate, account mapping and SQLite.

OPS_PRECHANGE_GATE_SCRIPTS points to the installed gate's source distribution.
Only its HTTP boundary and host configuration locations use isolated fixtures.
The provider CLI is not started and no live account reservation is touched.
"""
import copy
import importlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import textwrap
import unittest

from mesh_runner import ops_prechange as review
from test_ops_prechange import Repository, OWNER, REVIEWER, PROJECT, STATUS, card, statuses


@unittest.skipUnless(os.environ.get("OPS_PRECHANGE_GATE_SCRIPTS"), "installed gate source not supplied")
class ConfiguredGateIntegration(Repository):
    def setUp(self):
        super().setUp()
        self.scripts = Path(os.environ["OPS_PRECHANGE_GATE_SCRIPTS"]).resolve()
        sys.path[:0] = [str(self.scripts), str(self.scripts / "tests")]
        import pytest
        self.locations = pytest.MonkeyPatch()
        self.addCleanup(self.locations.undo)
        self.fixture = importlib.import_module("test_mesh_runner_gate_account_capacity")
        self.host = self.root / "host"
        self.host.mkdir()
        self.host, self.config, self.data = self.fixture.setup.__wrapped__(self.host, self.locations)
        self.fixture.available(self.data)
        self.workspace = self.data["binding"]["resource_owner_workspace_id"]
        self.source = dict(card(), id=self.fixture.TASK, workspace_id=self.workspace, human_gate=True)
        self.data["tasks/" + self.fixture.TASK] = self.source
        self.data.update({"agents/me": dict(id=REVIEWER, name=self.fixture.LANE,
                          workspace_id=self.workspace, computed_status="active"),
                          "projects/" + PROJECT: {"id": PROJECT, "workspace_id": self.workspace},
                          "projects/" + PROJECT + "/statuses": statuses()})
        self.state = self.host / "runner"
        self.state.mkdir()
        self.ledger = review.Ledger(self.state / "ops-prechange.sqlite3")
        self.addCleanup(self.ledger.close)
        unit = dict(self.unit(), source=review.source(self.source, statuses()))
        selected = dict(lane=self.fixture.LANE, agent_id=REVIEWER, family="claude",
                        profile_id=self.fixture.PROFILE, author_family="codex", reason="cross-family")
        self.row = self.ledger.assign(unit, selected)
        self.ledger.claim(self.row["id"])

    def gate(self, phase):
        config = self.host / "config.json"
        config.write_text(json.dumps(self.config))
        fixture = self.host / "http.json"
        fixture.write_text(json.dumps(self.data))
        command = [sys.executable, str(self.scripts / "mesh-runner-gate.py")]
        params = dict(state=str(self.state), lane=self.fixture.LANE, command=command,
                      request=self.row["id"], phase=phase)
        spec = self.host / "native.json"
        spec.write_text(json.dumps(params))
        boot_dir = self.host / "boot_py"
        boot_dir.mkdir(exist_ok=True)
        (boot_dir / "sitecustomize.py").write_text(
            "import os\nif os.environ.get('HTTP_FIXTURE'):\n"
            + textwrap.indent(self.fixture.BOOT.rsplit("runpy.run_path(", 1)[0], "    ")
        )
        # mock: external boundary — reuse the installed gate's HTTP fixture via sitecustomize.py
        # so both the parent execute() call and the real gate subprocess use the isolated fixture.
        # The real gate, router, account catalog and both SQLite ledgers execute.
        boot = '''
import json, os
from pathlib import Path
from types import SimpleNamespace
from mesh_runner import ops_prechange_gate as admission
from mesh_runner.ops_prechange import Ledger
p=json.loads(Path(os.environ['NATIVE_FIXTURE']).read_text())
agent=SimpleNamespace(name=p['lane'], key='synthetic-key', paused=False,
                      start_gate_command=p['command'], turn_end_command=p['command'])
cfg=SimpleNamespace(state_dir=Path(p['state']), agents=[agent], mesh_url='https://mesh.invalid',
                    mesh_basic_auth=None, extension_token='')
ledger=Ledger(cfg.state_dir/'ops-prechange.sqlite3')
try:
    admission.execute(cfg, ledger, p['request'], p['phase'])
finally:
    ledger.close()
'''
        env = dict(PATH=os.environ.get("PATH", ""), HOME=str(self.host),
                   PYTHONPATH=os.pathsep.join([str(boot_dir), str(Path(__file__).resolve().parents[1] / "src")]),
                   FIDDLER_CONFIG=str(config), FIDDLER_STATE_DIR=str(self.host / ".fiddler"),
                   RUNTIME_ROUTE_HOME=str(self.host / "catalog"),
                   MESH_LEASE_STATE_DIR=str(self.host / "leases"),
                   GATE_SCRIPT=str(self.scripts / "mesh-runner-gate.py"), HTTP_FIXTURE=str(fixture),
                   NATIVE_FIXTURE=str(spec))
        return subprocess.run([sys.executable, "-c", boot], env=env, stdin=subprocess.DEVNULL,
                              capture_output=True, text=True, timeout=30)

    def test_native_capacity_preserves_human_gate_owner_and_checkout(self):
        before = copy.deepcopy(self.source)
        control = self.fixture.dispatch((self.host, self.config, self.data))
        self.assertNotEqual(control.returncode, 0)
        self.assertIn("waits for a human decision", control.stdout)
        result = self.gate("reserve")
        self.assertEqual(result.returncode, 0, (result.stdout + result.stderr)[-3000:])
        result = self.gate("admit")
        self.assertEqual(result.returncode, 0, (result.stdout + result.stderr)[-3000:])
        native = self.ledger.native(self.row["id"])
        with sqlite3.connect(self.host / "leases/reservations.sqlite") as db:
            self.assertEqual(db.execute("SELECT state,writer_generation FROM reservations").fetchall(),
                             [("consumed", native["lease_id"])])
        result = self.gate("end")
        self.assertEqual(result.returncode, 0, (result.stdout + result.stderr)[-3000:])
        self.assertTrue(self.ledger.native(self.row["id"])["released"])
        self.assertEqual(self.source, before)
        self.assertTrue(self.source["human_gate"])
        self.assertEqual(self.source["assignee_id"], OWNER)
        self.assertEqual(self.source["status_id"], STATUS)
