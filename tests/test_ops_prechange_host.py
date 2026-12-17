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
from test_ops_prechange import Repository, OWNER, PROJECT, STATUS, card, statuses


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
        reviewer = self.fixture.AGENT
        self.workspace = self.data["binding"]["resource_owner_workspace_id"]
        self.source = dict(card(), id=self.fixture.TASK, workspace_id=self.workspace, human_gate=True)
        self.data["tasks/" + self.fixture.TASK] = self.source
        self.data.update({"agents/me": dict(id=reviewer, name=self.fixture.LANE,
                          workspace_id=self.workspace, computed_status="active"),
                          "projects/" + PROJECT: {"id": PROJECT, "workspace_id": self.workspace},
                          "projects/" + PROJECT + "/statuses": statuses()})
        self.state = self.host / "runner"
        self.state.mkdir()
        self.ledger = review.Ledger(self.state / "ops-prechange.sqlite3")
        self.addCleanup(self.ledger.close)
        unit = dict(self.unit(), source=review.source(self.source, statuses()))
        selected = dict(lane=self.fixture.LANE, agent_id=reviewer, family="claude",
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
            + textwrap.indent('''
def owner_http(req, timeout=None):
    assert req.get_header('X-agent-key') == 'synthetic-owner-key'
    scope = fixture['ops_prechange']
    workspace = fixture['binding']['resource_owner_workspace_id']
    binding = fixture['binding']['binding_ref']
    path = urlsplit(req.full_url)
    if path.path == '/api/v1/agents/me':
        value = dict(id=scope['owner'], workspace_id=workspace, computed_status='active')
        return Response(json.dumps(value).encode())
    if req.get_method() == 'GET':
        return external_http(req, timeout=timeout)
    assert req.get_method() == 'POST'
    assert path.path == f'/api/v1/workspaces/{workspace}/runtime/bindings/{binding}/ops-prechange-assignments'
    assert parse_qs(path.query) == {'resource_owner_workspace_id': [workspace]}
    reviewer = fixture['binding']['binding']['binding']['agent_id']
    body = json.loads(req.data)
    assert body == dict(task_id=scope['task'], profile_id=scope['profile'],
                        request_id=scope['request'], reviewer_id=reviewer)
    Path(scope['permit_path']).write_text(json.dumps(body))
    value = dict(body, owner_id=scope['owner'], generation=scope['generation'],
                 expires_at=(datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat())
    return Response(json.dumps(value).encode())
''', "    ")
        )
        # mock: external boundary — reuse the installed gate's HTTP fixture via sitecustomize.py
        # so both the parent execute() call and the real gate subprocess use the isolated fixture.
        # The real gate, router, account catalog and both SQLite ledgers execute.
        boot = '''
import json, os
from pathlib import Path
from types import SimpleNamespace
from mesh_runner import ops_prechange_gate as admission
from mesh_runner.ops_prechange import Ledger, authorize_server_capacity
from mesh_runner.mesh import MeshClient
p=json.loads(Path(os.environ['NATIVE_FIXTURE']).read_text())
agent=SimpleNamespace(name=p['lane'], key='synthetic-key', paused=False,
                      start_gate_command=p['command'], turn_end_command=p['command'])
cfg=SimpleNamespace(state_dir=Path(p['state']), agents=[agent], mesh_url='https://mesh.invalid',
                    mesh_basic_auth=None, extension_token='')
ledger=Ledger(cfg.state_dir/'ops-prechange.sqlite3')
try:
    if p['phase'] == 'permit':
        from sitecustomize import owner_http
        owner = MeshClient(cfg.mesh_url, 'synthetic-owner-key', opener=owner_http)
        authorize_server_capacity(ledger, ledger.get(p['request']), owner)
    else:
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

    def enable_server_capacity(self):
        self.config["runtime_capacity_backend"] = "server"
        self.data["binding"]["ops_prechange_reservation_v1"] = True
        lease = self.ledger.native(self.row["id"])["lease_id"]
        http_journal = self.host / "server-http.json"
        permit_journal = self.host / "permit-http.json"
        self.data["ops_prechange"] = dict(path=str(http_journal), task=self.source["id"],
                                         profile=self.fixture.PROFILE, request=lease, owner=OWNER,
                                         generation=self.fixture.OPS_GENERATION, permit_path=str(permit_journal))
        return lease, http_journal, permit_journal

    def require_phase(self, phase):
        result = self.gate(phase)
        self.assertEqual(result.returncode, 0, (phase, (result.stdout + result.stderr)[-3000:]))

    def test_server_capacity_runs_full_cycle_with_owner_permit(self):
        lease, http_journal, permit_journal = self.enable_server_capacity()
        request_id = self.row["id"]
        source_before = copy.deepcopy(self.source)
        self.require_phase("reserve")
        native = self.ledger.native(request_id)
        self.assertEqual(native["phase"], "reserve-done")
        self.assertEqual(native["gate"]["RES_BACKEND"], "server")
        self.assertIsNone(native["pid"])
        self.assertFalse(http_journal.exists())
        for phase in ("permit", "admit", "renew", "end"):
            self.require_phase(phase)
        native = self.ledger.native(request_id)
        self.assertEqual(native["phase"], "end-done")
        self.assertTrue(native["released"])
        self.assertEqual(native["gate"]["RES_GENERATION"], str(self.fixture.OPS_GENERATION))
        self.assertEqual(native["gate"]["RES_OPS_PRECHANGE_RENEWED"], "1")
        self.assertEqual(native["gate"]["RELEASE_CONFIRMED"], "1")
        self.assertEqual(json.loads(permit_journal.read_text()),
                         dict(task_id=self.source["id"], profile_id=self.fixture.PROFILE,
                              request_id=lease, reviewer_id=self.fixture.AGENT))
        remote = json.loads(http_journal.read_text())
        self.assertEqual([op for op, _ in remote["calls"] if op != "get"],
                         ["acquire", "consume", "renew", "release"])
        self.assertEqual(remote["row"]["state"], "released")
        self.assertEqual(self.source, source_before)

    def test_server_gate_requires_owner_permit_in_addition_to_native_session(self):
        lease, http_journal, permit_journal = self.enable_server_capacity()
        setup = (self.host, self.config, self.data)
        native_env = {"MESH_RUNNER_MODE": "ops-prechange", "MESH_RUNNER_ATTEMPT": lease,
                      "MESH_RUNNER_AGENT_ID": self.fixture.AGENT,
                      "MESH_RUNNER_CHECKOUT_SESSION": lease,
                      "MESH_RUNNER_CHECKOUT_REQUEST": "", "MESH_RUNNER_CHECKOUT_GENERATION": ""}
        reserved = self.fixture.dispatch(setup, extra=native_env)
        self.assertEqual(reserved.returncode, 0, reserved.stdout + reserved.stderr)
        pointer = self.fixture.fields(reserved)
        self.assertEqual(pointer["RES_BACKEND"], "server")
        self.assertEqual(pointer["RES_OPS_PRECHANGE_BINDING"], self.fixture.LANE)
        admitted = self.fixture.dispatch(setup, phase="admit", keys=pointer, extra=native_env)
        self.assertNotEqual(admitted.returncode, 0, admitted.stdout + admitted.stderr)
        self.assertNotIn("RES_CONSUMED", self.fixture.fields(admitted))
        self.assertFalse(http_journal.exists())
        self.assertFalse(permit_journal.exists())
        with sqlite3.connect(self.host / "leases/server-reservations.sqlite") as db:
            self.assertEqual(db.execute("SELECT state,server_id FROM reservations").fetchall(),
                             [("intent", None)])

    def test_server_lease_loss_and_unconfirmed_release_stay_uncertain(self):
        _, http_journal, _ = self.enable_server_capacity()
        rid = self.row["id"]
        for phase in ("reserve", "permit", "admit", "renew"):
            self.require_phase(phase)
        self.data["ops_prechange"]["fault"] = "lease-lost"
        self.assertNotEqual(self.gate("renew").returncode, 0)
        native = self.ledger.native(rid)
        self.assertEqual(native["phase"], "renew-uncertain")
        self.assertNotIn("RES_OPS_PRECHANGE_RENEWED", native["gate"])
        self.data["ops_prechange"]["fault"] = "release-lost"
        self.assertNotEqual(self.gate("end").returncode, 0)
        self.assertEqual(json.loads(http_journal.read_text())["row"]["state"], "released")
        native = self.ledger.native(rid)
        self.assertEqual(native["phase"], "end-uncertain")
        self.assertFalse(native["released"])
        self.assertNotIn("RELEASE_CONFIRMED", native["gate"])
        del self.data["ops_prechange"]["fault"]
        self.require_phase("end")
        self.assertTrue(self.ledger.native(rid)["released"])
