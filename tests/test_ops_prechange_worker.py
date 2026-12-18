"""Native CLI and HTTP boundary tests, using real adapters, Git and SQLite."""
from concurrent.futures import ThreadPoolExecutor
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import tomllib
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from uuid import uuid4

from mesh_runner import ops_prechange as review
from mesh_runner import ops_prechange_worker as worker
from mesh_runner.adapters.base import Launch
from mesh_runner.adapters.claude import ClaudeAdapter
from mesh_runner.adapters.codex import CodexAdapter
from mesh_runner.config import load
from mesh_runner.store import Store
import test_ops_prechange as fixtures
from test_ops_prechange import HTTPRepository, Repository, REVIEWER, SESSION, assignment


class HostAdmissionTests(Repository):
    def setUp(self):
        super().setUp()
        self.cfg = SimpleNamespace(state_dir=self.root, memory_hold_free_pct=10,
                                   memory_hold_swap_mb=100, load_hold_per_cpu=4,
                                   load_release_per_cpu=2, lane_write_boundary=None)
        self.agent = SimpleNamespace(name="review-lane", max_parallel=1)
        self.ledger = review.Ledger(self.root / "ops-prechange.sqlite3")
        self.addCleanup(self.ledger.close)
        selected = dict(assignment(), lane=self.agent.name)
        self.row = self.ledger.assign(self.unit(), selected)
        self.store = Store(self.root / "runner.sqlite")
        self.addCleanup(self.store.close)
        self.status = {"unix": time.time(), "agents": [{"agent": self.agent.name, "cap": 1}]}

    def admit(self, memory=(80, 1000), load=(1, 4)):
        (self.root / "status.json").write_text(json.dumps(self.status))
        # mock: external OS measurements; SQLite and status admission remain real.
        with patch.object(worker.hostmem, "read_host", return_value=memory), \
                patch.object(worker.hostmem, "read_load", return_value=load):
            worker.host_admission(self.cfg, self.agent, self.ledger, self.row)

    def test_holds_and_ordinary_unknown_count_prevent_a_launch_without_registry_writes(self):
        self.admit()
        with self.assertRaisesRegex(review.Refused, "memory-held"):
            self.admit(memory=(1, 10))
        with self.assertRaisesRegex(review.Refused, "load-held"):
            self.admit(load=(100, 4))
        self.status["agents"][0]["memory_hold"] = "settling"
        with self.assertRaisesRegex(review.Refused, "host-held"):
            self.admit()
        del self.status["agents"][0]["memory_hold"]
        attempt = self.store.create(self.agent.name, fixtures.TASK, "claude")
        self.store.db.execute("UPDATE attempts SET state='unknown' WHERE id=?", (attempt.id,))
        self.store.db.commit()
        before = self.store.db.execute("SELECT * FROM attempts").fetchall()
        with self.assertRaisesRegex(review.Refused, "capacity-held"):
            self.admit()
        self.assertEqual(self.store.db.execute("SELECT * FROM attempts").fetchall(), before)

    def test_stale_status_and_an_unsettled_native_lease_refuse_and_lane_lock_is_exclusive(self):
        self.status["unix"] -= 121
        with self.assertRaisesRegex(review.Refused, "status-stale"):
            self.admit()
        self.status["unix"] = time.time()
        unit = dict(self.unit(), source=dict(self.row["source"], id=SESSION))
        other = self.ledger.assign(unit, self.row["assignment"])
        self.ledger.claim(other["id"])
        self.ledger.gate_intent(other["id"], "reserve", "f" * 64)
        with self.assertRaisesRegex(review.Refused, "capacity-held"):
            self.admit()
        second = review.Ledger(self.ledger.path)
        self.addCleanup(second.close)
        with self.ledger.lane_lock(self.agent.name):
            with self.assertRaisesRegex(review.Refused, "worker-active"):
                with second.lane_lock(self.agent.name):
                    self.fail("second native start acquired the occupied lane")


class DeliveryTests(HTTPRepository):
    def interrupted_native(self, is_error=False, environment=None, heartbeat=False, *, assign=True,
                           server=False):
        family = "codex" if heartbeat else "claude"
        if heartbeat:
            selector = self.selector.read_text()
            self.selector.write_text(selector.replace("'codex'", "'claude'", 1)
                                     .replace("'family': 'claude'", "'family': 'codex'")
                                     .replace("claude/subscription", "codex/subscription"))
        self.ledger = review.Ledger(self.root / "ops-prechange.sqlite3")
        self.addCleanup(self.ledger.close)
        row = self.dispatch() if assign else None
        binary = self.root / "provider"
        binary.write_text(f"#!{sys.executable}\n" + '''
import json,sys,time
from pathlib import Path
sys.stdin.read()
counter=Path(__file__).with_suffix('.calls')
count=int(counter.read_text())+1 if counter.exists() else 1
counter.write_text(str(count))
''' + (f"sys.stdout.write({fixtures.ConfigRefusalRecoveryTests.STARTUP.decode()!r})\n" + '''
sys.stdout.flush()
renewed=Path(__file__).with_name('account-gate.renewed')
deadline=time.monotonic()+45
while not renewed.exists() and time.monotonic()<deadline:
    time.sleep(.05)
assert renewed.exists() and count==2
print(json.dumps(dict(type='item.completed', item=dict(type='agent_message',
    text='SHIP\\nRecovered native assessment.'))))
print(json.dumps(dict(type='turn.completed')))
''' if heartbeat else '''
sid=sys.argv[sys.argv.index('--session-id')+1]
''' + f"print(json.dumps(dict(type='result', subtype='success', is_error={is_error!r}, "
       "session_id=sid, result='SHIP\\nRecovered native assessment.')))\n"))
        binary.chmod(0o700)
        external = self.root / "account-gate.py"
        # mock: external boundary — configured account-gate process only.
        # The worker, bridge, HTTP client, adapters and SQLite journal execute unchanged.
        external.write_text(f"SERVER = {server!r}\nWORKSPACE = {fixtures.WORKSPACE!r}\n" + '''
import os
from pathlib import Path
class Gate:
    def __init__(self):
        self.key='fixture-reviewer-key'
        self.api=API
        self.tid=os.environ['MESH_RUNNER_TASK']
        self.name='reviewer'
    def writer(self):
        assert 'MESH_RUNNER_CHECKOUT_GENERATION' not in os.environ
        return {'session_id': os.environ['MESH_RUNNER_CHECKOUT_SESSION'], 'task_id': self.tid,
                'api_url': self.api, 'lane_id': self.name}
def main():
    writer=Gate().writer()
    assert writer['session_id']==os.environ['MESH_RUNNER_ATTEMPT']
    assert 'generation' not in writer
    phase=os.environ['MESH_RUNNER_PHASE']
    if phase=='reserve':
        backend='server' if SERVER else 'local'
        print('RES_ID='+writer['session_id']+'\\nRES_BACKEND='+backend+'\\nRES_PROFILE=FAMILY/subscription\\nACCOUNT_CAPACITY_READY=1')
        if SERVER:
            print('RES_OPS_PRECHANGE_BINDING=reviewer\\nRES_OPS_PRECHANGE_RESOURCE_WORKSPACE='+WORKSPACE)
    elif phase=='admit':
        if SERVER:
            assert os.environ['MESH_RUNNER_OPS_PRECHANGE_REQUEST']==writer['session_id']
            assert os.environ['MESH_RUNNER_OPS_PRECHANGE_GENERATION']=='5'
            print('RES_ADMITTED=1\\nRES_CONSUMED=1\\nRES_GENERATION=5')
        else:
            print('RES_CONSUMED=1\\nRES_GENERATION='+writer['session_id'])
    elif phase=='renew':
        counter=Path(__file__).with_suffix('.renews')
        count=int(counter.read_text())+1 if counter.exists() else 1
        counter.write_text(str(count))
        if count==1:
            return 75
        Path(__file__).with_suffix('.renewed').touch()
    elif phase=='end':
        counter=Path(__file__).with_suffix('.ends')
        count=int(counter.read_text())+1 if counter.exists() else 1
        counter.write_text(str(count))
        if FAMILY!='codex' and count==1:
            return 75
        print('RELEASE_CONFIRMED=1')
    return 0
if __name__=='__main__':
    raise SystemExit(main())
'''.replace('FAMILY/subscription', family + '/subscription')
                .replace('FAMILY', repr(family)).replace('API', repr(self.cfg.mesh_url)))
        key = self.root / "reviewer.key"
        key.write_text("fixture-reviewer-key")
        key.chmod(0o600)
        environment_config = ""
        if environment is not None:
            emitter = self.root / "environment-command.py"
            # mock: external boundary — configured environment producer, not worker parsing.
            emitter.write_text("import sys\nsys.stdout.write(" + repr(environment) + ")\n")
            environment_config = '\nenv_command=' + json.dumps([sys.executable, str(emitter)])
        config = self.root / "runner.toml"
        config.write_text('[runner]\nmesh_url=' + json.dumps(self.cfg.mesh_url)
            + '\nstate_dir=' + json.dumps(str(self.root))
            + '\nmemory_hold_free_pct=0\nmemory_hold_swap_mb=0\nload_hold_per_cpu=1000000\n'
            + f'[[agents]]\nname="reviewer"\nharness="{family}"\nmax_parallel=1\nkey_file='
            + json.dumps(str(key)) + '\nprofile_dir=' + json.dumps(str(self.root))
            + '\nbinary=' + json.dumps(str(binary)) + '\nstart_gate_command='
            + json.dumps([sys.executable, str(external)]) + '\nturn_end_command='
            + json.dumps([sys.executable, str(external)]) + environment_config + '\n[agents.env]\nHOME='
            + json.dumps(str(self.root)) + '\n')
        cfg = load(config)
        (self.root / "status.json").write_text(json.dumps({"unix": time.time(),
            "agents": [{"agent": "reviewer", "cap": 1}]}))
        store = Store(self.root / "runner.sqlite")
        self.addCleanup(store.close)
        return cfg, config, row

    def test_cli_explicit_base_diff_and_readback(self):
        base = self.merge_candidate()
        self.test_cli_blocked_retry_receipt_and_readback(base_commit=base)

    def test_cli_lead_retry_with_cross_task_digest(self):
        self.test_cli_blocked_retry_receipt_and_readback(base_commit=self.merge_candidate(), lead_retry=True)

    def test_cli_final_review_uses_server_reservation_and_existing_receipt_format(self):
        self.cli_final_review()

    def test_cli_interrupted_final_review_uses_a_fresh_server_reservation(self):
        self.cli_final_review(interrupted=True)

    def test_cli_final_recovery_issues_and_launches_once(self):
        self.cli_final_review(interrupted=True, recover=True)

    def test_cli_final_recovery_when_owner_is_project_lead(self):
        self.cli_final_review(interrupted=True, recover=True, owner_is_lead=True)

    def cli_final_review(self, read_only=None, *, interrupted=False, recover=False, owner_is_lead=False):
        base = self.merge_candidate()
        _, config, _ = self.interrupted_native(assign=False, server=True, heartbeat=interrupted)
        if interrupted:
            # mock: external Codex CLI, with a refusal on the first final launch only.
            (self.root / "provider").write_text(f"#!{sys.executable}\n" + '''
import json, sys, time
from pathlib import Path
sys.stdin.read()
counter = Path(__file__).with_suffix('.calls')
count = int(counter.read_text()) + 1 if counter.exists() else 1
counter.write_text(str(count))
''' + f"sys.stdout.write({fixtures.CODEX_STARTUP.decode()!r})\n" + '''
if count == 2 or (RECOVER and count == 3):
    sys.exit(1)
if RECOVER and count == 4:
    renewed = Path(__file__).with_name('account-gate.renewed')
    deadline = time.monotonic() + 45
    while not renewed.exists() and time.monotonic() < deadline:
        time.sleep(.05)
    assert renewed.exists()
print(json.dumps(dict(type='item.completed', item=dict(type='agent_message',
    text='SHIP\\nRecovered native assessment.'))))
print(json.dumps(dict(type='turn.completed')))
'''.replace("RECOVER", repr(recover)))
        owner_key = self.root / "owner.key"
        owner_key.write_text("fixture-owner-key")
        owner_key.chmod(0o600)
        leads = {fixtures.PROJECT: fixtures.OWNER if owner_is_lead else fixtures.LEAD}
        if recover:
            leads[str(uuid4())] = REVIEWER
        if owner_is_lead:
            leads[fixtures.EVIDENCE_PROJECT] = fixtures.LEAD
        lead_config = ", ".join(f'"{project}" = "{lead}"' for project, lead in leads.items())
        config.write_text(f'project_leads = {{ {lead_config} }}\n'
            + config.read_text().replace("[[agents]]", "reviewer_select_command="
            + json.dumps(self.cfg.reviewer_select_command) + "\n[[agents]]", 1)
            + '\n[[agents]]\nname="owner"\nharness="codex"\nkey_file=' + json.dumps(str(owner_key))
            + "\nprofile_dir=" + json.dumps(str(self.root)))
        (self.root / "account-gate.ends").write_text("1")
        stamps = (1, 2, 5, 6, 7) if interrupted else (1, 2, 5, 6)
        self.post_stamps = iter(f"2026-01-01T00:{minute:02}:00Z" for minute in stamps)
        cli = [sys.executable, "-m", "mesh_runner.cli", "ops-prechange"]
        auth = ["--config", str(config), "--agent", "owner"]
        pins = ["--task", fixtures.TASK, "--repository", str(self.repo), "--commit", self.commit,
                "--base-commit", base]
        for path, digest in self.files.items():
            pins.extend(("--file", f"{path}={digest}"))

        def call(action, *args, expected=0):
            proc = subprocess.run([*cli, action, *auth, *args], capture_output=True, text=True, timeout=60)
            self.assertEqual(proc.returncode, expected, proc.stdout + proc.stderr)
            return json.loads(proc.stdout)

        preliminary = call("dispatch", *pins, "--criteria", "Check existing evidence.")
        final_criteria = "Check the complete installation package."
        _, decision = self.approve_final(preliminary, final_criteria)
        final_args = [*pins, "--criteria", final_criteria]
        self.assertEqual(call("dispatch", *final_args, expected=3)["reason"], "subject-already-reviewed")
        primary_args = [*final_args, "--final-review-decision", f"comment:{decision['id']}"]
        if interrupted:
            self.assertEqual(call("dispatch", *primary_args, expected=3)["reason"], "native-review-failed")
            original = self.ledger.history(fixtures.TASK)[-1]
            original_receipt = call("receipt", "--request", original["id"])
            retry_args = [*final_args, "--retry-interrupted-native", original["id"]]
            if recover:
                self.assertEqual(call("dispatch", *retry_args, expected=3)["reason"], "native-review-failed")
                retry = self.ledger.history(fixtures.TASK)[-1]
                self.post_stamps = None
                self.check_final_recovery(call, cli, auth, pins, final_args, original_receipt,
                                          call("receipt", "--request", retry["id"]))
                return
            final = call("dispatch", *retry_args)
            self.assertEqual(final["unit"]["retry_of"], original["id"])
            self.assertEqual(final["unit"]["final_review"], original["unit"]["final_review"])
            self.assertEqual(call("dispatch", *retry_args), final)
            self.assertEqual(call("receipt", "--request", original["id"]), original_receipt)
        else:
            final = call("dispatch", *primary_args)
        self.assertNotEqual(final["id"], preliminary["id"])
        self.assertEqual(final["unit"]["final_review"]["preliminary_request_id"], preliminary["id"])
        permits = [row["native"]["lease_id"] for row in
                   ([preliminary, original_receipt, final] if interrupted else [preliminary, final])]
        self.assertEqual(len(set(permits)), len(permits))
        self.assertEqual([permit["request_id"] for permit in self.permits], permits)
        self.assertEqual(final["native"]["gate"]["RES_BACKEND"], "server")
        self.assertTrue(review.native_consumed(final["native"]))
        self.assertEqual(final["native"]["phase"], "end-done")
        self.assertEqual(self.comments[-2]["body"], review.assignment_body(final))
        self.assertEqual(self.comments[-1]["body"], review.result_body(final))
        self.assertEqual(self.comments[-1]["author_id"], REVIEWER)
        self.assertEqual(call("dispatch", *primary_args, expected=3)["reason"], "final-review-already-used")
        self.assertEqual(call("receipt", "--request", final["id"]), final)
        self.assertEqual((self.root / "provider.calls").read_text(), "3" if interrupted else "2")
        if read_only:
            self.assertEqual(read_only(config, final["id"], self.comments[-1]["body"]), final)

    def check_final_recovery(self, call, cli, auth, pins, final_args, original, retry):
        gate_task, canary_task = str(uuid4()), str(uuid4())
        self.extra_tasks = {task: dict(self.source, id=task) for task in (gate_task, canary_task)}
        self.extra_comments = {gate_task: [], canary_task: []}
        self.selector.write_text(self.selector.read_text().replace(
            repr(fixtures.TASK) + "]", f"sys.argv[4]]\nassert sys.argv[4] in {(fixtures.TASK, canary_task)!r}"))
        gate = self.root / "account-gate.py"
        old_gate = gate.read_text()
        gate.write_text(old_gate.replace("if count==1:\n            return 75\n        Path",
                                         "print('RES_OPS_PRECHANGE_RENEWED=1')\n        Path", 1))
        gate_sha = hashlib.sha256(gate.read_bytes()).hexdigest()
        shipped = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
        ship = dict(id=str(uuid4()), task_id=gate_task, author_id=REVIEWER, author_name="reviewer",
                    author_type="agent", created_at=shipped, updated_at=shipped,
                    body=f"Verify: SHIP @{self.commit}\n\nQualify ops-prechange Gate SHA256 {gate_sha}")
        self.extra_comments[gate_task].append(ship)
        canary = call("dispatch", *[canary_task if item == fixtures.TASK else item for item in pins],
                      "--criteria", "Qualify server renew and release.")
        canary_start = datetime.fromtimestamp(canary["created"], timezone.utc)

        def event(offset, expiry, state="consumed"):
            return dict(http_status=200, state=state,
                        observed_at=(canary_start + timedelta(seconds=offset)).isoformat(),
                        expires_at=(canary_start + timedelta(seconds=expiry)).isoformat())

        def readback(row, expires=None):
            server_id = str(uuid4())
            native = row["native"]
            payload = dict(reservation_id=server_id, task_id=row["source"]["id"], profile_id="codex/subscription",
                           workspace_id=fixtures.WORKSPACE, resource_owner_workspace_id=fixtures.WORKSPACE,
                           binding_ref="reviewer", checkout_request_id=native["lease_id"], checkout_generation=5,
                           ops_prechange_owner_id=fixtures.OWNER, agent_id=REVIEWER, state="released", fence=1,
                           consume_receipt=dict(receipt_id=str(uuid4())), release_receipt=dict(release_id=str(uuid4())),
                           expires_at=expires)
            path = f"/api/v1/workspaces/{fixtures.WORKSPACE}/runtime/bindings/reviewer/reservations/{server_id}"
            self.reservations[path] = payload
            return payload

        old_release = readback(original)
        retry_release = readback(retry)
        final_get = event(4, 3601, "released")
        live_release = readback(canary, final_get["expires_at"])
        receipt = dict(version=1, gate_commit=self.commit, gate_sha256=gate_sha, task_id=canary_task,
                       request_id=canary["id"], reservation_id=live_release["reservation_id"],
                       consume=event(1, 3600), renewals=[event(2, 3601)], final_get=final_get)
        artifact_id = str(uuid4())
        self.artifact = dict(id=artifact_id, task_id=gate_task, uploaded_by=fixtures.OWNER,
                             uploaded_by_type="agent", mime_type="application/json",
                             created_at=event(5, 0)["observed_at"])

        def upload():
            self.artifact_bytes = review.canonical(receipt).encode()
            checksum = hashlib.sha256(self.artifact_bytes).hexdigest()
            self.artifact.update(size_bytes=len(self.artifact_bytes), checksum_sha256=checksum)
            return checksum

        final = original["unit"]["final_review"]
        pins_data = original["unit"]["subject"]
        binding = dict(version=1, task_id=fixtures.TASK, owner_id=fixtures.OWNER,
                       original_request_id=original["id"], retry_request_id=retry["id"],
                       original_reservation_id=old_release["reservation_id"],
                       retry_reservation_id=retry_release["reservation_id"],
                       subject_sha256=final["subject_sha256"], final_criteria_sha256=final["final_criteria_sha256"],
                       preliminary_request_id=final["preliminary_request_id"],
                       preliminary_ship_comment_id=final["ship_comment_id"],
                       original_final_decision_comment_id=final["decision_comment_id"],
                       pins={k: pins_data[k] for k in ("commit", "base_commit", "diff_sha256", "files")},
                       gate=dict(task_id=gate_task, ship_comment_id=ship["id"], commit=self.commit, sha256=gate_sha),
                       canary=dict(artifact_id=artifact_id, sha256=upload()))

        def decide(payload, *, existing=None, request=None, responder=(fixtures.LEAD, "lead")):
            request_id = request or str(uuid4())
            if existing is None:
                question = self.comment("", fixtures.OWNER, "owner", 9, command="ask_agent",
                                        decision_request_id=request_id)
                answer = self.comment("", *responder, 10, command="answer_decision",
                                      answers=request_id)
                for row, offset in ((question, 6), (answer, 7)):
                    row["created_at"] = row["updated_at"] = event(offset, 0)["observed_at"]
            else:
                question, answer = existing
                request_id = answer["metadata"]["answers"]
                answer["author_id"], answer["author_name"] = responder
            raw = review.canonical(payload)
            question["body"] = (f"❔ **Question to {responder[1]}** · request `{request_id}`\n\n"
                                f"Recover ops-prechange FINAL {raw}")
            answer["body"] = f"💬 **Answer to question** `{request_id}`\n\nApprove ops-prechange FINAL recovery {raw}"
            return question, answer

        pair = decide(binding)
        question, answer = pair
        args = [*final_args, "--final-recovery-decision", f"comment:{answer['id']}"]

        def refused(reason, *dispatch_args):
            result = call("dispatch", *(dispatch_args or args), expected=3)
            self.assertEqual(result["reason"], reason)
            self.assertEqual(self.ledger.history(fixtures.TASK)[-2:], [
                {k: v for k, v in row.items() if k != "native"} for row in (original, retry)])
            self.assertEqual(len(self.permits), 4)
            self.assertEqual((self.root / "provider.calls").read_text(), "4")

        for key in ("subject_sha256", "final_criteria_sha256"):
            decide(dict(binding, **{key: "0" * 64}), existing=pair)
            refused("final-recovery-pins-mismatch")
        decide(dict(binding, pins=dict(binding["pins"], files={})), existing=pair)
        refused("final-recovery-pins-mismatch")
        for responder in ((fixtures.OWNER, "owner"), (REVIEWER, "reviewer"),
                          (fixtures.UNCONFIGURED_AGENT, "unconfigured"), (str(uuid4()), "unknown")):
            with self.subTest(responder=responder[1]):
                decide(binding, existing=pair, responder=responder)
                refused("final-recovery-decision-unverified")
        decide(binding, existing=pair)
        for row, key, wrong, reason in (
                (question, "author_id", REVIEWER, "final-recovery-decision-unverified"),
                (question, "body", question["body"] + " ", "final-recovery-decision-unverified"),
                (answer, "author_name", "owner", "final-recovery-decision-unverified"),
                (question, "updated_at", answer["created_at"], "final-recovery-edited-proof"),
                (answer, "updated_at", question["created_at"], "final-recovery-edited-proof"),
                (old_release, "state", "expired", "final-recovery-release-unverified"),
                (retry_release, "checkout_request_id", original["native"]["lease_id"], "final-recovery-release-unverified"),
                (self.artifact, "uploaded_by", REVIEWER, "final-recovery-canary-source-unverified"),
                (live_release, "expires_at", event(1, 3600)["expires_at"], "final-recovery-canary-release-unverified"),
        ):
            original_value = row[key]
            row[key] = wrong
            refused(reason)
            row[key] = original_value
        self.artifact_bytes = self.artifact_bytes.replace(b'"http_status":200', b'"http_status":201', 1)
        refused("evidence-integrity")
        receipt["renewals"][0]["expires_at"] = receipt["consume"]["expires_at"]
        decide(dict(binding, canary=dict(artifact_id=artifact_id, sha256=upload())), existing=pair)
        refused("final-recovery-canary-renewal-unverified")
        receipt["renewals"][0] = event(2, 3601)
        self.assertEqual(upload(), binding["canary"]["sha256"])
        decide(binding, existing=pair)
        installed = gate.read_text()
        gate.write_text(old_gate)
        refused("final-recovery-gate-changed")
        gate.write_text(installed)
        with self.ledger.worker_lock(original["id"]):
            refused("native-worker-active")
        other_subject, _, _ = review.subject(self.repo, self.commit, self.files)
        busy_unit = {k: v for k, v in original["unit"].items() if k != "final_review"}
        busy = self.ledger.assign(dict(busy_unit, subject=other_subject), original["assignment"])
        self.assertEqual(call("dispatch", *args, expected=3)["reason"], "source-request-already-active")
        self.ledger.fail(busy["id"], "fixture-refused")

        argv = [*cli, "dispatch", *auth, *args]
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: subprocess.run(argv, capture_output=True, text=True, timeout=30), range(2)))
        completed = [json.loads(result.stdout) for result in results if result.returncode == 0]
        self.assertTrue(completed, [result.stdout + result.stderr for result in results])
        recovered = completed[0]
        self.assertTrue(all(result == recovered for result in completed))
        for result in results:
            if result.returncode != 0:
                self.assertEqual(json.loads(result.stdout)["reason"], "native-worker-active")
        self.assertEqual(recovered["state"], "completed")
        self.assertEqual(recovered["unit"]["final_recovery"]["binding"], binding)
        self.assertEqual(recovered["unit"]["final_review"], final)
        self.assertEqual(recovered["native"]["gate_sha256"], gate_sha)
        self.assertEqual(recovered["native"]["gate"]["RES_BACKEND"], "server")
        self.assertTrue(recovered["native"]["released"])
        self.assertEqual(call("dispatch", *args), recovered)
        self.assertEqual(len(self.permits), 5)
        self.assertEqual(len({permit["request_id"] for permit in self.permits}), 5)
        self.assertEqual((self.root / "provider.calls").read_text(), "5")
        for row in (original, retry):
            self.assertEqual(call("receipt", "--request", row["id"]), row)
        _, second = decide(binding)
        self.assertEqual(call("dispatch", *final_args, "--final-recovery-decision",
                              f"comment:{second['id']}", expected=3)["reason"], "final-recovery-lineage-used")
        self.assertEqual(call("dispatch", *final_args, "--retry-interrupted-native",
                              recovered["id"], expected=3)["reason"], "final-recovery-cannot-retry")
        self.assertEqual(call("dispatch", *args, "--criteria", "Different criteria.",
                              expected=3)["reason"], "final-recovery-decision-used")
        copied_answer = dict(answer, id=str(uuid4()))
        self.comments.append(copied_answer)
        self.assertEqual(call("dispatch", *final_args, "--final-recovery-decision",
                              f"comment:{copied_answer['id']}", expected=3)["reason"], "final-recovery-decision-used")

    def test_cli_blocked_retry_receipt_and_readback(self, cli=None, read_only=None, *,
                                                    base_commit=None, lead_retry=False):
        _, config, _ = self.interrupted_native(assign=False)
        references = self.set_evidence()
        owner_key = self.root / "owner.key"
        owner_key.write_text("fixture-owner-key")
        owner_key.chmod(0o600)
        config.write_text(f'project_leads = {{ "{fixtures.PROJECT}" = "{fixtures.LEAD}" }}\n'
            + config.read_text().replace("[[agents]]", "reviewer_select_command="
            + json.dumps(self.cfg.reviewer_select_command) + "\n[[agents]]", 1)
            + '\n[[agents]]\nname="owner"\nharness="codex"\nkey_file=' + json.dumps(str(owner_key))
            + "\nprofile_dir=" + json.dumps(str(self.root)))
        (self.root / "account-gate.ends").write_text("1")
        binary = self.root / "provider"
        binary.write_text(f"#!{sys.executable}\nlead_retry = {lead_retry!r}\n" + """
import hashlib, json, sys
from pathlib import Path
count = Path(__file__).with_suffix('.calls')
count.write_text(str(int(count.read_text()) + 1 if count.exists() else 1))
payload = json.loads(sys.stdin.read().split('\\n', 1)[1])
assert payload['criteria'] == 'Check disabled behavior.'
assert payload['subject']['files'] == {
    name: hashlib.sha256(source.encode()).hexdigest() for name, source in payload['files'].items()
}
assert payload['subject']['diff_sha256'] == hashlib.sha256(payload['diff'].encode()).hexdigest()
if 'evidence' in payload:
    artifact, comment = payload['evidence']
    assert comment['author_name'] == 'original reviewer' and comment['content'] == 'Протокол'
    assert len(payload['evidence_sha256']) == 64
    if artifact.get('content_mode') == 'digest-only':
        assert 'content' not in artifact
        assert artifact['sha256'] == hashlib.sha256(b'\\xffarchive' * 400000).hexdigest()
        assert artifact['size_bytes'] == 3200000
        assert artifact['task_id'] == comment['task_id']
        verdict = 'SHIP'
    else:
        assert artifact['content'] == 'Фикстура\\n'
        verdict = 'BLOCKED' if lead_retry else 'SHIP'
else:
    verdict = 'BLOCKED'
sid = sys.argv[sys.argv.index('--session-id') + 1]
print(json.dumps(dict(type='result', subtype='success', is_error=False,
                     session_id=sid, result=verdict)))
""")
        cli = cli or [sys.executable, "-m", "mesh_runner.cli", "ops-prechange"]
        auth = ["--config", str(config), "--agent", "owner"]
        pins = ["--task", fixtures.TASK, "--repository", str(self.repo), "--commit", self.commit,
                "--criteria", "Check disabled behavior."]
        for path, digest in self.files.items():
            pins.extend(("--file", f"{path}={digest}"))

        def call(command, expected=0):
            proc = subprocess.run(command, capture_output=True, text=True, timeout=30)
            self.assertEqual(proc.returncode, expected, proc.stdout + proc.stderr)
            return json.loads(proc.stdout)

        if base_commit is not None:
            wrong_base = call([*cli, "dispatch", *auth, *pins, "--base-commit", "0" * 40], 3)
            self.assertEqual(wrong_base["reason"], "base-ancestor-commit-required")
            self.assertFalse((self.root / "provider.calls").exists())
            pins.extend(("--base-commit", base_commit))

        first = call([*cli, "dispatch", *auth, *pins])
        self.assertEqual(first["verdict"], "BLOCKED")
        self.assertNotIn("evidence_sha256", first["unit"])
        second = call([*cli, "dispatch", *auth, *pins,
                       "--evidence", references[0], "--evidence", references[1]])
        self.assertNotEqual(first["id"], second["id"])
        self.assertEqual(second["verdict"], "BLOCKED" if lead_retry else "SHIP")
        self.assertEqual(second["native"]["released"], 1)
        self.assertEqual(second["native"]["phase"], "end-done")
        self.assertEqual(call([*cli, "dispatch", *auth, *pins,
                               "--evidence", references[1], "--evidence", references[0]]), second)
        self.assertEqual(call([*cli, "dispatch", *auth, *pins, "--evidence", references[0]], 3)["reason"],
                         "subject-already-reviewed")
        if lead_retry:
            previous = second
            decision = self.approve_retry(previous)
            self.other_comments.append(dict(self.comments[0], task_id=fixtures.EVIDENCE_TASK))
            self.artifact_bytes = b"\xffarchive" * 400000
            checksum = hashlib.sha256(self.artifact_bytes).hexdigest()
            self.artifact.update(task_id=fixtures.EVIDENCE_TASK,
                                 size_bytes=len(self.artifact_bytes), checksum_sha256=checksum)
            dispatch = [*cli, "dispatch", *auth, *pins,
                        "--evidence", f"comment:{fixtures.EVIDENCE_TASK}:{fixtures.COMMENT}",
                        "--evidence-digest", f"{references[1]}={checksum}",
                        "--retry-blocked-decision", f"comment:{decision['id']}"]
            second = call(dispatch)
            self.assertEqual(second["verdict"], "SHIP")
            self.assertEqual(second["unit"]["blocked_retry"]["previous_request_id"], previous["id"])
            self.assertEqual(second["unit"]["subject"], previous["unit"]["subject"])
            self.assertEqual(call(dispatch, 3)["reason"], "blocked-retry-decision-used")
        self.assertEqual(call([*cli, "receipt", *auth, "--request", second["id"]]), second)
        if base_commit is not None:
            diff = self.git("diff", "--full-index", base_commit, self.commit, "--", *self.files)
            diff_sha = hashlib.sha256(diff.encode()).hexdigest()
            self.assertEqual(second["unit"]["subject"]["base_commit"], base_commit)
            self.assertEqual(second["unit"]["subject"]["diff_sha256"], diff_sha)
            self.assertIn(f"\nBase: {base_commit}; Diff SHA256: {diff_sha}\n", self.comments[-1]["body"])
        if read_only:
            legacy = read_only(config, second["id"], self.comments[-1]["body"])
            self.assertEqual(legacy, second)
        expected_reviews = 3 if lead_retry else 2
        self.assertEqual((self.root / "provider.calls").read_text(), str(expected_reviews))
        self.assertEqual(sum(c["body"].startswith("Verify:") for c in self.comments), expected_reviews)
        self.assertTrue(self.comments[-1]["body"].startswith(f"Verify: SHIP @{self.commit}\n"))
        self.assertFalse(any(method != "GET" and not path.endswith("/comments") for method, path in self.calls))

    def test_successful_end_retry_keeps_terminal_result_collectable_without_relaunch(self):
        cfg, config, row = self.interrupted_native(environment=
            "export HTTPS_PROXY='http://fixture.invalid'\nhttps_proxy='http://fixture.invalid'\n"
            "http_proxy=http://fixture.invalid\nno_proxy=localhost\n")
        with self.assertRaisesRegex(review.Refused, "account-gate-refused"):
            worker.run(cfg, config, self.ledger, row)
        native = self.ledger.native(row["id"])
        self.assertTrue(native["released"])
        self.assertFalse(worker.group_alive(native["pid"]))
        completed = worker.collect(cfg, config, self.ledger, row)
        self.assertEqual(completed["state"], "completed")
        self.assertEqual(completed["session_id"], native["lease_id"])
        self.assertEqual(worker.collect(cfg, config, self.ledger, completed), completed)
        self.assertEqual((self.root / "provider.calls").read_text(), "1")
        self.assertEqual((self.root / "account-gate.ends").read_text(), "2")
        self.assertEqual(sum(c["body"].startswith("Verify:") for c in self.comments), 1)

    def test_failed_native_result_stays_refused_after_recovery_releases_its_lease(self):
        cfg, config, row = self.interrupted_native(is_error=True)
        with self.assertRaisesRegex(review.Refused, "no-valid-result"):
            worker.run(cfg, config, self.ledger, row)
        self.assertEqual(self.ledger.get(row["id"])["state"], "refused")
        self.assertFalse(self.ledger.native(row["id"])["released"])
        with self.assertRaisesRegex(review.Refused, "not-collectable"):
            worker.collect(cfg, config, self.ledger, row)
        self.assertTrue(self.ledger.native(row["id"])["released"])
        self.assertEqual((self.root / "provider.calls").read_text(), "1")
        self.assertFalse(any(c["body"].startswith("Verify:") for c in self.comments))

    def test_explicit_retry_after_environment_repair_delivers_once_with_a_new_lease(self):
        cfg, config, row = self.interrupted_native(environment="BAD-NAME=fixture\n")
        before_source = copy.deepcopy(self.source)
        with self.assertRaisesRegex(review.Refused, "invalid-native-environment"):
            worker.run(cfg, config, self.ledger, row)
        worker.collect(cfg, config, self.ledger, row, release_only=True)
        before, native_before = self.ledger.get(row["id"]), self.ledger.native(row["id"])
        self.assertIsNone(native_before["pid"])
        self.assertIsNone(native_before["runtime"])
        self.assertTrue(native_before["released"])
        self.assertFalse((self.root / "provider.calls").exists())
        emitter = self.root / "environment-command.py"
        emitter.write_text("print(\"export https_proxy='http://fixture.invalid'\")\n")
        retried = review.dispatch(self.cfg, self.owner, self.mesh, self.ledger, fixtures.TASK,
            self.repo, self.commit, self.files, row["unit"]["criteria"], retry_request=row["id"])
        completed = worker.run(cfg, config, self.ledger, retried)
        self.assertEqual(completed["state"], "completed")
        self.assertEqual(worker.run(cfg, config, self.ledger, completed), completed)
        self.assertNotEqual(self.ledger.native(retried["id"])["lease_id"], native_before["lease_id"])
        self.assertEqual(self.ledger.get(row["id"]), before)
        self.assertEqual(self.ledger.native(row["id"]), native_before)
        self.assertEqual((self.root / "provider.calls").read_text(), "1")
        self.assertEqual(sum(c["body"].startswith("Verify:") for c in self.comments), 1)
        self.assertEqual(self.source, before_source)

    def test_interrupted_codex_heartbeat_recovers_with_one_verdict_and_new_lease(self):
        cfg, config, row = self.interrupted_native(heartbeat=True)
        before_source = copy.deepcopy(self.source)
        renewals = self.root / "account-gate.renews"
        started = time.monotonic()
        with self.assertRaisesRegex(review.Refused, "native-account-gate-refused"):
            worker.run(cfg, config, self.ledger, row)
        self.assertGreaterEqual(time.monotonic() - started, worker.HEARTBEAT_SECONDS)
        self.assertEqual(renewals.read_text(), "1")
        previous = self.ledger.get(row["id"])
        native_before = self.ledger.native(row["id"])
        self.assertEqual(previous["error"], "native-execution-refused")
        self.assertEqual(native_before["phase"], "end-done")
        self.assertEqual(native_before["gate"]["RELEASE_CONFIRMED"], "1")
        self.assertFalse(worker.group_alive(native_before["pid"]))
        self.assertFalse(any(c["body"].startswith("Verify:") for c in self.comments))

        def retry():
            return review.dispatch(self.cfg, self.owner, self.mesh, self.ledger, fixtures.TASK,
                self.repo, self.commit, self.files, row["unit"]["criteria"],
                retry_request=row["id"], retry_interrupted_native=True)

        retried = retry()
        completed = worker.run(cfg, config, self.ledger, retried)
        self.assertEqual(completed["state"], "completed")
        self.assertEqual(worker.run(cfg, config, self.ledger, retry()), completed)
        native_after = self.ledger.native(retried["id"])
        self.assertNotEqual(native_after["lease_id"], native_before["lease_id"])
        self.assertEqual(native_after["gate"]["RELEASE_CONFIRMED"], "1")
        self.assertEqual(self.ledger.get(row["id"]), previous)
        self.assertEqual(self.ledger.native(row["id"]), native_before)
        self.assertEqual(renewals.read_text(), "2")
        self.assertEqual((self.root / "provider.calls").read_text(), "2")
        self.assertEqual(sum(c["body"].startswith("Verify:") for c in self.comments), 1)
        self.assertEqual(self.source, before_source)

    def result(self):
        row = self.dispatch()
        self.ledger.claim(row["id"])
        fixtures.LedgerTests.native_receipt(self, self.ledger, row["id"])
        return self.ledger.save_result(row["id"], REVIEWER, SESSION, "SHIP\nChecked the supplied source.")

    def test_replay_reads_back_one_reviewer_verdict_and_preserves_active_owner(self):
        before = copy.deepcopy(self.source)
        row = self.result()
        result = worker.deliver(self.cfg, self.reviewer, self.ledger, row)
        self.assertEqual(result["state"], "completed")
        self.assertEqual(worker.run(self.cfg, self.root / "unused.toml", self.ledger, result), result)
        self.assertEqual(len(self.comments), 1)
        self.assertEqual(self.comments[0]["author_id"], REVIEWER)
        self.assertEqual(self.source, before)
        self.assertTrue(all(method in {"GET", "POST"} for method, _ in self.calls))

    def test_source_movement_and_wrong_reviewer_do_not_publish(self):
        row = self.result()
        self.source["description"] = "Changed after native execution."
        with self.assertRaisesRegex(review.Refused, "source-changed"):
            worker.deliver(self.cfg, self.reviewer, self.ledger, row)
        self.source["description"] = "Review before executing."
        self.reviewer_id = row["source"]["assignee_id"]
        with self.assertRaisesRegex(review.Refused, "identity-changed"):
            worker.deliver(self.cfg, self.reviewer, self.ledger, row)
        self.assertEqual(self.comments, [])

    def test_hold_added_after_dispatch_refuses_before_native_claim_or_assignment_comment(self):
        row = self.dispatch()
        self.source["labels"].append("hold")
        with self.assertRaisesRegex(review.Refused, "source-held"):
            worker.run(self.cfg, self.root / "unused.toml", self.ledger, row)
        self.assertEqual(self.ledger.get(row["id"])["state"], "assigned")
        with self.assertRaisesRegex(review.Refused, "native-lease-missing"):
            self.ledger.native(row["id"])
        self.assertEqual(self.comments, [])

    def test_boundary_mode_refuses_unconfined_worker_before_claim(self):
        cfg, config, row = self.interrupted_native()
        cfg.lane_write_boundary = object()
        with self.assertRaisesRegex(review.Refused, "native-lane-write-boundary-unverified"):
            worker.run(cfg, config, self.ledger, row)
        self.assertEqual(self.ledger.get(row["id"])["state"], "assigned")
        with self.assertRaisesRegex(review.Refused, "native-lease-missing"):
            self.ledger.native(row["id"])
        self.assertEqual(self.comments, [])

    def test_hold_added_after_native_result_refuses_verdict_publication(self):
        row = self.result()
        self.source["labels"].append("hold")
        with self.assertRaisesRegex(review.Refused, "source-held"):
            worker.deliver(self.cfg, self.reviewer, self.ledger, row)
        self.assertEqual(self.comments, [])

    def test_missing_and_duplicate_verdict_readbacks_are_refused(self):
        row = self.result()
        completed = worker.deliver(self.cfg, self.reviewer, self.ledger, row)
        original = self.comments[0].copy()
        self.comments.clear()
        # The server retains the idempotency key even if a comment disappears.
        with self.assertRaises(review.Refused):
            worker.run(self.cfg, self.root / "unused.toml", self.ledger, completed)
        self.comments[:] = [original, original.copy()]
        with self.assertRaisesRegex(review.Refused, "readback-mismatch"):
            worker.run(self.cfg, self.root / "unused.toml", self.ledger, completed)

    def test_collect_uses_stopped_native_output_without_another_launch(self):
        row = self.dispatch()
        self.ledger.claim(row["id"])
        binary = self.root / "provider"
        binary.write_text(f"#!{sys.executable}\n" + '''
import json,sys
sys.stdin.read()
sid=sys.argv[sys.argv.index('--session-id')+1]
print(json.dumps(dict(type='result', subtype='success', is_error=False,
                     session_id=sid, result='SHIP\\nRecovered native assessment.')))
''')
        binary.chmod(0o700)
        self.reviewer.harness, self.reviewer.binary, self.reviewer.args = "claude", str(binary), []
        self.reviewer.env_file, self.reviewer.env_command, self.reviewer.alt = None, [], {}
        self.reviewer.inline_env = {"HOME": str(self.root)}
        env = worker.fresh_env(self.reviewer, row["source"]["id"])
        adapter = worker.native_adapter(self.reviewer, row["assignment"], env)
        native = self.ledger.gate_intent(row["id"], "reserve", "f" * 64)
        self.ledger.gate_receipt(row["id"], "reserve", dict(RES_ID="fixture", RES_BACKEND="local",
            RES_PROFILE=row["assignment"]["profile_id"], ACCOUNT_CAPACITY_READY="1"), True)
        self.ledger.gate_intent(row["id"], "admit", "f" * 64)
        self.ledger.gate_receipt(row["id"], "admit", dict(RES_CONSUMED="1", RES_GENERATION=native["lease_id"]), True)
        argv = worker.review_argv(adapter, "claude", native["lease_id"], self.root, env)
        self.ledger.bind_runtime(row["id"], worker.runtime_binding(adapter, row, argv, env))
        log = self.root / "logs" / ("ops-prechange-" + row["id"] + ".jsonl")
        log.parent.mkdir()
        proc = worker.spawn(adapter, Launch(argv, self.root, worker.child_env(adapter, env), "fixture"),
                            log, self.ledger, row["id"])
        self.assertEqual(proc.wait(timeout=10), 0)
        self.ledger.gate_intent(row["id"], "end", "f" * 64)
        self.ledger.gate_receipt(row["id"], "end", {"RELEASE_CONFIRMED": "1"}, True)
        with self.ledger.worker_lock(row["id"]):
            with self.assertRaisesRegex(review.Refused, "worker-active"):
                worker.collect(self.cfg, self.root / "unused.toml", self.ledger, row)
        completed = worker.collect(self.cfg, self.root / "unused.toml", self.ledger, row)
        self.assertEqual(completed["state"], "completed")
        self.assertEqual(completed["session_id"], native["lease_id"])
        self.assertEqual(worker.collect(self.cfg, self.root / "unused.toml", self.ledger, completed), completed)
        self.assertEqual(len(self.comments), 1)
        self.assertEqual(self.ledger.native(row["id"])["pid"], proc.pid)


class NativeEnvironmentTests(Repository):
    def environment(self, output, inline=None):
        emitter = self.root / "environment-command.py"
        # mock: external boundary — the configured environment command is a real process.
        emitter.write_text("import sys\nsys.stdout.write(" + repr(output) + ")\n")
        agent = SimpleNamespace(name="reviewer", env_file=None,
            env_command=[sys.executable, str(emitter)], inline_env=inline or {})
        return worker.fresh_env(agent, fixtures.TASK)

    def test_runner_assignment_syntax_accepts_export_whitespace_and_lowercase(self):
        marker = self.root / "must-not-be-created"
        env = self.environment("  # comment\n\n  export MESH_RUNNER_PROFILE = 'fixture'  \n"
            "https_proxy=\"http://fixture.invalid/a=b\"\n"
            "export\thttp_proxy = 'http://fixture.invalid'\n"
            "export \t no_proxy=localhost\nEMPTY=''\n"
            "QUOTES=\"a'b\"\nRAW_QUOTES={\"key\":\"value\"}\n"
            "MiXeD_case = 'value'\n"
            "OVERRIDE=command\nLITERAL=$(touch " + str(marker) + ")\n",
            {"OVERRIDE": "inline"})
        self.assertEqual(env["MESH_RUNNER_PROFILE"], "fixture")
        self.assertEqual(env["https_proxy"], "http://fixture.invalid/a=b")
        self.assertEqual(env["http_proxy"], "http://fixture.invalid")
        self.assertEqual(env["no_proxy"], "localhost")
        self.assertEqual(env["EMPTY"], "")
        self.assertEqual(env["QUOTES"], "a'b")
        self.assertEqual(env["RAW_QUOTES"], '{"key":"value"}')
        self.assertEqual(env["MiXeD_case"], "value")
        self.assertEqual(env["OVERRIDE"], "inline")
        self.assertEqual(env["LITERAL"], "$(touch " + str(marker) + ")")
        self.assertFalse(marker.exists())

    def test_invalid_assignments_refuse_without_exposing_values(self):
        for output in ("1BAD=private-value\n", "BAD-NAME=private-value\n",
                       "export =private-value\n", "missing-assignment\n", "OK=private\x00value\n",
                       "OK='private\n", 'OK="private\n', "OK='private\"\n",
                       'OK="private\'\n', "OK='\n", "OK='private' extra'\n"):
            with self.subTest(output=output):
                with self.assertRaises(review.Refused) as refused:
                    self.environment(output)
                self.assertEqual(str(refused.exception), "invalid-native-environment")


class NativeTests(Repository):
    def test_pid_recording_failure_reaps_the_already_created_process(self):
        binary = self.root / "provider-waiting-for-stdin"
        binary.write_text(f"#!{sys.executable}\nimport sys,time\nsys.stdin.read()\ntime.sleep(30)\n")
        binary.chmod(0o700)
        adapter = ClaudeAdapter(str(binary))
        ledger = review.Ledger(self.root / "requests.sqlite3")
        self.addCleanup(ledger.close)
        row = ledger.assign(self.unit(), assignment())
        ledger.claim(row["id"])  # A real SQLite refusal: no admission receipt exists.
        launch = Launch([str(binary)], self.root, {"PATH": os.defpath}, "unused")

        def children():
            listing = subprocess.check_output(["ps", "-axo", "pid=,ppid=,comm="], text=True)
            fields = [line.split(None, 2) for line in listing.splitlines()]
            return sorted(int(pid) for pid, parent, command in fields
                          if int(parent) == os.getpid() and Path(command).name != "ps")

        before = children()
        with self.assertRaisesRegex(review.Refused, "without-admission"):
            worker.spawn(adapter, launch, self.root / "native.jsonl", ledger, row["id"])
        self.assertEqual(children(), before)

    def test_real_native_process_receives_pins_without_mesh_credentials_or_tools(self):
        binary = self.root / "provider"
        binary.write_text(f"#!{sys.executable}\n" + '''
import json, os, sys
payload = json.loads(sys.stdin.read().split('\\n', 1)[1])
assert payload['subject']['files']['install.py']
assert "raise SystemExit('disabled')" in payload['files']['install.py']
assert '--chrome' not in sys.argv and '--add-dir' not in sys.argv
assert sys.argv[sys.argv.index('--tools')+1] == ''
assert sys.argv[sys.argv.index('--mcp-config')+1] == '{"mcpServers":{}}'
assert not any(k.startswith('MESH_') for k in os.environ)
assert 'GIT_ASKPASS' not in os.environ
assert 'SSH_AUTH_SOCK' not in os.environ
sid=sys.argv[sys.argv.index('--session-id')+1]
print(json.dumps(dict(type='result', subtype='success', is_error=False,
                     session_id=sid, result='SHIP\\nSource-only assessment.')))
''')
        binary.chmod(0o700)
        adapter = ClaudeAdapter(str(binary), ["--chrome", "--add-dir", str(self.repo)])
        ledger = review.Ledger(self.root / "requests.sqlite3")
        self.addCleanup(ledger.close)
        row = ledger.assign(self.unit(), assignment())
        ledger.claim(row["id"])
        native = ledger.gate_intent(row["id"], "reserve", "f" * 64)
        ledger.gate_receipt(row["id"], "reserve", dict(RES_ID="fixture", RES_BACKEND="local",
            RES_PROFILE=assignment()["profile_id"], ACCOUNT_CAPACITY_READY="1"), True)
        ledger.gate_intent(row["id"], "admit", "f" * 64)
        ledger.gate_receipt(row["id"], "admit", dict(RES_CONSUMED="1", RES_GENERATION=native["lease_id"]), True)
        ledger.bind_runtime(row["id"], dict(family="claude", profile_id=assignment()["profile_id"]))
        argv = worker.review_argv(adapter, "claude", native["lease_id"], self.root, {})
        env = worker.child_env(adapter, dict(HOME=str(self.root), PATH=os.defpath,
            MESH_RUNNER_TASK="owner-checkout", MESH_AGENT_KEY="fixture-private", GIT_ASKPASS="fixture",
            SSH_AUTH_SOCK=str(self.root / "host-ssh-agent")))
        _, contents, diff = review.subject(self.repo, self.commit, self.files)
        log = self.root / "native.jsonl"
        proc = worker.spawn(adapter, Launch(argv, self.root, env, worker.prompt(row, contents, diff)),
                            log, ledger, row["id"])
        self.assertEqual(proc.wait(timeout=10), 0)
        result = adapter.parse_turn(log, env)
        self.assertEqual(result.session_id, native["lease_id"])
        self.assertEqual(result.final_text, "SHIP\nSource-only assessment.")
        self.assertEqual(ledger.native(row["id"])["pid"], proc.pid)

    def test_profile_drift_and_paid_routes_fail_before_spawn(self):
        agent = SimpleNamespace(harness="claude", env_command=[], args=[], binary="unused", alt={})
        for selected, env in ((dict(assignment(), profile_id="claude/api"), {}),
                              (assignment(), {"MESH_RUNNER_HARNESS": "codex"}),
                              (assignment(), {"MESH_RUNNER_TASK_PROFILE": "other/subscription"})):
            with self.subTest(env=env), self.assertRaisesRegex(review.Refused, "runtime-drift"):
                worker.native_adapter(agent, selected, env)

    def test_codex_disables_named_mcp_servers_without_exporting_configuration(self):
        home = self.root / "codex"
        home.mkdir()
        (home / "config.toml").write_text('[mcp_servers.base]\ncommand="private-base-value"\n'
            '[plugins."base-plugin@marketplace"]\nenabled=true\n'
            '[profiles.fixture.mcp_servers.base-profile]\ncommand="private-value"\n')
        (home / "fixture.config.toml").write_text('[mcp_servers.fixture]\ncommand="private-value"\n'
            '[profiles.fixture.plugins."profile-plugin@marketplace"]\nenabled=true\n')
        argv = worker.review_argv(CodexAdapter(profile="fixture"), "codex", SESSION, self.root,
                                  {"CODEX_HOME": str(home)})
        overrides = tomllib.loads("\n".join(argv[i + 1] for i, arg in enumerate(argv) if arg == "-c"))
        self.assertEqual(set(overrides["mcp_servers"]), {"fixture", "base", "base-profile"})
        self.assertTrue(all(server == {"enabled": False} for server in overrides["mcp_servers"].values()))
        self.assertEqual(set(overrides["plugins"]), {"_default", "base-plugin@marketplace", "profile-plugin@marketplace"})
        self.assertTrue(all(plugin == {"enabled": False} for plugin in overrides["plugins"].values()))
        self.assertIn('features.shell_tool=false', argv)
        self.assertNotIn("private-value", json.dumps(argv))
        self.assertNotIn("private-base-value", json.dumps(argv))
        with self.assertRaisesRegex(review.Refused, "overrides-unsupported"):
            worker.review_argv(CodexAdapter(extra_args=["-c", "features.shell_tool=true"]), "codex",
                               SESSION, self.root, {"CODEX_HOME": str(home)})

    @unittest.skipUnless(shutil.which("codex"), "real Codex config loader is not installed")
    def test_real_codex_loads_disabled_union_servers_missing_from_effective_config(self):
        # External boundary: the actual CLI's config loader, with no login,
        # model or exec session. sandbox runs only /usr/bin/true.
        binary = shutil.which("codex")
        home = self.root / "isolated-codex"
        home.mkdir()
        env = {"HOME": str(home), "CODEX_HOME": str(home), "PATH": os.environ.get("PATH", os.defpath)}
        (home / "config.toml").write_text('[mcp_servers.cua_repl]\ncommand="private-value"\n')
        for effective in ("", '[mcp_servers.cua_repl]\ncommand="/usr/bin/false"\n',
                          '[mcp_servers."remote.test@marketplace"]\nurl="http://127.0.0.1:9"\n'):
            with self.subTest(effective=effective):
                (home / "fixture.config.toml").write_text(effective)
                if not effective:
                    negative = subprocess.run([binary, "--profile", "fixture", "-c", 'mcp_servers."cua_repl".enabled=false',
                        "sandbox", "--", "/usr/bin/true"], env=env, cwd=home,
                        capture_output=True, timeout=15)
                    self.assertNotEqual(negative.returncode, 0)
                    self.assertIn(b"invalid transport", negative.stderr)
                # The base-only server still has to be disabled, and quoting
                # its name must not create another server with a partial table.
                adapter = CodexAdapter(binary, profile="fixture")
                argv = worker.review_argv(adapter, "codex", SESSION, home, env)
                root = argv[:argv.index("exec")]
                result = subprocess.run([*root, "sandbox", "--", "/usr/bin/true"],
                    env=env, cwd=home, capture_output=True, timeout=15)
                self.assertEqual(result.returncode, 0, result.stderr.decode())
                self.assertEqual(result.stdout, b"")
                self.assertNotIn("private-value", json.dumps(argv))
                listed = subprocess.run([*root, "mcp", "list", "--json"], env=env, cwd=home,
                    capture_output=True, timeout=15)
                self.assertEqual(listed.returncode, 0, listed.stderr.decode())
                servers = json.loads(listed.stdout)
                expected = {"cua_repl", "remote.test@marketplace"} if "url=" in effective else {"cua_repl"}
                self.assertEqual({server["name"] for server in servers}, expected)
                self.assertTrue(all(server["enabled"] is False for server in servers))


if __name__ == "__main__":
    unittest.main()
