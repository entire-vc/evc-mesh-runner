import datetime as dt
import hashlib
import hmac
import json

from mesh_runner.outcome import from_typed

from fakes import AGENT_ID, FakeMesh, task
from test_runner import Bench


ALERT = "abcdef012345"
FINGERPRINT = "1234567890abcdef"
START = "2026-10-01T00:00:00.123Z"
END = "2026-10-01T00:04:00.456Z"
NOTE = f"alertmanager-resolved {ALERT} {FINGERPRINT} {START}"
WAIT_ID = "00000000-0000-4000-8000-000000000033"
KEY = b"\x2a" * 32


class AlertMesh(FakeMesh):
    wait_note = NOTE

    def wait_receipt(self, task_id, wait_id):
        return dict(id=wait_id, task_id=task_id, agent_id=AGENT_ID, kind="manual", note=self.wait_note)


class AlertResolvedWait(Bench):
    def waiting(self):
        self.cfg.alert_resolved_key_file = self.root / "alert-receipt.key"
        self.cfg.alert_resolved_key_file.write_text(KEY.hex())
        self.cfg.alert_resolved_key_file.chmod(0o600)
        card = task(1, cat="in_progress", human_gate=False,
                    labels=["auto-incident", "wake:manual", f"alert-id:{ALERT}"])
        runner = self.runner(AlertMesh([card]))
        runner.refresh_me()
        attempt = runner.store.create(self.agent.name, card["id"], "claude")
        wait = dict(kind="manual", target=attempt.task8, mesh_wait_id=WAIT_ID, note=NOTE,
                    since="2026-10-01T00:10:00Z", started="2026-10-01T00:10:00Z")
        runner.life.to_waiting(attempt, wait=wait)
        return runner, attempt

    def resolved(self, runner, attempt, **changes):
        payload = dict(task_id=attempt.task_id, alert_id=ALERT, fingerprint=FINGERPRINT,
                       starts_at=START, ends_at=END, status="resolved")
        payload.update(changes)
        wire = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        signature = hmac.new(KEY, b"mesh-alertmanager-resolved-v1\n" + wire, hashlib.sha256).hexdigest()
        comment = runner.mesh.add_comment(attempt.task_id, "Alertmanager resolved")
        comment.update(author_type="agent", created_at=END,
                       metadata={"alertmanager_resolved_v1": dict(payload, signature=signature)})
        return comment

    def test_receipt_published_before_arm_wakes_and_rearm_cannot_repeat(self):
        runner, attempt = self.waiting()
        self.resolved(runner, attempt)
        for _ in range(25):
            runner.mesh.add_comment(attempt.task_id, "ordinary same-author note")
        runner._wake_one(attempt)
        self.assertEqual(attempt.state, "ready")
        self.assertIn(f"Alertmanager resolved {ALERT}", attempt.wake_text)

        runner.life.to_waiting(attempt, wait=dict(attempt.wait, mesh_wait_id=WAIT_ID[:-1] + "4"))
        self.resolved(runner, attempt)
        runner._wake_one(attempt)
        self.assertEqual(attempt.state, "waiting")

    def test_gates_instance_and_signature_fail_closed(self):
        runner, attempt = self.waiting()
        card = runner.mesh.tasks[attempt.task_id]
        self.resolved(runner, attempt, task_id=task(2)["id"])
        self.resolved(runner, attempt, fingerprint="f" * 16)
        self.resolved(runner, attempt, starts_at="2026-10-01T00:00:01.123Z")
        forged = self.resolved(runner, attempt)
        forged["metadata"]["alertmanager_resolved_v1"]["signature"] = "0" * 64
        runner._wake_one(attempt)
        self.assertEqual(attempt.state, "waiting")

        self.resolved(runner, attempt)
        card["human_gate"] = True
        runner._wake_one(attempt)
        self.assertEqual(attempt.state, "waiting")
        card["human_gate"] = False
        runner._wake_one(attempt)
        self.assertEqual(attempt.state, "ready")

    def test_typed_wait_with_noncanonical_spacing_matches_mesh_receipt(self):
        runner, attempt = self.waiting()
        raw_note = NOTE.replace(" ", "  ")
        runner.mesh.wait_note = raw_note
        row = dict(id="outcome-1", kind="wait", wait_id=WAIT_ID)
        server_wait = runner.mesh.wait_receipt(attempt.task_id, WAIT_ID)
        typed = from_typed(row, server_wait, dt.datetime.now(dt.timezone.utc), attempt.task8)
        self.assertEqual(typed.note, NOTE)
        runner.life.to_waiting(attempt, wait=dict(attempt.wait, note=typed.note))
        self.resolved(runner, attempt)

        runner.mesh.wait_note = raw_note.replace(FINGERPRINT, "f" * 16)
        runner._wake_one(attempt)
        self.assertEqual(attempt.state, "waiting")
        runner.mesh.wait_note = raw_note
        runner._wake_one(attempt)
        self.assertEqual(attempt.state, "ready")

    def test_unsigned_note_and_plain_manual_wait_keep_their_behavior(self):
        runner, attempt = self.waiting()
        runner.mesh.add_comment(attempt.task_id, "Alertmanager resolved")
        runner._wake_one(attempt)
        self.assertEqual(attempt.state, "waiting")
        runner.life.to_waiting(attempt, wait=dict(attempt.wait, note="ordinary manual wait"))
        self.resolved(runner, attempt)
        runner._wake_one(attempt)
        self.assertEqual(attempt.state, "waiting")
        runner.mesh.add_comment(attempt.task_id, "operator has news", author="operator")
        runner._wake_one(attempt)
        self.assertEqual(attempt.state, "ready")
