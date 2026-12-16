"""Owner-tick recovery of one unchanged request after its source wait ends."""
import datetime as dt
import hashlib

from fakes import AGENT_ID, FakeMesh, task
from test_runner import Bench


class Replay(Bench):
    def source(self, body=None):
        t = task(2, assignee_id='agent-lead')
        mesh = FakeMesh([t])
        mesh.waits = {t['id']: {'id': 'qa-wait', 'agent_id': AGENT_ID}}
        body = body or ('@builder\nPlease run the single approved v2 entry.\n'
                        + 'Exact guard evidence remains pinned.\n' * 55
                        + 'STOP on drift. No retries. Cleanup even on refusal.')
        c = mesh.add_comment(t['id'], body, author='agent-lead')
        c['id'] = '00000000-0000-0000-0000-000000000001'
        row = dict(comment_id=c['id'], task_id=t['id'], author_id='agent-lead',
                   author_name='lead', comment_body=body, mentioned_slug='builder',
                   extracted_at=dt.datetime.now(dt.timezone.utc).isoformat())
        mesh.mention_rows = [row]
        r = self.runner(mesh)
        r.refresh_me()
        r.deliver_mentions()
        self.assertEqual(mesh.created, [])
        self.assertEqual(r.store.mark('builder', '_mention:' + c['id'], 'state')[0], 'handled')
        del mesh.waits[t['id']]
        return mesh, r, t, c

    def enqueue(self, r, t, c):
        from mesh_runner import mention_replay as replay
        return replay.submit(r.cfg.state_dir, r.agent.name, t['id'], c['id'], r.agent_id,
                             hashlib.sha256(c['body'].encode()).hexdigest())

    def test_suppressed_packet_is_delivered_whole_once_after_restart(self):
        mesh, r, t, c = self.source()
        from mesh_runner import mention_replay as replay
        self.enqueue(r, t, c)
        replay.consume(r)
        receipt = self.enqueue(r, t, c)['receipt']
        self.assertEqual(receipt['status'], 'queued')
        self.assertEqual(receipt['comment_id'], c['id'])
        self.assertEqual(receipt['recipient_id'], r.agent_id)
        self.assertEqual(len(mesh.created), 1)
        self.assertIn(c['body'].replace('\n', '\n> '), mesh.created[0]['description'])
        self.assertEqual(mesh.tasks[t['id']]['assignee_id'], 'agent-lead')
        r.store.db.close()
        r = self.runner(mesh)
        r.refresh_me()
        replay.consume(r)
        self.enqueue(r, t, c)
        replay.consume(r)
        self.assertEqual(len(mesh.created), 1)

    def test_lost_create_answer_reconciles_without_second_request(self):
        mesh, r, t, c = self.source()
        from mesh_runner import mention_replay as replay
        self.enqueue(r, t, c)
        mesh.lose_create_response = 1
        replay.consume(r)
        replay.consume(r)
        self.assertEqual(self.enqueue(r, t, c)['receipt']['status'], 'queued')
        self.assertEqual(len(mesh.created), 1)

    def test_changed_packet_is_refused(self):
        mesh, r, t, c = self.source()
        from mesh_runner import mention_replay as replay
        self.enqueue(r, t, c)
        c['body'] += '\nchanged scope'
        replay.consume(r)
        self.assertEqual(self.enqueue(r, t, {**c, 'body': c['body'].removesuffix('\nchanged scope')})['receipt']['status'],
                         'rejected_source_changed')
        self.assertEqual(mesh.created, [])

    def test_ineligible_packets_keep_their_guards(self):
        from mesh_runner import mention_replay as replay
        for change, expected in (
                ('fyi', 'rejected_not_request'),
                ('automation', 'rejected_source_authority'),
                ('self', 'rejected_source_authority'),
                ('foreign_author', 'rejected_source_authority'),
                ('recipient', 'rejected_recipient'),
                ('unhandled', 'rejected_not_previously_handled')):
            with self.subTest(change=change):
                mesh, r, t, c = self.source()
                if change == 'fyi':
                    c['body'] = '@builder delivery complete'
                elif change == 'automation':
                    c['metadata'] = {'source': 'fleet-census'}
                elif change == 'self':
                    c['author_id'] = r.agent_id
                elif change == 'foreign_author':
                    c['author_id'] = 'another-agent'
                elif change == 'unhandled':
                    r.store.mark(r.agent.name, '_mention:' + c['id'], 'state', '')
                if change == 'recipient':
                    replay.submit(r.cfg.state_dir, r.agent.name, t['id'], c['id'],
                                  'another-recipient', hashlib.sha256(c['body'].encode()).hexdigest())
                else:
                    self.enqueue(r, t, c)
                replay.consume(r)
                receipt = replay.readback(r.cfg.state_dir, r.agent.name, t['id'], c['id'])['receipt']
                self.assertEqual(receipt['status'], expected)
                self.assertEqual(mesh.created, [])
                # Each case owns a fresh state directory.
                r.store.db.close()
                self.cfg.state_dir = self.root / ('next-' + change)

    def test_ambiguous_write_fails_closed_instead_of_resending(self):
        from mesh_runner import mention_replay as replay
        mesh, r, t, c = self.source()
        self.enqueue(r, t, c)
        mesh.fail_create = 1
        replay.consume(r)
        replay.consume(r)
        self.assertEqual(self.enqueue(r, t, c)['receipt']['status'], 'uncertain_create')
        replay.consume(r)
        self.assertEqual(mesh.created, [])

    def test_same_comment_cannot_be_submitted_with_new_pins(self):
        from mesh_runner import mention_replay as replay
        mesh, r, t, c = self.source()
        self.enqueue(r, t, c)
        with self.assertRaisesRegex(ValueError, 'already-bound'):
            replay.submit(r.cfg.state_dir, r.agent.name, t['id'], c['id'], r.agent_id, 'a' * 64)

    def test_consumer_runs_on_the_ordinary_tick(self):
        mesh, r, t, c = self.source()
        self.enqueue(r, t, c)
        # Avoid starting the request's harness; delivery still runs while paused.
        mesh.paused = True
        r.tick()
        self.assertEqual(len(mesh.created), 1)

    def test_existing_desk_delivery_is_not_promoted_to_execution(self):
        from mesh_runner import mention_replay as replay
        from mesh_runner.answer_desk import AnswerDesk
        from mesh_runner.store import Store
        mesh, r, t, c = self.source()
        self.cfg.cardless_question_lanes = ['builder']
        desk = AnswerDesk(self.cfg, [r], Store(self.root / 'desk.sqlite')).attach()
        self.assertTrue(desk.mention(r, t, mesh.mention_rows[0]))
        self.enqueue(r, t, c)
        replay.consume(r)
        self.assertEqual(self.enqueue(r, t, c)['receipt']['status'], 'rejected_already_at_desk')
        self.assertEqual(mesh.created, [])

    def test_cli_submit_only_queues_and_readback_names_the_owner_receipt(self):
        import json
        import os
        import subprocess
        import sys
        from pathlib import Path
        from mesh_runner import mention_replay as replay
        mesh, r, t, c = self.source()
        key = self.root / 'fixture.key'
        key.write_text('fixture-key')
        key.chmod(0o600)
        config = self.root / 'runner.toml'
        config.write_text('[runner]\nmesh_url="http://invalid.test"\nstate_dir=' + json.dumps(str(self.cfg.state_dir)) +
                          '\n[[agents]]\nname="builder"\nharness="claude"\nprofile_dir=' + json.dumps(str(self.root / 'profile')) +
                          '\nkey_file=' + json.dumps(str(key)) + '\n')
        command = [sys.executable, '-m', 'mesh_runner.cli', 'mention-replay', '--config', str(config),
                   '--agent', r.agent.name, '--task', t['id'], '--comment-id', c['id']]
        env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1] / 'src'))
        submitted = subprocess.run(command + ['--submit', '--recipient-id', r.agent_id,
                                   '--body-sha256', replay.digest(c['body'])],
                                   env=env, text=True, capture_output=True, timeout=10)
        self.assertEqual(submitted.returncode, 0, submitted.stdout + submitted.stderr)
        self.assertIsNone(json.loads(submitted.stdout)['receipt'])
        self.assertEqual(mesh.created, [])
        replay.consume(r)
        read = subprocess.run(command, env=env, text=True, capture_output=True, timeout=10)
        self.assertEqual(read.returncode, 0, read.stdout + read.stderr)
        self.assertEqual(json.loads(read.stdout)['receipt']['request_task_id'], mesh.created[0]['id'])
