"""GitHub reply binding through the real Gmail store, capture and wake path."""
import io
import json
import sys
from contextlib import redirect_stdout
from pathlib import Path

from mesh_runner import gmail_watch as gw
from mesh_runner.store import Store
from mesh_runner import cli
from test_gmail_watch import Base, FakeReader, RunnerGmail, MAILBOX, OBS, RESUME, THREAD, T0, NOW, rec


def notification(mid='mail0001', ms=T0 + 100, repo='vendor/project', issue=123, comment=456,
                 sender='maintainer', recipient='requester'):
    return {**rec(mid, ms, frm='notifications@github.com'), 'headers': {
        'message-id': f'<{repo}/issues/{issue}/{comment}@github.com>',
        'in-reply-to': f'<{repo}/issues/{issue}@github.com>',
        'references': f'<{repo}/issues/{issue}@github.com>',
        'list-id': f'{repo} <{repo.split("/")[1]}.{repo.split("/")[0]}.github.com>',
        'x-github-sender': sender, 'x-github-recipient': recipient,
        'authentication-results': 'mx.google.com; dkim=pass header.i=@github.com; '
                                  'dmarc=pass header.from=github.com'}}


def predicate():
    return gw.build_predicate(from_addr='notifications@github.com', thread=THREAD,
                              github_repo='vendor/project', github_issue=123, github_recipient='requester')


class GitHubBinding(Base):
    def setup_registration(self):
        self.reader = FakeReader([notification()], now_ms=T0 + 200)
        return self.register(predicate(), since_ms=T0)['registration_id']

    def test_catchup_persists_binding_provenance_and_target_in_receipt_and_wake(self):
        rid = self.setup_registration()
        self.assertEqual(self.tick(rid).outcome, 'fired')
        status = gw.status(self.s, rid)
        self.assertEqual(status['predicate']['github']['repo'], 'vendor/project')
        proof = status['receipt']['github']
        self.assertEqual((proof['comment_id'], proof['actor']), (456, 'maintainer'))
        self.assertEqual(proof['url'], 'https://github.com/vendor/project/issues/123#issuecomment-456')
        self.assertEqual((proof['observer_task'], proof['registration_id']), (OBS, rid))
        text = gw.wake_text(self.s, rid)[1]
        self.assertIn(proof['url'], text)
        self.assertIn(OBS, text)
        self.assertIn(rid, text)

    def test_real_header_shapes_wrong_repo_issue_own_empty_old_and_duplicate_do_not_fire(self):
        rid = self.setup_registration()
        for rows in ([], [notification(repo='elsewhere/project')], [notification(issue=124)],
                     [notification(sender='requester')], [notification(ms=T0)]):
            self.reader.records = rows
            self.assertEqual(self.tick(rid).outcome, 'advanced')
            self.assertEqual(self.count('gmail_receipt'), 0)
        self.reader.records = [notification(mid='mail0002')]
        self.assertEqual(self.tick(rid).outcome, 'fired')
        self.assertEqual(self.tick(rid).outcome, 'skipped')
        self.assertEqual(self.count('gmail_receipt'), 1)

    def test_untrusted_or_missing_provenance_preserves_cursor_and_seen(self):
        rid = self.setup_registration()
        before = gw.status(self.s, rid)['cursor']
        for key, value in [('authentication-results', 'mx.google.com; dkim=fail; dmarc=fail'),
                           ('references', '<elsewhere/project/issues/123@github.com>'),
                           ('x-github-sender', ''), ('message-id', 'invalid')]:
            row = notification()
            row['headers'][key] = value
            self.reader.records = [row]
            self.assertEqual(self.tick(rid).outcome, 'error', key)
            self.assertEqual(gw.status(self.s, rid)['cursor'], before)
            self.assertEqual(self.count('gmail_seen'), 0)
        self.reader.records = [notification()]
        self.assertEqual(self.tick(rid).outcome, 'fired')

    def test_registration_refuses_missing_evidence_or_mixed_binding_and_conflicting_targets(self):
        for kwargs in ({'github_repo': 'vendor/project'},
                       {'github_repo': '../project', 'github_issue': 123, 'github_recipient': 'requester'},
                       {'github_repo': 'vendor/project', 'github_issue': True, 'github_recipient': 'requester'}):
            with self.assertRaises(ValueError):
                gw.build_predicate(from_addr='notifications@github.com', thread=THREAD, **kwargs)
        with self.assertRaises(ValueError):
            self.register(predicate(), reader=FakeReader([], now_ms=T0))
        rid = self.setup_registration()
        with self.assertRaises(ValueError):
            self.register(predicate(), source_task='')
        self.assertEqual(gw.status(self.s, rid)['state'], 'active')

    def test_headers_are_whitelisted_and_ambiguous_headers_fail_closed(self):
        rid = self.setup_registration()
        row = notification()
        row['headers']['Subject'] = 'DO NOT STORE'
        cleaned, _ = gw.clean_records([row])
        self.assertNotIn('DO NOT STORE', json.dumps(cleaned))
        row['headers']['Message-ID'] = row['headers']['message-id']
        self.reader.records = [row]
        self.assertEqual(self.tick(rid).outcome, 'error')
        self.assertEqual(self.count('gmail_receipt'), 0)

    def test_rearm_is_idempotent_requires_delivered_terminal_and_dedupes_across_restart(self):
        rid = self.setup_registration()
        with self.assertRaises(ValueError):
            gw.rearm(self.s, self.reader, rid)
        self.tick(rid)
        with self.assertRaises(ValueError):
            gw.rearm(self.s, self.reader, rid)
        for row in self.s.db.execute('SELECT idempotency_key FROM gmail_outbox').fetchall():
            gw.ack(self.s.db, row[0])
        out = gw.rearm(self.s, self.reader, rid)
        child = out['registration_id']
        self.assertNotEqual(rid, child)
        self.assertEqual(gw.rearm(self.s, self.reader, rid)['registration_id'], child)
        self.assertEqual(gw.status(self.s, child)['baseline_comment_ids'], [456])
        reopened = Store(self.path)
        self.addCleanup(reopened.db.close)
        # Same comment delivered under a different Gmail id with a newer date remains deduped.
        self.reader.records = [notification(mid='mail0002', ms=T0 + 1000)]
        self.assertEqual(gw.tick(reopened, self.reader, child, NOW).outcome, 'advanced')
        self.reader.records = []
        self.assertEqual(gw.tick(reopened, self.reader, child, NOW).outcome, 'advanced')
        self.reader.records = [notification(mid='mail0003', ms=T0 + 2000, comment=457)]
        self.assertEqual(gw.tick(reopened, self.reader, child, NOW).outcome, 'fired')
        self.assertEqual(self.count('gmail_receipt'), 2)

    def test_rearm_after_empty_snapshot_keeps_delivered_comment_baseline(self):
        rid = self.setup_registration()
        self.tick(rid)
        for row in self.s.db.execute('SELECT idempotency_key FROM gmail_outbox').fetchall():
            gw.ack(self.s.db, row[0])
        self.reader.records = []
        child = gw.rearm(self.s, self.reader, rid)['registration_id']
        self.assertEqual(gw.status(self.s, child)['baseline_comment_ids'], [456])

    def test_cli_register_status_rearm_with_real_config_and_subprocess_reader(self):
        root = Path(self.tmp.name)
        wrapper = root / 'reader.py'
        wrapper.write_text('import json,sys\njson.load(sys.stdin)\nprint(' +
                           repr(json.dumps({'now_ms': T0 + 200, 'records': [notification()]})) + ')\n')
        config = root / 'runner.toml'
        config.write_text('[runner]\nmesh_url = "http://mesh.example"\nstate_dir = ' + json.dumps(str(root)) +
                          '\ngmail_watch_v1 = true\ngmail_watch_reader = ' +
                          json.dumps([sys.executable, str(wrapper)]) + '\n')

        def run(*argv):
            output = io.StringIO()
            with redirect_stdout(output):
                code = cli.main(['watch', 'gmail', *argv, '--config', str(config)])
            self.assertEqual(code, 0, output.getvalue())
            return json.loads(output.getvalue())

        registered = run('register', '--mailbox', MAILBOX, '--observer-task', OBS, '--resume-agent', RESUME,
                         '--from', 'notifications@github.com', '--thread', THREAD,
                         '--github-repo', 'vendor/project', '--github-issue', '123',
                         '--github-recipient', 'requester', '--since', str(T0))
        rid = registered['registration_id']
        self.assertEqual(run('status', rid)['predicate']['github']['issue'], 123)
        self.reader.records = [notification()]
        self.assertEqual(self.tick(rid).outcome, 'fired')
        for row in self.s.db.execute('SELECT idempotency_key FROM gmail_outbox').fetchall():
            gw.ack(self.s.db, row[0])
        child = run('rearm', rid)['registration_id']
        self.assertEqual(run('status', child)['state'], 'active')
        self.assertEqual(run('rearm', rid)['registration_id'], child)


class GitHubNativeWake(RunnerGmail):
    def test_bound_reply_direct_wake_uses_existing_atomic_runner_delivery(self):
        self.reader.records = [notification()]
        rid = gw.register(self.r.store, self.reader, mailbox=MAILBOX, observer_task=self.obs,
                          resume_agent=RESUME, predicate=predicate(), since_ms=T0)['registration_id']
        self.declare(rid)
        self.assertEqual(self.a.state, 'waiting')
        self.assertEqual(gw.tick(self.r.store, self.reader, rid, NOW).outcome, 'fired')
        self.r._wake_gmail(self.a, self.mesh_task)
        self.assertEqual(self.a.state, 'ready')
        self.assertIn('issuecomment-456', self.a.wake_text)
        self.r._wake_gmail(self.a, self.mesh_task)
        self.assertEqual(len(gw.pending(self.r.store.db, rid, 'wake')), 0)
