"""Synthetic Codex/TUI boundary fixture. No session data or API is used."""
from datetime import datetime, timezone
import json
from pathlib import Path
from subprocess import CompletedProcess
import time
from uuid import UUID

from mesh_runner.tui_driver import Driver

NATIVE_TURN = str(UUID(int=2))
PROMPT = 'Read the example build manifest and report the two expected tasks.\n' + 'Example record.\n' * 970


class IdleTerminal:
    """External terminal boundary: no recognized busy marker or running pane PID."""
    def run(self, *args):
        output = '› Type a question\n' if args[0] == 'capture-pane' else '\n'
        return CompletedProcess(args, 0, stdout=output, stderr='')


def append_jsonl(file, events):
    with file.open('a', encoding='utf-8') as stream:
        for event in events:
            stream.write(json.dumps(event) + '\n')


class Fixture:
    def __init__(self, base):
        self.base = Path(base)
        self.cwd = self.base / 'workspace'
        self.cwd.mkdir()
        self.driver = Driver('codex','example',self.base,IdleTerminal(),9001,self.cwd,'','start','example',[],
                             env={'HOME':str(self.base),'CODEX_HOME':str(self.base)})
        self.driver.prompt = PROMPT
        self.now = datetime.now(timezone.utc)
        self.driver.progress['started'] = time.time() - 0.1
        self.session_dir = self.base / 'sessions' / self.now.strftime('%Y/%m/%d')
        self.session_dir.mkdir(parents=True)

    def rollout(self, prompt, number=1, child=False, complete=False):
        thread = str(UUID(int=number))
        filename = self.session_dir / f"rollout-{self.now.strftime('%Y-%m-%dT%H-%M-%S')}-{thread}.jsonl"
        timestamp=self.now.isoformat()
        meta={'cwd':str(self.cwd), 'id':thread, 'source':'subagent' if child else 'cli'}
        lines=[{'type':'session_meta','timestamp':timestamp,'payload':meta},
               {'type':'event_msg','timestamp':timestamp,'payload':{'type':'task_started','turn_id':NATIVE_TURN}},
               {'type':'response_item','timestamp':timestamp,'payload':{'type':'message','role':'user','content':[{'type':'input_text','text':prompt}]}}]
        if complete:
            lines.append({'type':'event_msg','timestamp':timestamp,'payload':{'type':'task_complete','turn_id':NATIVE_TURN,'last_agent_message':'Example complete'}})
        append_jsonl(filename,lines)
        return filename

    def notify(self, user_text, turn=NATIVE_TURN):
        append_jsonl(self.driver.events,[{'type':'agent-turn-complete','thread-id':str(UUID(int=4)),
                                        'turn-id':turn,'input-messages':[user_text],'last-assistant-message':'Example'}])
