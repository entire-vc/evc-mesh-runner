"""Send a large PRE-CHANGE across user history and one native Codex turn."""
from __future__ import annotations

import json
import subprocess
import threading

from .lane_write_policy import open_lane_output
from .ops_prechange import CODEX_TURN_INPUT_LIMIT, Refused, canonical, uuid

TRANSPORT = "codex-split-turn-v2"
MAX_EVENT_BYTES = 16 * 1024 * 1024
ASSESSMENT = ("\nThe preceding user message and the text above are consecutive parts of one "
              "PRE-CHANGE request. Assess the complete package as instructed in the first part.")


def send(pipe, method, params, *, request_id=None):
    message = {"method": method, "params": params}
    if request_id is not None:
        message["id"] = request_id
    pipe.write((canonical(message) + "\n").encode())
    pipe.flush()


def messages(pipe):
    while raw := pipe.readline(MAX_EVENT_BYTES + 1):
        if len(raw) > MAX_EVENT_BYTES:
            raise Refused("native-event-too-large")
        message = json.loads(raw)
        if not isinstance(message, dict) or ("id" in message and "method" in message):
            raise Refused("native-review-unexpected-request")
        yield message


def response(events, request_id):
    for message in events:
        if message.get("id") == request_id:
            result = message.get("result")
            if isinstance(result, dict) and "error" not in message:
                return result
            break
    raise Refused("native-request-rejected")


def verdict(events, thread_id, request_id):
    started_turn = None
    completed_turn = None
    assessments = {}
    for message in events:
        if message.get("id") == request_id:
            if "error" in message or started_turn is not None:
                break
            started_turn = message["result"]["turn"]["id"]
        params = message.get("params", {})
        if params.get("threadId") == thread_id:
            method = message.get("method")
            if method == "item/completed":
                item = params["item"]
                if item["type"] == "agentMessage":
                    assessments[params["turnId"]] = item["text"]
            elif method == "turn/completed":
                turn = params["turn"]
                if turn["status"] != "completed" or turn.get("error"):
                    break
                completed_turn = turn["id"]
        if started_turn and completed_turn:
            if started_turn == completed_turn and isinstance(assessments.get(started_turn), str):
                return assessments[started_turn]
            break
    raise Refused("native-review-no-valid-result")


def exchange(proc, prompt, output):
    def emit(**event):
        output.write((canonical(event) + "\n").encode())
        output.flush()

    try:
        with proc.stdin, proc.stdout, output:
            events = messages(proc.stdout)
            send(proc.stdin, "initialize", {"clientInfo": {"name": "mesh-runner", "version": "1"}},
                 request_id=0)
            response(events, 0)
            send(proc.stdin, "initialized", {})
            send(proc.stdin, "thread/start", {"sandbox": "read-only", "approvalPolicy": "never"},
                 request_id=1)
            thread_id = uuid(response(events, 1)["thread"]["id"])
            emit(type="thread.started", thread_id=thread_id)
            # Codex can compact history before adding the current turn. Keep only
            # the overflow in history and preserve the original prompt verbatim.
            split = len(prompt) + len(ASSESSMENT) - CODEX_TURN_INPUT_LIMIT
            send(proc.stdin, "thread/inject_items", {"threadId": thread_id, "items": [
                {"type": "message", "role": "user", "content": [{"type": "input_text", "text": prompt[:split]}]},
            ]}, request_id=2)
            response(events, 2)
            send(proc.stdin, "turn/start", {"threadId": thread_id, "input": [
                {"type": "text", "text": prompt[split:] + ASSESSMENT},
            ]}, request_id=3)
            text = verdict(events, thread_id, 3)
            emit(type="item.completed", item={"type": "agent_message", "text": text})
            emit(type="turn.completed")
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        # A partial transcript is a refusal. Never persist raw RPC frames or
        # exceptions that can include the review input.
        return


def spawn(launch, log):
    output = open_lane_output(log)
    proc = None
    try:
        options = dict(cwd=launch.cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                       start_new_session=True)
        with open_lane_output(log.with_suffix(".stderr")) as error:
            if launch.one_shot_policy is None:
                proc = subprocess.Popen(launch.argv, env=launch.env, stderr=error, **options)
            else:
                proc = launch.one_shot_policy.spawn(launch.argv, launch.env, stderr=error, **options)
        launch.on_created(proc)
        threading.Thread(target=exchange, args=(proc, launch.prompt, output),
                         name="codex-prechange", daemon=True).start()
        return proc
    except BaseException:
        output.close()
        if proc is not None:
            proc.stdin.close()
            proc.stdout.close()
        raise
