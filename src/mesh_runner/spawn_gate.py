"""One-shot headless handoff, owned by Adapter.spawn in its original process group.

No native program starts until the registered parent supplies the complete prompt.
The supervisor reports the actual native Popen result separately from its own
startup, persists that boundary, then waits for the ordinary native child.
"""
from __future__ import annotations

from contextlib import ExitStack, suppress
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mesh_runner.adapters.base import proc_stamp
from mesh_runner import headless_enrollment, launch_probe, rendezvous
from mesh_runner.interactive import read_delivery, write_delivery
from mesh_runner.lane_write_policy import LaneWritePolicy, PolicyNotApplied


def main(argv: list[str]) -> int:
    status_fd = int(argv[4])
    can_report_preparation_failure = True

    def finish_preparation():
        nonlocal can_report_preparation_failure
        can_report_preparation_failure = False

    def status(**facts):
        finish_preparation()
        os.write(status_fd, (json.dumps(facts) + '\n').encode())
        os.close(status_fd)

    try:
        return deliver(argv, status_fd, status, finish_preparation)
    except (OSError, ValueError) as exc:
        # A preparation failure proves that the native launcher was never called.
        # Once it was called, only its own result can establish that nothing ran.
        if not can_report_preparation_failure:
            raise
        reason = f'native-prepare-failed:{exc.errno}' if isinstance(exc, OSError) else 'native-prepare-invalid'
        status(launch_denied=reason)
        return 1


def deliver(argv, status_fd, status, finish_preparation) -> int:
    path, token, digest = Path(argv[1]), argv[2], argv[3]
    write_policy = None
    if argv[5] == '--':
        env = dict(os.environ)
        native = argv[6:]
    elif ((len(argv) > 8 and argv[5] == '--protected-bridge' and argv[7] == '--')
          or (len(argv) > 10 and argv[5] == '--lane-write-policy' and argv[9] == '--')):
        fd_index = 6
        if argv[5] == '--lane-write-policy':
            write_policy = LaneWritePolicy(argv[6], Path(argv[7]))
            fd_index = 8
        env_fd = int(argv[fd_index])
        if env_fd <= 2 or env_fd == status_fd:
            return 1
        with os.fdopen(env_fd, "rb") as source:
            env = json.load(source)
        native = argv[fd_index + 2:]
    else:
        return 1
    directory, key = path.parent, path.name.removesuffix('.delivery.json')
    journal = read_delivery(directory, key)
    if journal.get('token') != token or journal.get('sha256') != digest:
        status(launch_denied='native-delivery-mismatch')
        return 1

    def phase(name, **facts):
        journal.update(phase=name, **facts)
        write_delivery(directory, key, journal)

    prompt = sys.stdin.buffer.read()
    if not prompt or hashlib.sha256(prompt).hexdigest() != digest:
        # A parent that cancelled the handoff may have closed its status reader.
        with suppress(BrokenPipeError):
            status(launch_denied='native-input-incomplete')
        return 0
    phase('received')
    env.pop('_MESH_RUNNER_PROMPT_INTENT', None)
    env.pop('_MESH_RUNNER_PROMPT_SHA256', None)
    wrapper = env.pop(headless_enrollment.WRAPPER_HANDOFF, None)
    with ExitStack() as stack:
        if wrapper is not None:
            try:
                native = stack.enter_context(headless_enrollment.snapshot_argv(
                    native, wrapper, directory, guarded=write_policy is not None))
            except headless_enrollment.EnrollmentRefused as exc:
                reason = str(exc)
                phase('launch-probe-denied', launch_status='denied', launch_reason=reason)
                status(launch_denied=reason)
                return 1
        return launch(native, env, prompt, phase, status, status_fd, finish_preparation,
                      write_policy=write_policy)


def launch(native, env, prompt, phase, status, status_fd, finish_preparation, *, write_policy=None):
    helper = env.pop('_MESH_RUNNER_LAUNCH_PROBE', None)
    expect = env.pop('_MESH_RUNNER_LAUNCH_EXPECT', '')
    rv_spec = env.pop('_MESH_RUNNER_RENDEZVOUS', None)
    facts = {}
    if helper:
        # The exact native argv/env/cwd that the Popen below receives, after transport removal.
        try:
            spec = json.loads(helper)
            obs = launch_probe.observe(spec['argv'], launch_probe.build_context(native, env, os.getcwd()),
                                       version=spec['version'], write_policy=write_policy)
        except (ValueError, TypeError, KeyError, OSError):
            obs = launch_probe.unknown('invalid_request')
        if not obs.available or (expect and obs.account_ref != expect):
            reason = obs.reason if not obs.available else 'snapshot_identity_mismatch'
            phase('launch-probe-denied', launch_status=obs.status, launch_reason=reason)
            status(launch_denied=reason)
            return 1               # no native child, no prompt consumed beyond the private pipe
        facts = {'account_ref': obs.account_ref, 'quota_bucket': obs.quota_bucket,
                 'launch_fingerprint': obs.fingerprint,
                 'primary_used_percent': obs.primary_used_percent,
                 'secondary_used_percent': obs.secondary_used_percent}
    window = None
    parent_fd = None
    if rv_spec is not None:
        try:
            spec = json.loads(rv_spec, object_pairs_hook=rendezvous._object)
            if (not isinstance(spec, dict) or set(spec) != {'endpoint', 'binding', 'parent_fd'}
                    or type(spec['parent_fd']) is not int or spec['parent_fd'] <= 2
                    or spec['parent_fd'] == status_fd or not isinstance(spec['endpoint'], str)):
                raise ValueError()
            parent_fd = spec['parent_fd']
            window = rendezvous.Window(Path(spec['endpoint']), spec['binding'], parent_fd=parent_fd)
        except (ValueError, KeyError, TypeError, OSError):
            if parent_fd is not None:
                try:
                    os.close(parent_fd)
                except OSError:
                    pass
            phase('rendezvous-refused', rendezvous_outcome='invalid_window')
            status(launch_denied='rendezvous_invalid_window')
            return 1
    try:
        return supervise(native, env, prompt, phase, status, window, facts, finish_preparation,
                         write_policy=write_policy)
    finally:
        if window is not None:
            window.close()
        if parent_fd is not None:
            os.close(parent_fd)


def supervise(native, env, prompt, phase, status, window, facts, finish_preparation, *, write_policy=None):
    with tempfile.TemporaryFile() as stdin:
        stdin.write(prompt)
        stdin.seek(0)
        phase('native-exec-intent')
        finish_preparation()
        try:
            if write_policy is None:
                proc = subprocess.Popen(native, stdin=stdin, env=env)
            else:
                proc = write_policy.spawn(native, env, stdin=stdin)
        except PolicyNotApplied:
            try:
                phase('lane-policy-refused')
            finally:
                status(launch_denied='lane_write_policy_unconfirmed')
            return 1
        except OSError as exc:
            try:
                phase('native-exec-error', errno=exc.errno)
            finally:
                status(errno=exc.errno)
            return 1
        phase('native-exec-confirmed', native_pid=proc.pid, native_stamp=proc_stamp(proc.pid), **facts)
        status(exec_confirmed=True)
        if window is not None:
            outcome = window.run(proc, on_held=lambda identity: phase(
                'rendezvous-held', rendezvous_identity=identity))
            phase('rendezvous-closed', rendezvous_outcome=outcome)
        code = proc.wait()
    # Native stdout is inherited from the original Adapter log descriptor.
    # Persist the result before publishing completion evidence.
    os.fsync(1)
    os.fsync(2)
    phase('native-exited', returncode=code)
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
