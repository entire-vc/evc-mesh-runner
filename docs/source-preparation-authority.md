# Source preparation authority

This is a preparatory supervisor interface, not an installed operation admission.
It does not establish native runtime confinement or enable production continuation.
The operator needs separate review, release/install rights, independent observation,
normal guard recognition and an exact operation decision before activating it.

## Startup and installed provenance

`[runner].source_preparation_enabled` is a strict boolean, default `false`. A
disabled supervisor performs no source-request I/O. The former `source_preparation`
configuration field is rejected, so old static records cannot activate this path.
Changing a config file after startup does not change the held setting. Its value
is included in the existing effective-config receipt.

Install and start through the ordinary reviewed release path with preparation
disabled. Independently connect the installed release and ordinary start to the
current supervisor PID/kernel start identity, interpreter, argv digest, physical
working directory, fixed source module paths/hashes and pinned Git executable.
The observer must explain imports from that release at that start. File hashes
and a requester importing the candidate do not establish loaded-code provenance.
Any restart requires fresh observation and admission of the new instance; merely
enabling the startup setting through a restart does not preserve prior evidence.

## Exact operator channel

The private channel is `source-preparation-authority/permits.json` under the
trusted supervisor state directory. Its directory must be owned by the supervisor
uid with mode `0700`; its regular, single-link file must have that uid and mode
`0600`. Symlinks, extra links, unsafe modes, noncanonical JSON, unknown envelope
fields, more than eight permits or more than 65536 bytes fail closed. There is no
fallback to static config. The model trusts root and the cooperative supervisor;
this is not isolation from hostile processes with the same uid.

The operator runs the reviewed module as the supervisor uid. Activation reads a
canonical JSON envelope from stdin; withdrawal reads no input:

```text
python -m mesh_runner.source_authority --state-dir <trusted-state-root> activate
python -m mesh_runner.source_authority --state-dir <trusted-state-root> withdraw
```

The envelope is exactly `{"permits": [...], "version": 1}`, serialized using
`source_requests.encode` with no trailing newline. Activation replaces the whole
list; withdrawal atomically replaces it with an empty list. A safe receipt gives
only result, permit count, writes and the channel's SHA256. Provisioning validates
the envelope, permit schema/expiry and live kernel identity; the consumer performs
the full runtime, task and registry validation. This command records already
issued decisions; it cannot issue or authenticate them. A refused provisioning
attempt after file replacement may have changed the channel: inspect the channel
or withdraw and reconcile, rather than treating a generic refusal as no effects.

Each permit uses the closed schema in `source_requests._permit`: version, agent,
task, attempt, recorded path, exact canonical request digest, operation, finite
creation/expiry interval (at most 900 seconds), independent admission reference
and runtime. Apply additionally requires a separate exact `write_admission`.
Admission URLs are references, not signatures or authorization issuers.

Runtime contains exactly `process`, `interpreter`, `argv_sha256`, `cwd`, `modules`
and `git`. `process` is exactly `{"pid": <positive integer>, "start": <v2 stamp>}`;
the stamp comes from precise kernel start time. Missing/legacy start observations,
PID mismatch, PID reuse or an exited process refuse. No `ps` fallback is accepted.
The fixed module inventory now contains thirteen entries, including the operator
channel and the kernel start-time implementation. It is not a full Python memory
or dependency attestation.

The ordinary tick loads the channel before choosing a request and re-reads it
before dispatch, inside the SQL reservation and during repeated observations.
Withdrawal needs no config reload or restart. Removing or changing a permit stops
subsequent authorization checkpoints; it cannot undo completed effects or preempt
the interval between the last check and a write. The reserved observation remains
bounded to 30 seconds, with Git queries bounded to two seconds.

Private channel publication, request publication, durable claims and receipts are
explicit bounded writes. Inventory/derive/plan leave source outputs unchanged.
Interrupted claims remain terminal/incomplete and are not deleted for retry.
Source apply requires its separate write decision and reconciliation rules.
