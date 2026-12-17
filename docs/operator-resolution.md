# Operator resolution of an unknown attempt

An attempt goes to `unknown` when the Runner cannot prove whether a prompt reached the harness
(`MANDATORY DELIVERY PENDING` on the card). It keeps the card, its checkout and its worktrees and replays
nothing until native evidence settles the delivery. That is the safe default: a prompt that may have been
accepted is never sent twice.

Driver exit, missing receipts and unchanged evidence leave the hold in place, including after a Runner
restart. While the hold is active, other lanes also wait. When the journal has already proved that a
prompt was unsent, the Runner can retry it in its original scope. If the workspaces or harness changed,
the Runner gives restored-scope recovery 15 quiet minutes before retiring that unsent intent.

| Interactive adapter | Evidence the Runner can use |
| --- | --- |
| Claude | An exact prompt receipt, or a single matching `UserPromptSubmit` followed by a matching `Stop` or `StopFailure` and a readable result from that session's transcript. |
| Codex | An exact prompt receipt, or a matching native turn notification and rollout with a readable terminal result. Recovery also supports a session-bound, typed failure with matching rollout and prompt evidence. |

Both adapters can prove non-delivery from their token- and digest-bound journal before the send.
An accepted journal alone leaves the end of the turn unresolved. For Claude, an exact accepted
journal and the Runner's own checkout-loss stop together establish delivery and settlement.
A terminal startup refusal or a typed pre-paste busy timeout can exclude that launch from the work
START CAP. Earlier working turns still count.

## Ending the attempt

Write one file on the Runner host, named by the attempt id, with the reason on its first line:

```
mkdir -p ~/.mesh-runner/resolve.d
echo "Operator: harness refused by the provider, the prompt was never taken" \
  > ~/.mesh-runner/resolve.d/<attempt id>
```

For an active hold, find the attempt ID in `status.json` (`attempts[].id` with
`prompt_delivery.resolution_required`). For a hold after checkout loss, use the exact attempt ID in
the operator alert. Both kinds of attempt are recorded in `runner.sqlite`.

On its next pass the Runner that owns an `unknown` attempt:

1. archives the unconsumed prompt intent in the mark `operator_resolved_intent:<attempt id>`;
2. ends the attempt as `completed` with the note `operator resolution: <reason>`, releasing the Mesh
   checkout, the capacity gate and the worktrees;
3. writes `OPERATOR RESOLUTION` with the reason on the card and the event `operator_resolution`;
4. removes the token.

For a terminal attempt, the Runner archives the outbox, records `operator_resolution` and removes the
token. The terminal state and its original note remain in the attempt history.

The card, still assigned and in a working status, starts in a new attempt. The pending prompt is not
replayed.

## Archiving an unsent Pi delivery on an aborted attempt

The Runner host operator can request archival of one intent after the source task is done. Use
`mesh-runner archive-terminal-delivery --config <runner.toml> --agent <lane> --attempt <uuid>
--request-id <new-uuid> --approval-task <ops-task-uuid> --approval-author <owner-uuid>` to inspect
the current preimage. Use the actual Runner owner's Mesh author ID. The command prints digests
and the exact approval line for the owner to publish on the operations task.

Once that owner has published the line, repeat with
`--approval-comment <comment-uuid> --expected-sha256 <approved-digest>` to publish the five-minute
request. Run the command on a release with this option installed. Only the owning tick consumes
the request. It checks the Mesh comment and the closed source task, native process exit and the
provider-unavailable verdict on the original intent log. State, attempt bindings, history, wait
and evidence must match the approved preimage. The CAS archives the complete preimage and adds
one event while preserving the original outcome and other wait entries.

Use the same config, lane, attempt and request ID with `--receipt` to read the result. If the
request expires before application, a new request ID needs its own approval line. After a successful
receipt, check the installed Runner's pending classifications and the preserved attempt history.

## Resuming a paid NeuroHub answer

When a NeuroHub turn returns an answer without a Mesh outcome, the Runner posts the answer
and its receipt and enters the `neurohub-result` wait. Close the card to accept the result.
To request a follow-up, write a reason in the same `resolve.d/<attempt id>` file. The Runner
consumes it and makes the existing session ready with that reason.

## When a token applies

- The file must be a regular file with a reason on its first line.
- The process group must have ended before the Runner consumes the token.
- The token applies to an attempt in `unknown`, a `neurohub-result` wait, or a terminal interactive attempt
  whose unresolved delivery still blocks admission. A terminal attempt needs verified evidence that its native writer stopped.
- If an interactive Claude delivery journal is unavailable, the Runner verifies writer absence using the launch
  UUID stored in the prompt intent. A conflicting journal identity leaves the hold in place.
