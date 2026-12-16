# Wait for an Alertmanager resolution

The incident owner declares `wait_for on=manual` on an active `auto-incident` card
with the lead-approved `wake:manual` label and the receiver's `alert-id:<id>`
label. The exact note is:

```text
alertmanager-resolved <12-hex-alert-id> <16-hex-alertmanager-fingerprint> <startsAt>
```

Use the per-alert Alertmanager fingerprint and startsAt. Timestamps on this
wire use UTC with exactly three fractional digits, as in the Alertmanager v2
API. An ordinary manual wait has its usual comment behavior. An armed alert
wait uses the signed receipt or the existing operator controls for cancelling
or superseding the wait.

## Receiver receipt

The existing receiver authenticates the Alertmanager sender before publishing
this receipt for a matching retained incident. It validates the per-alert
`resolved` event against the incident's firing episode. A webhook's status
field alone has no authority to produce a signed receipt.

Publish a comment on the incident with one `metadata.alertmanager_resolved_v1`
object. Its six signed fields are `task_id` (full UUID), `alert_id`,
`fingerprint`, `starts_at`, `ends_at` and `status` (exactly `resolved`).
`ends_at` uses the same timestamp format and follows `starts_at`. Put the
lowercase HMAC-SHA256 hex digest in the object's seventh field, `signature`.
Sign the bytes `mesh-alertmanager-resolved-v1\n` (one literal LF), followed by
the six-field JSON object encoded in UTF-8 with sorted keys, no spaces and no
trailing newline.

Set `key_file` in `[runner.alert_resolved]` to the absolute path of the private,
owner-readable file containing the dedicated signing key as 64 lowercase hex
characters.
The producer and the Runner use the decoded 32 bytes. Keep the signing key
separate from webhook ingress credentials. Provision it through the operator's
existing private configuration channel. Without the matching key, the alert
wait stays parked.

The receipt can precede the wait or the Runner upgrade. The Runner reads
comments starting at the firing time, verifies the signature and checks that
the same Mesh wait is still active, the incident still belongs to the waiting
agent and the human gate is down. It records consumption and the wake together
in SQLite, keyed by card and alert episode. Duplicate deliveries do not grant
another wake. The wake leaves the card active for the owner to verify the
incident on its live path.
