# Consented owner result receiver

`shared_result` is a separate receiver protocol. It consumes an immutable export authorized for
the exact receiver and task. It does not grant source project access or change the existing
`result` observer. A rejected result stays rejected; missing authorization never becomes approval.

## Configuration and prerequisites

The following `[runner]` options are strict booleans and all default to `false`:

```toml
[runner]
shared_result_waits = false
shared_result_wait_prompts = false
shared_result_native_readback = false
shared_result_native_readback_prompts = false
```

`shared_result_waits` enables typed receipt handling. `shared_result_wait_prompts` additionally
allows prompt exposure after a positive, strictly validated API capability response. Enable prompt
exposure only with the matching MCP tools installed and exposed. A missing, disabled or malformed
capability response suppresses the command. The default configuration makes no capability request.

Native continuation additionally needs `shared_result_native_readback`, a positive separate
readback capability and explicit readback consent for the exact original committed release.
`shared_result_native_readback_prompts` exposes explanatory guidance only after both protocol
negotiations succeed. Readback is a Runner operation, never a turn command or another READY event.
The original delivery endpoint cannot transfer a release to a newer checkout generation.

These flags do not install API/MCP components, provision authority, obtain owner consent or
authorize changes to a live lane. Such changes require their own installation plan and gates.

## Receipt and content handling

The typed outcome must contain the strict accepted receipt and approved binding. The Runner reads
only the receiver's wait endpoint, persists a single claim intent, seals the manifest, then requests
a freshly authorized release. Session, checkout generation, authorization epoch and the immutable
binding must match. Recovery reuses the logical intent but uses a fresh physical delivery request.

Before local acceptance, every envelope field, manifest entry and attachment is validated.
Canonical JSON uses recursive ASCII keys, UTF-8 strings and exact signed 64-bit integers, without
float conversion or Unicode normalization. Content is limited to eight files and one MiB of actual
bytes. Canonical base64, content size, SHA-256, safe basenames and MIME types are checked together.
Runtime status projections contain identifiers and bindings only.

The API owns the authorization and globally unique release ledger. Local durable marks prevent
duplicate acceptance within the receiver Store; they do not replace the server ledger or prove
that a live deployment enforces it.

## Native continuation and recovery

After READY, the original committed release identifiers and seal survive checkout release. Before
acquiring another checkout, the Runner discovers separate consent and writes a metadata handoff
for the same native session, harness, task and turn. The original receiver assignment generation
comes from the authenticated consent policy and the API's immutable original wait provenance.
Current assignment data cannot reconstruct missing provenance.

After ordinary admission, the Runner requests readback under the fresh live checkout. Every
physical request has a new UUID idempotency key and performs fresh authorization. Original release
metadata and all returned bytes are checked again. A one-use in-process permit binds that response
to the final prompt digest, durable prompt intent and current checkout immediately before spawn.
Persisted bytes or a previous permit cannot authorize recovery after restart.

A crash after acquisition or an admission hold may leave the metadata handoff for recovery. A new
attempt repeats discovery and authorization. A durable journal proving that native input never
started permits retirement of that old prompt intent before fresh readback. An ambiguous send,
changed native session, missing provenance, changed consent, disabled capability or mismatched
checkout holds continuation. Unknown native acceptance is never retried from cached prompt bytes.

Safe terminal responses carry only state and identifiers. They never include content or imply
approval. There is no fallback to source reads, generic wait resolution, comments, card completion
or another observer kind. Disabling the feature holds its pending continuations without changing
legacy observers.

The protocol fixtures and local lifecycle tests use synthetic data. They establish consumer
behavior, not API authorization, an installed observer or isolation of an actual runtime.
