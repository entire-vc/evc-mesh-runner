# Source preparation authority

The source preparation operation has been removed from Runner. The legacy
`source_preparation_enabled` value remains in configuration receipts for
compatibility. Supervisor startup provenance still attests the live runtime
modules and requires this value to be `false`.
