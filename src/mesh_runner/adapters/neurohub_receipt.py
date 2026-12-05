"""Portable ACP receipt validation; no network, billing or reconciliation writes.

Implements neurohub-acp-native-usage-receipt/v1 without optional dependencies.
Returned counters retain native cache semantics and provenance. UNKNOWN and
UNSUPPORTED remain evidence records, never metered calls or implicit zeros.
This module does not enable a route or replace the transport's usage guard.
"""
from datetime import datetime
import json
import re
from uuid import UUID


SCHEMA_VERSION = "neurohub-acp-native-usage-receipt/v1"
ROUTES = frozenset(("acp/claude-sonnet-5-5-low", "acp/gemini-4-neon-low"))
COUNTERS = ("input_tokens", "output_tokens", "cache_creation_tokens", "cache_read_tokens")
REASONS = frozenset(("AWAITING_NATIVE_FINAL", "MISSING_NATIVE_USAGE", "NATIVE_USAGE_PARTIAL",
    "TIMEOUT", "RESTART", "CORRELATION_MISSING", "CORRELATION_CONFLICT",
    "SOURCE_UNAVAILABLE", "PROVIDER_USAGE_UNSUPPORTED"))
NAMESPACES = frozenset(("http_request_header", "json_completion", "sse_completion",
    "sse_event", "admin_usage_row", "admin_request"))
RECEIPT_LIMIT = 256 * 1024
_HASH = re.compile(r"[a-f0-9]{64}\Z")
_TIME = re.compile(r"\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})\Z")


class ReceiptError(ValueError):
    """Fixed diagnostics only; never include credential, response or native IDs."""


def _require(condition, code="invalid"):
    if not condition:
        raise ReceiptError("neurohub_receipt_" + code)


def _object(value, keys):
    _require(type(value) is dict and set(value) == set(keys))


def _text(value, maximum=512):
    _require(type(value) is str and 0 < len(value) <= maximum)


def _nullable_text(value):
    if value is not None:
        _text(value)


def _uuid(value):
    _text(value, 36)
    _require(str(UUID(value)) == value.lower())


def _timestamp(value):
    _require(type(value) is str and _TIME.fullmatch(value) is not None)
    return datetime.fromisoformat(value.upper().replace("Z", "+00:00"))


def _original_id(value):
    _object(value, ("namespace", "name", "value"))
    _require(type(value["namespace"]) is str and value["namespace"] in NAMESPACES)
    _text(value["name"])
    _text(value["value"])
    return (value["namespace"], value["name"], value["value"])


def _validate(value):
    _object(value, ("schema_version", "receipt_id", "execution_id", "operation_id", "revision",
        "state", "reason", "principal", "request_fingerprint", "model", "correlation",
        "usage", "native", "created_at", "updated_at"))
    _require(value["schema_version"] == SCHEMA_VERSION)
    _uuid(value["receipt_id"])
    _uuid(value["execution_id"])
    _require(value["receipt_id"].lower() != value["execution_id"].lower())
    _text(value["operation_id"], 128)
    _require(type(value["revision"]) is int and value["revision"] >= 1)
    _require(type(value["state"]) is str and value["state"] in ("UNKNOWN", "UNSUPPORTED", "COMPLETE"))
    complete = value["state"] == "COMPLETE"
    if complete:
        _require(value["reason"] is None)
    else:
        _require(type(value["reason"]) is str and value["reason"] in REASONS)
    _object(value["principal"], ("tenant_id", "caller_id"))
    for item in value["principal"].values():
        _text(item)
    _require(type(value["request_fingerprint"]) is str
        and _HASH.fullmatch(value["request_fingerprint"]) is not None)
    model = value["model"]
    _object(model, ("requested_route", "actual_model", "mapping_version"))
    _require(type(model["requested_route"]) is str and model["requested_route"] in ROUTES)
    for key in ("actual_model", "mapping_version"):
        _text(model[key]) if complete else _nullable_text(model[key])
    correlation = value["correlation"]
    _object(correlation, ("verified", "provider_execution_id", "provider_session_id",
        "provider_turn_id", "original_ids"))
    _require(type(correlation["verified"]) is bool)
    for key in ("provider_execution_id", "provider_session_id", "provider_turn_id"):
        _nullable_text(correlation[key])
    ids = correlation["original_ids"]
    _require(type(ids) is list and len(ids) <= 4096)
    identities = [_original_id(item) for item in ids]
    _require(len(identities) == len(set(identities)))
    if complete:
        _require(correlation["verified"] and (correlation["provider_execution_id"] is not None
            or (correlation["provider_session_id"] is not None
                and correlation["provider_turn_id"] is not None)))
    _object(value["usage"], COUNTERS)
    native = value["native"]
    if native is None:
        _require(not complete and all(item is None for item in value["usage"].values()))
    else:
        _object(native, ("source_ref", "source_sha256", "mapping_version", "final", "mode",
            "input_cache_relation", "paths"))
        _text(native["source_ref"])
        _text(native["mapping_version"])
        _require(type(native["source_sha256"]) is str
            and _HASH.fullmatch(native["source_sha256"]) is not None)
        _require(type(native["final"]) is bool)
        _require(type(native["mode"]) is str and native["mode"] in ("FINAL_CUMULATIVE", "UNKNOWN"))
        _require(type(native["input_cache_relation"]) is str
            and native["input_cache_relation"] in ("INCLUSIVE", "EXCLUSIVE", "UNKNOWN"))
        _object(native["paths"], COUNTERS)
        for path in native["paths"].values():
            _require(path is None or (type(path) is str and path.startswith("/")))
        if complete:
            _require(native["final"] and native["mode"] == "FINAL_CUMULATIVE"
                and native["input_cache_relation"] in ("INCLUSIVE", "EXCLUSIVE"))
    for key, count in value["usage"].items():
        _require((count is None and not complete)
            or (type(count) is int and 0 <= count < 2**53))
        if count is not None:
            _require(native is not None and native["paths"][key] is not None)
    _require(_timestamp(value["updated_at"]) >= _timestamp(value["created_at"]))


def _binding(operation_id, requested_route, execution_id):
    _text(operation_id, 128)
    _require(type(requested_route) is str and requested_route in ROUTES)
    if execution_id is not None:
        _uuid(execution_id)


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        _require(key not in result)
        result[key] = value
    return result


def _constant(_value):
    raise ReceiptError("neurohub_receipt_invalid")


def parse_receipt(raw, *, operation_id, requested_route, execution_id=None,
                  original_ids=(), previous=None):
    """Validate one bounded receipt and its binding to an already dispatched operation.

    A prior validated receipt pins identity and monotonic revisions across a restart.
    Native source references are opaque: parsing never downloads or trusts their URLs.
    No counter normalization, charging or route activation happens here.
    """
    try:
        _binding(operation_id, requested_route, execution_id)
        _require(type(raw) is bytes and len(raw) <= RECEIPT_LIMIT)
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs, parse_constant=_constant)
        _validate(value)
        _require(value["operation_id"] == operation_id
            and value["model"]["requested_route"] == requested_route)
        if execution_id is not None:
            _require(value["execution_id"] == execution_id)
        current_ids = {_original_id(item) for item in value["correlation"]["original_ids"]}
        _require(all(_original_id(item) in current_ids for item in original_ids))
        if previous is not None:
            _validate(previous)
            for key in ("receipt_id", "execution_id", "operation_id", "principal",
                        "request_fingerprint", "created_at"):
                _require(value[key] == previous[key])
            _require(value["model"]["requested_route"] == previous["model"]["requested_route"])
            for key in ("actual_model", "mapping_version"):
                if previous["model"][key] is not None:
                    _require(value["model"][key] == previous["model"][key])
            for key in ("provider_execution_id", "provider_session_id", "provider_turn_id"):
                if previous["correlation"][key] is not None:
                    _require(value["correlation"][key] == previous["correlation"][key])
            _require({_original_id(item) for item in previous["correlation"]["original_ids"]} <= current_ids)
            _require(value["revision"] >= previous["revision"]
                and _timestamp(value["updated_at"]) >= _timestamp(previous["updated_at"]))
            if value["revision"] == previous["revision"] or previous["state"] == "COMPLETE":
                _require(value == previous)
        return value
    except ReceiptError:
        raise
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        raise ReceiptError("neurohub_receipt_invalid") from None


def decode_event(raw, *, maximum=512 * 1024):
    """Preserve strict JSON semantics before a receipt becomes a Python dict."""
    def unique(pairs):
        value = {}
        for key, item in pairs:
            _require(key not in value)
            value[key] = item
        return value
    try:
        _require(maximum is None or len(raw) <= maximum)
        return json.loads(raw, object_pairs_hook=unique,
            parse_constant=lambda _: _require(False))
    except (TypeError, ValueError, RecursionError):
        raise ReceiptError("neurohub_receipt_invalid") from None


def meter_event(receipt, expected_model):
    """Normalize only the declared cache relation; retain all native evidence."""
    try:
        value = parse_receipt(json.dumps(receipt, allow_nan=False).encode(),
            operation_id=receipt["operation_id"], requested_route=receipt["model"]["requested_route"])
        _require(value["state"] == "COMPLETE", "not_complete")
        _require(value["model"]["actual_model"] == expected_model, "model_conflict")
        usage = dict(value["usage"])
        cached = usage["cache_creation_tokens"] + usage["cache_read_tokens"]
        if value["native"]["input_cache_relation"] == "INCLUSIVE":
            _require(cached <= usage["input_tokens"])
        else:
            usage["input_tokens"] += cached
        _require(usage["input_tokens"] < 2**53)
        return dict(type="model_call", request_id=value["execution_id"], meter="tokens",
            model=value["model"]["actual_model"], usage_at=value["created_at"],
            usage=usage, usage_receipt=value)
    except (TypeError, KeyError, OverflowError, RecursionError):
        raise ReceiptError("neurohub_receipt_invalid") from None


def validate_meter_event(event):
    """Reject an envelope that disagrees with its native receipt, including types."""
    try:
        _require(type(event) is dict)
        expected = meter_event(event["usage_receipt"], event["model"])
        for key, value in expected.items():
            _require(key in event)
            _require(json.dumps(event[key], sort_keys=True, allow_nan=False)
                == json.dumps(value, sort_keys=True, allow_nan=False))
        return expected
    except (TypeError, KeyError, OverflowError, RecursionError, ValueError):
        raise ReceiptError("neurohub_receipt_invalid") from None
