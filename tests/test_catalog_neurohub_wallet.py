"""Read normalized wallet observations through the installed catalog consumer's public API."""
import json
import tempfile
import unittest
from pathlib import Path

from mesh_runner.catalog import PoolObserver, iso


NOW = 1800000000
POOLS = {
    "qwen/neurohub/budget": ("alibaba", "qwen/neurohub"),
    "deepseek/neurohub/budget": ("deepseek", "deepseek/neurohub"),
    "neurohub/claude/budget": ("anthropic", "neurohub/claude"),
    "neurohub/gemini/budget": ("google", "neurohub/gemini"),
    "neurohub/kimi/budget": ("moonshot", "neurohub/kimi"),
}


class NeuroHubWalletTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "observations.json"
        self.observer = PoolObserver(observations=self.path)

    def receipt(self, pool, **changes):
        provider, account = POOLS[pool]
        record = {"provider": provider, "account_ref": account, "pool_id": pool,
                  "catalog_pool": pool, "window": "budget", "unit": "usd",
                  "status": "available", "remaining": 100, "used_fraction": None,
                  "reset_at": None, "observed_at": iso(NOW - 10),
                  "source": "neurohub_admin_receipt", "confidence": "high",
                  "max_age": 300, "error_kind": None}
        return dict(record, **changes)

    def observe(self, records, *, now=NOW, prior=None):
        self.path.write_text(json.dumps({"schema": "quota-observations/v1", "records": records}))
        return self.observer.observe(POOLS, now, prior)

    def assert_state(self, result, state, verified):
        for pool in POOLS:
            self.assertEqual((result[pool]["state"], result[pool]["verified"]), (state, verified), pool)

    def test_positive_wallet_without_cap_is_verified_without_inventing_fraction(self):
        result = self.observe([self.receipt(p) for p in POOLS])
        self.assert_state(result, "available", True)
        for entry in result.values():
            self.assertEqual(entry["source"], "neurohub_admin_receipt")
            self.assertNotIn("used_fraction", entry)
        self.assert_state(self.observer.for_report(result), "available", True)

    def test_zero_remaining_is_exhausted_even_if_status_says_available(self):
        self.assert_state(self.observe([self.receipt(p, remaining=0) for p in POOLS]), "exhausted", True)

    def test_missing_error_stale_and_incomplete_readings_are_unknown(self):
        changes = [{"status": s} for s in ("unknown", "auth_error", "network_error")]
        changes += [{"observed_at": iso(NOW - 301)}, {"observed_at": None},
                    {"observed_at": iso(NOW + 31)}, {"error_kind": "incomplete"},
                    {"status": "unknown", "error_kind": "billing_reserve_unverified"}]
        # Invalid numbers must fail closed even when a ratio is supplied.
        changes += [{"remaining": v} for v in (None, -1, True, "100", float("inf"), float("nan"))]
        changes += [{"used_fraction": v} for v in (-0.1, "0", True, float("inf"), float("nan"))]
        changes += [{"max_age": v} for v in (None, 0, -1, True, "300", float("inf"), float("nan"))]
        self.assert_state(self.observe([]), "unknown", False)
        for change in changes:
            with self.subTest(change=change):
                result = self.observe([self.receipt(p, **change) for p in POOLS])
                self.assert_state(result, "unknown", False)

    def test_missing_or_unreadable_cache_is_unknown(self):
        self.assert_state(self.observer.observe(POOLS, NOW), "unknown", False)
        for contents in ("invalid json", '{"schema":"other","records":[]}'):
            self.path.write_text(contents)
            self.assert_state(self.observer.observe(POOLS, NOW), "unknown", False)

    def test_privilege_is_bound_to_source_and_complete_pool_identity(self):
        changes = ({"source": "other"}, {"confidence": "medium"}, {"unit": "tokens"},
                   {"provider": "other"}, {"account_ref": "other"}, {"pool_id": "other"},
                   {"catalog_pool": None}, {"window": "other"})
        for change in changes:
            with self.subTest(change=change):
                self.assert_state(self.observe([self.receipt(p, **change) for p in POOLS]), "unknown", False)
        for field in ("provider", "account_ref", "pool_id", "unit", "window", "confidence"):
            with self.subTest(field=field):
                self.assert_state(self.observe([self.receipt(p, used_fraction=0.1, **{field: "other"})
                                               for p in POOLS]), "unknown", False)
        other = self.receipt(next(iter(POOLS)), catalog_pool="other/budget", pool_id="other/budget")
        self.observe([other])
        result = self.observer.observe({"other/budget"}, NOW)["other/budget"]
        self.assertEqual((result["state"], result["verified"]), ("unknown", False))

    def test_mixed_windows_keep_the_worst_applicable_window(self):
        wallet = [self.receipt(p) for p in POOLS]
        for fraction, status, expected in ((0.995, "available", "transfer"), (0.2, "exhausted", "exhausted")):
            with self.subTest(expected=expected):
                windows = [dict(r, source="provider_headers", window="1h", used_fraction=fraction,
                                status=status) for r in wallet]
                self.assert_state(self.observe(wallet + windows), expected, True)
                self.assert_state(self.observe(windows + wallet), expected, True)
        for fraction, expected in ((0.2, "available"), (0.995, "transfer")):
            self.assert_state(self.observe([self.receipt(p, used_fraction=fraction) for p in POOLS]),
                              expected, True)
        blocked = [self.receipt(p, status="exhausted", remaining=100) for p in POOLS]
        self.assert_state(self.observe(wallet + blocked), "exhausted", True)
        missing = [self.receipt(p, status="unknown") for p in POOLS]
        self.assert_state(self.observe(blocked + missing), "exhausted", True)
        self.assert_state(self.observe(missing + blocked), "exhausted", True)

    def test_positive_wallet_keeps_existing_readmission_hysteresis(self):
        old = {p: {"state": "exhausted", "source": "neurohub_admin_receipt",
                   "blocked_since": NOW - 10} for p in POOLS}
        wallet = [self.receipt(p) for p in POOLS]
        self.assert_state(self.observe(wallet, prior=old), "threshold", True)
        later = NOW + 600
        self.assert_state(self.observe([self.receipt(p, observed_at=iso(later - 10)) for p in POOLS],
                                       now=later, prior=old), "available", True)

    def test_a_missing_window_never_borrows_a_positive_wallet_or_prior_reset(self):
        wallet = [self.receipt(p) for p in POOLS]
        old = {p: {"state": "exhausted", "source": "neurohub_admin_receipt",
                   "blocked_since": NOW - 10, "reset_at": iso(NOW + 60)} for p in POOLS}
        for change in ({"status": "unknown"}, {"observed_at": iso(NOW - 301)},
                       {"account_ref": "other"}):
            windows = [self.receipt(p, **change) for p in POOLS]
            with self.subTest(change=change):
                self.assert_state(self.observe(wallet + windows), "unknown", False)
                self.assert_state(self.observe(wallet + windows, prior=old), "unknown", False)

    def test_expired_receipt_is_not_revived_by_reset_elapsed(self):
        old = {p: {"state": "exhausted", "source": "neurohub_admin_receipt",
                   "blocked_since": NOW - 1000, "reset_at": iso(NOW - 1)} for p in POOLS}
        self.assert_state(self.observe([], prior=old), "unknown", False)
        stale = [self.receipt(p, observed_at=iso(NOW - 301)) for p in POOLS]
        self.assert_state(self.observe(stale, prior=old), "unknown", False)
        elapsed = {p: {"state": "available", "source": "reset_elapsed"} for p in POOLS}
        self.assert_state(self.observe([], prior=elapsed), "unknown", False)
        self.assert_state(self.observe([self.receipt(p) for p in POOLS], prior=old), "available", True)

    def test_wallet_expires_at_its_bound_and_observer_age_limit(self):
        records = [self.receipt(p) for p in POOLS]
        self.assert_state(self.observe(records, now=NOW + 290), "available", True)
        self.assert_state(self.observe(records, now=NOW + 291), "unknown", False)
        self.observer.max_age = 5
        self.assert_state(self.observe(records), "unknown", False)


if __name__ == "__main__":
    unittest.main()
