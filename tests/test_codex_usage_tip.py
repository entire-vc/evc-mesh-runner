"""Codex's /usage advice is informational, even when the terminal wraps it."""
import textwrap
import unittest

from mesh_runner.tui_driver import Driver


USAGE_TIP = ("└ Tip: When signed in with ChatGPT, use /usage to check your account usage "
             "and access available usage limit resets.")
COMPOSER = "\n\n› Ask Codex to do anything\n  ? for shortcuts\n"


class CodexUsageTip(unittest.TestCase):
    def screens(self):
        yield USAGE_TIP
        yield USAGE_TIP.removeprefix("└ ") + COMPOSER
        for width in (40, 60, 80):
            yield textwrap.fill(USAGE_TIP, width=width, subsequent_indent="  ") + COMPOSER
        # A wrap can occur at any word, including between "usage" and "limit".
        words = USAGE_TIP.split()
        for split in range(1, len(words)):
            yield " ".join(words[:split]) + "\n  " + " ".join(words[split:]) + COMPOSER

    def test_usage_advice_is_not_a_fatal_banner(self):
        for screen in self.screens():
            with self.subTest(screen=screen):
                self.assertEqual(Driver.banner(screen), "")

    def test_usage_advice_does_not_hide_real_failures(self):
        for failure in ("You've hit your usage limit. Resets at 12:00.",
                        "Usage limit reached · resets at 12pm",
                        "⚠ weekly limit: 0% left · resets at 14:10 · /status",
                        "Not logged in · Please run /login",
                        "Please run codex login"):
            for screen in (failure + "\n" + USAGE_TIP + COMPOSER,
                           USAGE_TIP + "\n" + failure + COMPOSER,
                           USAGE_TIP + " " + failure + COMPOSER):
                with self.subTest(screen=screen):
                    self.assertIn(failure, Driver.banner(screen))

    def test_remaining_quota_is_still_informational(self):
        for remaining in (1, 25, 100):
            self.assertEqual(Driver.banner(USAGE_TIP + "\n"
                             f"weekly limit: {remaining}% left · resets at 14:10 · /status" + COMPOSER), "")

    def test_wrapped_tip_does_not_expand_the_banner_scan_into_history(self):
        screen = ("Not logged in · Please run /login\nEarlier output\n"
                  + textwrap.fill(USAGE_TIP, width=40, subsequent_indent="  ") + COMPOSER)
        self.assertEqual(Driver.banner(screen), "")
