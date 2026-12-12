"""Scoped, memoized GitLab reads for the Runner's review and routing checks."""

import logging
import time
import urllib.error

from .wake import ProviderUnavailable

log = logging.getLogger("mesh_runner")

GITLAB_DOWN_SECONDS = 120


class GitLabDown(Exception):
    pass


class TargetUnreadable(Exception):
    pass


GITLAB_TARGET_UNREADABLE_SECONDS = 600


class GitLabReads:
    """GitLab reads for one review evaluation: each MR or pipeline is read once. A
    network error or a 5xx means GitLab is down: it is skipped for a while (a timeout
    per target per tick otherwise). A 4xx is about that one target (outside the
    token's scope, deleted): only it is skipped, the others are read."""

    def __init__(self, runner):
        self.runner, self.memo = runner, {}

    def _read(self, kind: str, target: str) -> dict:
        key = (kind, target)
        if key not in self.memo:
            mono = time.monotonic()
            if mono < self.runner._gitlab_down_until:
                raise GitLabDown()
            if mono < self.runner._gitlab_unreadable.get(key, 0):
                raise TargetUnreadable()
            try:
                self.memo[key] = (self.runner.gitlab.get_mr(target) if kind == "mr"
                                  else self.runner.gitlab.get_pipeline(target))
            except ProviderUnavailable as e:  # an explicit provider that is not configured: this target only
                self.runner._gitlab_unreadable[key] = mono + GITLAB_TARGET_UNREADABLE_SECONDS
                log.info("%s: %s %s: %s; skipped for %ss", self.runner.agent.name, kind, target, e,
                         GITLAB_TARGET_UNREADABLE_SECONDS)
                raise TargetUnreadable() from None
            except urllib.error.HTTPError as e:
                if 400 <= e.code < 500:
                    self.runner._gitlab_unreadable[key] = mono + GITLAB_TARGET_UNREADABLE_SECONDS
                    log.info("%s: GitLab %s %s: HTTP %s; skipped for %ss", self.runner.agent.name, kind, target,
                             e.code, GITLAB_TARGET_UNREADABLE_SECONDS)
                    raise TargetUnreadable() from None
                self._down(target, f"HTTP {e.code}")
            except (OSError, ValueError) as e:     # network, timeout, a body that is not JSON
                self._down(target, type(e).__name__)
        return self.memo[key]

    def _down(self, target: str, why: str) -> None:
        self.runner._gitlab_down_until = time.monotonic() + GITLAB_DOWN_SECONDS
        log.info("%s: GitLab read %s failed (%s); GitLab skipped for %ss", self.runner.agent.name, target, why,
                 GITLAB_DOWN_SECONDS)
        raise GitLabDown() from None

    def get_mr(self, target: str) -> dict:
        return self._read("mr", target)

    def get_pipeline(self, target: str) -> dict:
        return self._read("pipeline", target)
