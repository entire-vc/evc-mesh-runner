"""One TLS record for the headers and a small bytes body of an HTTPS request.

``http.client`` sends the header block and the body with two ``send`` calls. On some direct egress paths the
separate body segment after the TLS handshake is sometimes lost (in 600 POSTs per variant the separate
form hung 13 times, headers+body in one write 0 times). For a bounded ``bytes`` body both parts go out in one write.

Nothing else changes: same bytes on the wire, TLS/SNI/certificate checks, proxy handling, redirect policy,
timeouts and retries stay with the caller. The one proxy addition is the explicit opt-in route for main Mesh
(``main_route``): absent or disabled activation leaves the caller's proxy policy exactly as it was. File objects, iterables, chunked bodies, GET and bodies above
``COALESCE_MAX`` take the stock ``http.client`` path.
"""
from __future__ import annotations

import urllib.error
import urllib.parse
import urllib.request

from . import main_route
from . import observation_budget as budget

COALESCE_MAX = 64 * 1024        # the memory bound of the extra copy


class CoalesceSendMixin:
    """For an ``http.client.HTTPSConnection`` subclass: ``headers + body`` in a single ``send``."""

    def _send_output(self, message_body=None, encode_chunked=False):
        if (type(message_body) is not bytes or not message_body or encode_chunked
                or len(message_body) > COALESCE_MAX or self._method == "GET"):
            return super()._send_output(message_body, encode_chunked)
        self._buffer.extend((b"", b""))
        msg = b"\r\n".join(self._buffer)
        del self._buffer[:]
        self.send(msg + message_body)


class CoalescingHTTPSConnection(CoalesceSendMixin, budget.GuardedHTTPSConnection):
    """Also guarded: inside an observation the watchdog can shut its socket (``observation_budget.urlopen``)."""


class CoalescingHTTPSHandler(urllib.request.HTTPSHandler):
    def https_open(self, req):
        return self.do_open(CoalescingHTTPSConnection, req, context=self._context)


SENSITIVE_REDIRECT_HEADERS = frozenset({
    "authorization",
    "proxy-authorization",
    "x-agent-key",
    "x-operator-signature",
    "x-mesh-signature",
    "x-native-signature",
    "x-runner-token",
    "x-mesh-checkout-token",
    "job-token",
    "private-token",
    "x-api-key",
    "cookie",
})


def _origin_of(url: str) -> tuple[str, str, int | None]:
    parts = urllib.parse.urlsplit(url)
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower()
    try:
        port = parts.port
    except ValueError:
        return (scheme, host, -1)
    if port is None:
        if scheme == "https":
            port = 443
        elif scheme == "http":
            port = 80
    return (scheme, host, port)


def _strip_sensitive_headers(req: urllib.request.Request) -> None:
    for header_map in (req.headers, req.unredirected_hdrs):
        for name in [k for k in header_map if k.lower() in SENSITIVE_REDIRECT_HEADERS]:
            del header_map[name]


class SafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse HTTPS->HTTP downgrades and strip auth headers on cross-origin redirects."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        orig_origin = _origin_of(req.full_url)
        target_origin = _origin_of(newurl)
        if target_origin[0] not in ("http", "https"):
            raise urllib.error.HTTPError(
                newurl,
                code,
                f"Refusing unsafe redirect scheme: {newurl}",
                headers,
                fp,
            )
        if orig_origin[0] == "https" and target_origin[0] != "https":
            raise urllib.error.HTTPError(
                newurl,
                code,
                f"Refusing HTTPS redirect downgrade: {newurl}",
                headers,
                fp,
            )
        new_req = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new_req is None:
            return None
        if target_origin != orig_origin:
            _strip_sensitive_headers(new_req)
        return new_req


def _has_redirect_handler(handlers: tuple[object, ...]) -> bool:
    return any(
        isinstance(h, urllib.request.HTTPRedirectHandler)
        or (isinstance(h, type) and issubclass(h, urllib.request.HTTPRedirectHandler))
        for h in handlers
    )


def build_opener(*handlers) -> urllib.request.OpenerDirector:
    """``urllib.request.build_opener`` with the coalescing HTTPS handler in place of the stock one.

    The caller's proxy policy (none given: the environment's; ``ProxyHandler({})``: no proxy) is kept for
    every origin; only main Mesh additionally honours the explicit route activation (``main_route``).
    """
    extra = () if _has_redirect_handler(handlers) else (SafeRedirectHandler(),)
    return urllib.request.build_opener(
        *main_route.with_route(handlers),
        *extra,
        budget.GuardedHTTPHandler(),
        CoalescingHTTPSHandler(),
    )


_default = None
_safe_default = None


def urlopen(req, timeout=None):
    """Drop-in for ``urllib.request.urlopen(req, timeout=...)`` (default handlers, env proxies, redirects)."""
    global _default
    if _default is None:
        _default = build_opener()
    if timeout is None:
        return _default.open(req)
    return _default.open(req, timeout=timeout)


def safe_urlopen(req, timeout=None):
    """Stock ``urllib.request.urlopen`` guarded by ``SafeRedirectHandler``."""
    global _safe_default
    if _safe_default is None:
        _safe_default = urllib.request.build_opener(SafeRedirectHandler())
    if timeout is None:
        return _safe_default.open(req)
    return _safe_default.open(req, timeout=timeout)
