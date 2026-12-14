import base64
import http.client
import http.server
import io
import json
import os
import threading
import unittest
import unittest.mock
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
import urllib.request
import urllib.response

from mesh_runner import coalesced_http
from mesh_runner.mesh import MeshClient, MeshError, SafeRedirectHandler


class Opener:
    def __init__(self):
        self.req = None

    def __call__(self, req, timeout=None):
        self.req = req
        return io.BytesIO(json.dumps({"ok": True}).encode())


class BasicAuth(unittest.TestCase):
    def test_basic_auth_rides_in_authorization_beside_the_agent_key(self):
        op = Opener()
        MeshClient("https://mesh.example", "agent-key", opener=op, basic_auth="user:pa:ss").request("GET", "/x")
        headers = {k.lower(): v for k, v in op.req.header_items()}
        self.assertEqual(headers["x-agent-key"], "agent-key")
        self.assertEqual(headers["authorization"], "Basic " + base64.b64encode(b"user:pa:ss").decode())

    def test_no_basic_auth_no_authorization_header_and_repr_hides_secrets(self):
        op = Opener()
        c = MeshClient("https://mesh.example", "agent-key", opener=op)
        c.request("GET", "/x")
        self.assertNotIn("authorization", {k.lower() for k, _ in op.req.header_items()})
        self.assertNotIn("agent-key", repr(c))


class CompleteVCSLinks(unittest.TestCase):
    def test_checkout_scope_keeps_visible_links_from_incomplete_responses(self):
        link = {"link_type": "pr", "status": "open", "url": "https://git.example/g/app/-/merge_requests/7"}
        for response, links, complete in [
            ({"vcs_links": []}, [], True),
            ({"items": [], "has_more": False, "total_count": 0}, [], True),
            ({"items": [link], "total_count": 1}, [link], True),
            ({"items": [link], "total_count": 9}, [link], False),
            ({"vcs_links": [link], "next_cursor": "page2"}, [link], False),
            ({"items": [link], "total_pages": 2}, [link], False),
            ({"vcs_links": [link, None]}, [link], False),
            ({"unexpected": []}, [], False),
            (None, [], False),
        ]:
            with self.subTest(response=response):
                client = MeshClient("https://mesh.example", "k",
                                    opener=lambda req, timeout: io.BytesIO(json.dumps(response).encode()))
                self.assertEqual(client.vcs_links_for_checkout("task"), (links, complete))


class DecisionInboxPages(unittest.TestCase):
    def client(self, pages):
        requests = []

        def open_page(req, timeout=None):
            requests.append(parse_qs(urlsplit(req.full_url).query))
            page = next(pages)
            if isinstance(page, int):
                raise HTTPError(req.full_url, page, "inbox unavailable", {}, io.BytesIO(b"{}"))
            return io.BytesIO(json.dumps(page).encode())

        return MeshClient("https://mesh.example", "k", opener=open_page), requests

    def test_reads_past_two_full_pages_and_accepts_a_full_terminal_page(self):
        items = [{"id": str(i)} for i in range(300)]
        client, requests = self.client(iter([
            {"items": items[:100], "next_cursor": "next/one="},
            {"items": items[100:200], "next_cursor": "next+two"},
            {"items": items[200:], "next_cursor": None},
        ]))
        inbox = client.decision_requests()
        self.assertEqual(inbox.items, items)
        self.assertTrue(inbox.complete)
        self.assertEqual(requests, [
            {"state": ["open"], "limit": ["100"]},
            {"state": ["open"], "limit": ["100"], "cursor": ["next/one="]},
            {"state": ["open"], "limit": ["100"], "cursor": ["next+two"]},
        ])

    def test_legacy_page_is_complete_only_below_its_limit(self):
        for count, complete in [(99, True), (100, False), (200, False)]:
            with self.subTest(count=count):
                items = [{"id": str(i)} for i in range(count)]
                client, requests = self.client(iter([{"items": items}]))
                inbox = client.decision_requests(limit=300 if count == 200 else 100)
                self.assertEqual(inbox.items, items)
                self.assertIs(inbox.complete, complete)
                self.assertEqual(len(requests), 1)

    def test_lost_continuation_does_not_return_a_complete_inbox(self):
        for second in (503, {"items": []}, {"items": [{"id": "r2"}], "next_cursor": "next"}):
            with self.subTest(second=second):
                first = {"items": [{"id": "r1"}], "next_cursor": "next"}
                client, requests = self.client(iter([first, second]))
                with self.assertRaises(MeshError):
                    client.decision_requests(limit=1)
                self.assertEqual(len(requests), 2)


class MoveSource(unittest.TestCase):
    def test_desk_answer_records_the_decision_through_the_server_transaction(self):
        op = Opener()
        client = MeshClient("https://mesh.example", "k", opener=op)
        client.answer_decision("r1", "ship", comment_id="c1")
        self.assertEqual(op.req.method, "POST")
        self.assertEqual(op.req.full_url, "https://mesh.example/api/v1/decision-requests/r1/answer")
        self.assertEqual(json.loads(op.req.data), {"answer": "ship"})
        self.assertIn("idempotency-key", {k.lower() for k, _ in op.req.header_items()})

    def test_move_declares_the_runner_as_producer(self):
        op = Opener()
        MeshClient("https://mesh.example", "k", opener=op).move("t1", "s1", expected_version=3,
                                                                 expected_status_id="s0")
        self.assertTrue(op.req.full_url.endswith("/tasks/t1/move"))
        self.assertEqual(json.loads(op.req.data), {"status_id": "s1", "source": "mesh-runner",
                                                   "expected_version": 3, "expected_status_id": "s0"})


class Flaky:
    def __init__(self, fails):
        self.fails, self.calls = fails, 0

    def __call__(self, req, timeout=None):
        self.calls += 1
        if self.calls <= self.fails:
            raise TimeoutError("timed out")
        return io.BytesIO(b'{"ok": true}')


class TransportRetry(unittest.TestCase):
    def setUp(self):
        import mesh_runner.mesh as m
        self._d, m.GET_RETRY_DELAYS = m.GET_RETRY_DELAYS, (0, 0)
        self._m = m

    def tearDown(self):
        self._m.GET_RETRY_DELAYS = self._d

    def test_get_survives_two_transport_failures(self):
        op = Flaky(2)
        self.assertEqual(MeshClient("https://m", "k", opener=op).request("GET", "/x"), {"ok": True})
        self.assertEqual(op.calls, 3)

    def test_get_gives_up_after_three_attempts(self):
        op = Flaky(9)
        with self.assertRaises(self._m.MeshError):
            MeshClient("https://m", "k", opener=op).request("GET", "/x")
        self.assertEqual(op.calls, 3)

    def test_write_is_never_repeated(self):
        op = Flaky(9)
        with self.assertRaises(self._m.MeshError):
            MeshClient("https://m", "k", opener=op).request("POST", "/x", {})
        self.assertEqual(op.calls, 1)




class RateLimited:
    def __init__(self, n, retry_after="1"):
        self.n, self.calls, self.ra = n, 0, retry_after

    def __call__(self, req, timeout=None):
        import urllib.error
        from email.message import Message
        self.calls += 1
        if self.calls <= self.n:
            h = Message()
            if self.ra is not None:
                h["Retry-After"] = self.ra
            raise urllib.error.HTTPError(req.full_url, 429, "Too Many Requests", h,
                                         io.BytesIO(b'{"message": "Rate limit exceeded"}'))
        return io.BytesIO(b'{"ok": true}')


class RateLimitRetry(unittest.TestCase):
    def setUp(self):
        import mesh_runner.mesh as m
        self.m, self.slept = m, []
        p = unittest.mock.patch("mesh_runner.mesh.time.sleep", self.slept.append)
        p.start()
        self.addCleanup(p.stop)

    def test_two_429_then_ok_honours_retry_after_for_get_and_post(self):
        for method in ("GET", "POST"):
            op = RateLimited(2, "3")
            self.assertEqual(MeshClient("https://m", "k", opener=op).request(method, "/x", {} if method == "POST" else None),
                             {"ok": True})
            self.assertEqual(op.calls, 3)
        self.assertTrue(all(3 <= s < 4 for s in self.slept))

    def test_always_429_raises_with_endpoint_and_retry_after(self):
        op = RateLimited(99, "50")
        with self.assertRaises(self.m.MeshError) as cm:
            MeshClient("https://m", "k", opener=op).request("GET", "/tasks/abc/wake")
        self.assertEqual(op.calls, 1 + self.m.RATE_LIMIT_RETRIES)
        self.assertIn("GET /tasks/abc/wake", str(cm.exception))
        self.assertEqual(cm.exception.retry_after, 50.0)
        self.assertTrue(all(s < 30 + 6 for s in self.slept))   # capped at 30s + jitter

    def test_missing_header_uses_default(self):
        op = RateLimited(1, None)
        MeshClient("https://m", "k", opener=op).request("GET", "/x")
        self.assertGreaterEqual(self.slept[0], self.m.RATE_LIMIT_DEFAULT_SLEEP)

    def test_huge_or_infinite_retry_after_stays_capped(self):
        for ra in ("3600", "inf"):
            self.slept.clear()
            op = RateLimited(99, ra)
            with self.assertRaises(self.m.MeshError):
                MeshClient("https://m", "k", opener=op).request("GET", "/x")
            self.assertTrue(all(s <= 30 * 1.1 + 0.5 for s in self.slept), self.slept)

    def test_write_without_retry_after_is_not_repeated(self):
        op = RateLimited(1, None)
        with self.assertRaises(self.m.MeshError):
            MeshClient("https://m", "k", opener=op).request("POST", "/x", {})
        self.assertEqual(op.calls, 1)

    def test_429_does_not_spend_transport_budget(self):
        rl = RateLimited(1, "1")
        seq = []

        def opener(req, timeout=None):
            seq.append(1)
            if len(seq) == 1:
                return rl(req)
            if len(seq) <= 3:
                raise TimeoutError("t")
            return io.BytesIO(b'{"ok": true}')
        self.assertEqual(MeshClient("https://m", "k", opener=opener).request("GET", "/x"), {"ok": True})
        self.assertEqual(len(seq), 4)

    def test_http_date_retry_after_is_honoured_and_garbage_ignored(self):
        import datetime, email.utils
        when = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=20)
        op = RateLimited(1, email.utils.format_datetime(when, usegmt=True))
        MeshClient("https://m", "k", opener=op).request("POST", "/x", {})
        self.assertTrue(10 <= self.slept[0] <= 30 * 1.1 + 0.5, self.slept)
        self.assertIsNone(self.m._parse_retry_after("soon"))
        self.assertEqual(self.m._parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT"), 0.0)


class Recording:
    """Opener that records every request; the first ``lose`` sends lose their response."""
    def __init__(self, lose=0):
        self.lose, self.reqs = lose, []

    def __call__(self, req, timeout=None):
        self.reqs.append(req)
        if len(self.reqs) <= self.lose:
            raise TimeoutError("timed out")          # the server may have applied it; the answer is gone
        return io.BytesIO(b'{"ok": true}')


class SessionReportIdempotencyKey(unittest.TestCase):
    def key(self, req):
        return req.get_header("Idempotency-key")

    def test_repeat_after_a_lost_response_carries_the_same_key(self):
        import mesh_runner.mesh as m
        op = Recording(lose=3)                       # the send and both same-key repeats lose their answer
        c = MeshClient("https://m", "k", opener=op)
        with unittest.mock.patch("mesh_runner.mesh.time.sleep", lambda s: None):
            with self.assertRaises(m.MeshError):
                c.session_report("t1", 100, 5, "model-a", 0.01, report_id="attempt-1:1")
            c.session_report("t1", 100, 5, "model-a", 0.01, report_id="attempt-1:1")
        self.assertEqual(len(op.reqs), 4)
        self.assertEqual(len({self.key(r) for r in op.reqs}), 1)
        k1, k2 = (self.key(r) for r in op.reqs[2:])
        self.assertTrue(k1)
        self.assertEqual(k1, k2)
        self.assertEqual(str(__import__("uuid").UUID(k1)), k1)       # a UUID
        self.assertEqual(op.reqs[0].data, op.reqs[1].data)            # the same report, byte for byte

    def test_another_report_gets_another_key(self):
        op = Recording()
        c = MeshClient("https://m", "k", opener=op)
        c.session_report("t1", 100, 5, "model-a", 0.01, report_id="attempt-1:1")
        c.session_report("t1", 100, 5, "model-a", 0.01, report_id="attempt-1:2")
        c.session_report("t1", 100, 5, "model-a", 0.01, report_id="attempt-2:1")
        keys = [self.key(r) for r in op.reqs]
        self.assertEqual(len(set(keys)), 3)

    def test_rate_limited_repeat_resends_the_same_key(self):
        slept = []
        with unittest.mock.patch("mesh_runner.mesh.time.sleep", slept.append):
            op = RateLimited(1, "0")
            seen = []
            orig = op.__call__
            c = MeshClient("https://m", "k", opener=lambda req, timeout=None: (seen.append(req), orig(req, timeout))[1])
            c.session_report("t1", 1, 1, "m", 0.0, report_id="attempt-1:1")
        self.assertEqual(len(seen), 2)
        self.assertEqual(self.key(seen[0]), self.key(seen[1]))

    def test_without_a_report_id_no_key_is_sent(self):
        op = Recording()
        MeshClient("https://m", "k", opener=op).session_report("t1", 1, 1, "m", 0.0)
        self.assertIsNone(self.key(op.reqs[0]))



class CommentPages:
    """Opener serving ``n`` comments one minute apart, Mesh-style: pages oldest-first, ``total_pages``."""
    def __init__(self, n, page_size):
        import datetime as dt
        base = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        self.comments = [{"id": f"c{i}", "created_at": (base + dt.timedelta(minutes=i)).isoformat()}
                         for i in range(n)]
        self.page_size, self.pages = page_size, []

    def __call__(self, req, timeout=None):
        import urllib.parse
        q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(req.full_url).query))
        n = int(q["page"])
        self.pages.append(n)
        chunk = self.comments[(n - 1) * self.page_size:n * self.page_size]
        total = max(1, -(-len(self.comments) // self.page_size))
        return io.BytesIO(json.dumps({"items": chunk, "total_pages": total}).encode())


class CommentsSince(unittest.TestCase):
    def test_reads_back_from_the_last_page_until_before_the_cutoff_however_long_the_history(self):
        op = CommentPages(25_000, 100)                   # 250 pages: past the whole-history reader's bound
        got = MeshClient("https://m", "k", opener=op).comments_since("t1", op.comments[24_850]["created_at"])
        self.assertEqual([c["id"] for c in got], [f"c{i}" for i in range(24_850, 25_000)])
        self.assertEqual(op.pages, [1, 250, 249])         # the first page for the count, then two from the end

    def test_a_cutoff_older_than_the_card_reads_every_page(self):
        op = CommentPages(250, 100)
        got = MeshClient("https://m", "k", opener=op).comments_since("t1", "2025-12-31T00:00:00Z")
        self.assertEqual(len(got), 250)
        self.assertEqual(op.pages, [1, 3, 2])             # page 1 is read once

    def test_a_cutoff_inside_the_first_page_of_a_short_card(self):
        op = CommentPages(30, 100)
        got = MeshClient("https://m", "k", opener=op).comments_since("t1", op.comments[20]["created_at"])
        self.assertEqual([c["id"] for c in got], [f"c{i}" for i in range(20, 30)])
        self.assertEqual(op.pages, [1])


class _CaptureServer:
    def __init__(self, handler_cls):
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
        self.port = self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


class SafeRedirectTests(unittest.TestCase):
    def setUp(self):
        coalesced_http._default = None
        self.env_patch = unittest.mock.patch.dict(os.environ, {"NO_PROXY": "127.0.0.1,localhost"})
        self.env_patch.start()

    def tearDown(self):
        self.env_patch.stop()
        coalesced_http._default = None

    def test_cross_origin_302_and_307_strip_sensitive_headers_but_same_origin_keeps_them(self):
        target_hits = []
        same_origin_hits = []

        class TargetHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                target_hits.append({k.lower(): v for k, v in self.headers.items()})
                body = json.dumps({"ok": True}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        with _CaptureServer(TargetHandler) as target:
            class SourceHandler(http.server.BaseHTTPRequestHandler):
                def do_GET(self):
                    if "/r302" in self.path:
                        self.send_response(302)
                        self.send_header("Location", f"http://127.0.0.1:{target.port}/landed")
                        self.end_headers()
                    elif "/r307" in self.path:
                        self.send_response(307)
                        self.send_header("Location", f"http://127.0.0.1:{target.port}/landed")
                        self.end_headers()
                    elif "/same" in self.path:
                        self.send_response(302)
                        self.send_header("Location", f"http://127.0.0.1:{self.server.server_port}/final")
                        self.end_headers()
                    else:
                        same_origin_hits.append({k.lower(): v for k, v in self.headers.items()})
                        body = json.dumps({"ok": True}).encode()
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)

                def log_message(self, *args):
                    pass

            with _CaptureServer(SourceHandler) as source:
                client = MeshClient(f"http://127.0.0.1:{source.port}", "agent-secret")
                for path in ("/r302", "/r307"):
                    res = client.request(
                        "GET",
                        path,
                        headers={
                            "Private-Token": "glpat-secret",
                            "X-Api-Key": "api-secret",
                            "Cookie": "session=secret",
                            "X-Custom-Keep": "visible",
                        },
                    )
                    self.assertEqual(res, {"ok": True})

                # Also verify unredirected_hdrs + Authorization header stripping directly via coalesced_http.urlopen
                req = urllib.request.Request(
                    f"http://127.0.0.1:{source.port}/r302",
                    headers={
                        "authorization": "Bearer top-secret",
                        "x-agent-key": "agent-secret",
                        "private-token": "glpat-secret",
                        "x-api-key": "api-secret",
                        "cookie": "c=1",
                        "X-Keep": "ok",
                    },
                )
                req.add_unredirected_header("X-Agent-Key", "unredirected-secret")
                with coalesced_http.urlopen(req, timeout=5) as resp:
                    self.assertEqual(json.loads(resp.read()), {"ok": True})

                same_res = client.request(
                    "GET",
                    "/same",
                    headers={"Private-Token": "glpat-same", "Cookie": "c=same"},
                )
                self.assertEqual(same_res, {"ok": True})

        self.assertEqual(len(target_hits), 3)
        for hdrs in target_hits:
            for sensitive in ("x-agent-key", "private-token", "authorization", "x-api-key", "cookie"):
                self.assertNotIn(sensitive, hdrs)
        self.assertEqual(target_hits[0]["x-custom-keep"], "visible")
        self.assertEqual(target_hits[2]["x-keep"], "ok")

        self.assertEqual(len(same_origin_hits), 1)
        self.assertEqual(same_origin_hits[0]["x-agent-key"], "agent-secret")
        self.assertEqual(same_origin_hits[0]["private-token"], "glpat-same")
        self.assertEqual(same_origin_hits[0]["cookie"], "c=same")

    def test_https_to_http_downgrade_refused_without_contacting_http_target(self):
        downgrade_hits = []

        class TargetHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                downgrade_hits.append(self.path)
                self.send_response(200)
                self.end_headers()

            def log_message(self, *args):
                pass

        with _CaptureServer(TargetHandler) as target:
            hdrs = http.client.HTTPMessage()
            hdrs["Location"] = f"http://127.0.0.1:{target.port}/leak"

            class StubHTTPS(urllib.request.HTTPSHandler):
                def https_open(self, req):
                    resp = urllib.response.addinfourl(io.BytesIO(b""), hdrs, req.full_url, code=302)
                    resp.msg = "Found"
                    return resp

            opener = coalesced_http.build_opener(urllib.request.ProxyHandler({}), StubHTTPS())
            req = urllib.request.Request(
                "https://mesh.example/start",
                headers={"X-Agent-Key": "secret", "Private-Token": "tok"},
            )
            with self.assertRaises(HTTPError) as ctx:
                opener.open(req, timeout=5)
            ctx.exception.close()
            self.assertEqual(ctx.exception.code, 302)

            # Direct unit check on handler method as well.
            direct_handler = SafeRedirectHandler()
            with self.assertRaises(HTTPError) as ctx2:
                direct_handler.redirect_request(
                    req, io.BytesIO(b""), 307, "Temporary Redirect", hdrs, f"http://127.0.0.1:{target.port}/leak"
                )
            ctx2.exception.close()
            with self.assertRaises(HTTPError) as ctx3:
                direct_handler.redirect_request(
                    urllib.request.Request("http://127.0.0.1:1/start"),
                    io.BytesIO(b""),
                    302,
                    "Found",
                    hdrs,
                    "ftp://127.0.0.1/secret",
                )
            ctx3.exception.close()

        self.assertEqual(downgrade_hits, [])

    def test_https_cross_origin_redirect_strips_runner_and_checkout_tokens_while_same_origin_keeps_them(self):
        seen_by_url = []

        class StubHTTPS(urllib.request.HTTPSHandler):
            def https_open(self, req):
                seen_by_url.append((req.full_url, {k.lower(): v for k, v in req.header_items()}))
                hdrs = http.client.HTTPMessage()
                if req.full_url == "https://mesh.example/r302":
                    hdrs["Location"] = "https://other.example/landed"
                    resp = urllib.response.addinfourl(io.BytesIO(b""), hdrs, req.full_url, code=302)
                    resp.msg = "Found"
                    return resp
                if req.full_url == "https://mesh.example/r307":
                    hdrs["Location"] = "https://mesh.example:8443/landed"
                    resp = urllib.response.addinfourl(io.BytesIO(b""), hdrs, req.full_url, code=307)
                    resp.msg = "Temporary Redirect"
                    return resp
                if req.full_url == "https://mesh.example/same":
                    hdrs["Location"] = "https://mesh.example:443/final"
                    resp = urllib.response.addinfourl(io.BytesIO(b""), hdrs, req.full_url, code=302)
                    resp.msg = "Found"
                    return resp
                body = json.dumps({"ok": True}).encode()
                hdrs["Content-Type"] = "application/json"
                hdrs["Content-Length"] = str(len(body))
                resp = urllib.response.addinfourl(io.BytesIO(body), hdrs, req.full_url, code=200)
                resp.msg = "OK"
                return resp

        opener = coalesced_http.build_opener(urllib.request.ProxyHandler({}), StubHTTPS())
        base_headers = {
            "X-Runner-Token": "runner-secret",
            "X-Mesh-Checkout-Token": "checkout-secret",
            "JOB-TOKEN": "job-secret",
            "X-Native-Signature": "sig-secret",
            "X-Keep": "ok",
        }
        for path in ("/r302", "/r307", "/same"):
            req = urllib.request.Request(f"https://mesh.example{path}", headers=dict(base_headers))
            with opener.open(req, timeout=5) as resp:
                self.assertEqual(json.loads(resp.read()), {"ok": True})

        by_url = dict(seen_by_url)
        for cross_url in ("https://other.example/landed", "https://mesh.example:8443/landed"):
            for sensitive in ("x-runner-token", "x-mesh-checkout-token", "job-token", "x-native-signature"):
                self.assertNotIn(sensitive, by_url[cross_url])
            self.assertEqual(by_url[cross_url]["x-keep"], "ok")

        same_hdrs = by_url["https://mesh.example:443/final"]
        self.assertEqual(same_hdrs["x-runner-token"], "runner-secret")
        self.assertEqual(same_hdrs["x-mesh-checkout-token"], "checkout-secret")
        self.assertEqual(same_hdrs["job-token"], "job-secret")
        self.assertEqual(same_hdrs["x-native-signature"], "sig-secret")
        self.assertEqual(same_hdrs["x-keep"], "ok")


if __name__ == "__main__":
    unittest.main()
