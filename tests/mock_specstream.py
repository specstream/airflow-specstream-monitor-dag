"""A local stand-in for the SpecStream API, for tests that need no key and spend nothing.

It answers POST /v1/web-search and POST /v1/extract in the API's own shape, and these cases:
* the key "bad-key" gets 401 invalid_token, as the live API answers a made up key;
* a query with "busy" gets one 503 with Retry-After: 0, then the reply;
* a query with "nothing" gets a reply with no sources, no answer and price 0;
* a query with "nulls" gets sources whose title, site, snippet and published are null;
* an extract URL with "blocked" comes back with status blocked and no text.
"""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Mock:
    def __init__(self):
        self.calls: list[dict] = []
        self.busy_seen: set[str] = set()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), self._handler())
        self.base = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.server_close()

    def _handler(self):
        mock = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _send(self, status, body, headers=None):
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
                auth = self.headers.get("Authorization") or ""
                mock.calls.append({"path": self.path, "body": body, "headers": dict(self.headers)})
                if not auth.startswith("Bearer ") or not auth[7:]:
                    return self._send(401, {"error": {"code": "missing_api_key", "message": "Send your API key.", "details": {}}})
                if auth == "Bearer bad-key":
                    return self._send(401, {"error": {"code": "invalid_token", "message": "SpecStream didn't accept this API key or token.", "details": {}}})
                if self.path == "/v1/web-search":
                    return self._search(body)
                if self.path == "/v1/extract":
                    return self._extract(body)
                self._send(404, {"error": {"code": "not_found", "message": "No such route.", "details": {}}})

            def _search(self, body):
                q = str(body.get("q") or "")
                if not q.strip():
                    return self._send(422, {"error": {"code": "invalid_request", "message": "q is empty.", "details": {"field": "q"}}})
                if "busy" in q and q not in mock.busy_seen:
                    mock.busy_seen.add(q)
                    return self._send(503, {"error": {"code": "rate_limited", "message": "Wait and send it again.", "details": {}}}, {"Retry-After": "0"})
                price = 0.001 if body.get("speed") == "fast" else 0.005
                if "nothing" in q:
                    return self._send(200, {"data": {"kind": "fact", "query": q, "answer": None, "sources": [], "request_id": "req_none", "took_ms": 4, "price_usd": 0}})
                if "nulls" in q:
                    sources = [{"url": "https://example.org/a", "title": None, "site": None, "snippet": None, "published": None}]
                else:
                    sources = [
                        {"url": f"https://example.com/{n}", "title": f"Result {n} for {q}", "site": "example.com",
                         "snippet": f"Snippet {n}", "published": "2026-11-30" if n == 1 else None, "cited": n == 1}
                        for n in range(1, min(int(body.get("num") or 3), 3) + 1)
                    ]
                answer = {"value": "42 units", "page": sources[0]["url"], "seen_at": "2026-12-02T07:00:00Z"} if "answer" in q else None
                self._send(200, {"data": {"kind": "fact", "query": q, "answer": answer, "sources": sources,
                                          "id": "req_1", "request_id": "req_1", "took_ms": 12, "price_usd": price}})

            def _extract(self, body):
                urls = body.get("urls") or []
                results = []
                for url in urls:
                    if "blocked" in url:
                        results.append({"url": url, "status": "blocked", "text": None, "title": None, "published": None})
                    else:
                        results.append({"url": url, "status": "ok", "title": f"Title of {url}", "published": None,
                                        "text": f"# Page\n\nMain text of {url}", "read_from": "live"})
                read = sum(1 for r in results if r["status"] == "ok")
                self._send(200, {"data": {"results": results, "request_id": "req_x", "took_ms": 30, "price_usd": round(read * 0.0008, 6)}})

        return Handler
