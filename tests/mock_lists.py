"""The stand-in API of tests/mock_specstream.py, plus the GET routes of the monitors and lists.

* /v1/data/<monitor>/feeds answers two tiers per monitor, one with a null checkout_url;
* /v1/data/lists/rows answers 401 with no key, prices with max_cents=0, and pages 3 rows two at a time,
  5 cents a row, with blank Phone and Email cells.
"""

import json
import urllib.parse

from mock_specstream import Mock

ROWS = [
    {"_id": f"r{n}", "_date": f"2026-11-1{n}", "Legal name": f"Carrier {n} LLC", "State": "TX", "Phone": "", "Email": "", "USDOT number": str(4000000 + n)}
    for n in range(1, 4)
]


class ListsMock(Mock):
    def _handler(self):
        base = super()._handler()
        mock = self

        class Handler(base):
            def do_GET(self):
                url = urllib.parse.urlsplit(self.path)
                params = dict(urllib.parse.parse_qsl(url.query))
                mock.calls.append({"path": url.path, "params": params, "headers": dict(self.headers)})
                parts = url.path.strip("/").split("/")
                if len(parts) == 4 and parts[:2] == ["v1", "data"] and parts[3] == "feeds":
                    return self._send(200, {"data": {"cadence": "weekly", "coverage": {"rows": 10},
                                                     "tiers": [{"id": "one", "name": f"{parts[2]} one", "monthly_cents": 19900, "scoped": True, "checkout_url": None},
                                                               {"id": "all", "name": f"{parts[2]} all", "monthly_cents": 49900, "scoped": False,
                                                                "checkout_url": f"https://example.com/{parts[2]}"}]}})
                if url.path == "/v1/data/lists/rows":
                    if not (self.headers.get("Authorization") or "").startswith("Bearer "):
                        return self._send(401, {"error": {"code": "missing_api_key", "message": "Send your API key.", "details": {}}})
                    most = int(params.get("max_cents", "-1"))
                    if most == 0:
                        return self._send(200, {"page": params["page"], "rows": [], "next_cursor": None, "charged_rows": 0, "price_cents": 10,
                                                "rows_available": 2, "rows_waiting": 3, "new_rows_waiting": 3, "price_cents_all": 15, "balance_cents": 200})
                    start = int(params.get("cursor") or 0)
                    batch = ROWS[start:start + 2][: most // 5]
                    nxt = start + len(batch)
                    return self._send(200, {"page": params["page"], "rows": batch, "charged_rows": len(batch), "price_cents": 5 * len(batch),
                                            "next_cursor": str(nxt) if nxt < len(ROWS) else None})
                self._send(404, {"error": {"code": "not_found", "message": "No such route.", "details": {}}})

        return Handler
