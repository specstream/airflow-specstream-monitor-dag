"""SpecStream's eight weekly monitors and the lists behind them, for pipelines. Standard library only.

    monitor_tiers()                         the tiers, prices and coverage of the 8 monitors (public, no key)
    list_rows("/data/carriers/new", max_cents=0)      prices the new rows waiting (key, spends nothing)
    list_rows("/data/carriers/new", max_cents=500)    up to $5 of new rows, 5 cents a row the first time

A monitor sends its file each week by email, with a link to the CSV and JSON. This module reads the
same lists through the API, so a pipeline can load them on its own schedule.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request

import specstream_client as ss

# Each monitor: its page, its public tiers endpoint, and the list pages its rows come from.
MONITORS = {
    "carriers": {"name": "New trucking carriers monitor", "page": "https://specstream.ai/carriers-monitor", "lists": ["/data/carriers/new"]},
    "form-d": {"name": "SEC Form D feed", "page": "https://specstream.ai/sec-form-d-feed", "lists": ["/data/form-d"]},
    "fda": {"name": "FDA monitor", "page": "https://specstream.ai/fda-monitor", "lists": ["/data/fda-clearances", "/data/fda-warning-letters", "/data/recalls"]},
    "tenders": {"name": "Tenders monitor", "page": "https://specstream.ai/tenders-monitor", "lists": ["/data/tenders"]},
    "sanctions": {"name": "Sanctions monitor", "page": "https://specstream.ai/sanctions-monitor", "lists": ["/data/global-sanctions"]},
    "tech-stack": {"name": "Tech stack monitor", "page": "https://specstream.ai/tech-stack-monitor", "lists": ["/data/subprocessors"]},
    "permits": {"name": "Building permits monitor", "page": "https://specstream.ai/permits-monitor", "lists": ["/data/building-permits"]},
    "subprocessors": {"name": "Sub-processor monitor", "page": "https://specstream.ai/subprocessor-monitor", "lists": ["/data/subprocessors"]},
}


def get(path: str, params: dict | None = None, key: str | None = None, timeout: float = 90) -> dict:
    query = urllib.parse.urlencode({k: v for k, v in (params or {}).items() if v not in (None, "")})
    headers = {"Accept": "application/json", "User-Agent": ss.USER_AGENT}
    if key:
        headers["Authorization"] = f"Bearer {key}"
    url = ss.api_base() + path + (f"?{query}" if query else "")
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout) as reply:
            return json.load(reply)
    except urllib.error.HTTPError as error:
        with error:
            raise ss._error(error.code, error.read()) from None


def monitor_tiers() -> list[dict]:
    """One row per tier of each monitor: monitor, tier, name, monthly_usd, scoped, checkout_url, coverage."""
    out = []
    for slug, monitor in MONITORS.items():
        data = get(f"/v1/data/{slug}/feeds").get("data") or {}
        for tier in data.get("tiers") or []:
            cents = tier.get("monthly_cents")
            out.append({
                "monitor": slug,
                "monitor_name": monitor["name"],
                "monitor_page": monitor["page"],
                "tier": tier.get("id"),
                "name": tier.get("name"),
                "monthly_usd": cents / 100 if isinstance(cents, (int, float)) else None,
                "scoped": bool(tier.get("scoped")),
                "checkout_url": tier.get("checkout_url"),
                "cadence": data.get("cadence"),
                "coverage": data.get("coverage") or {},
            })
    return out


def list_rows(page: str, max_cents: int = 0, since: str | None = None, new_only: bool = True,
              limit: int = 500, key: str | None = None) -> dict:
    """The new rows of one list, oldest first, following next_cursor until max_cents is spent.

    max_cents=0 prices them and returns no rows: rows_waiting, new_rows_waiting, price_cents_all.
    A row costs 5 cents the first time the account takes it; a row it had comes again free.
    """
    key = ss.api_key(key)
    params = {"page": page, "since": since, "limit": limit, "new_only": "true" if new_only else None}
    if max_cents <= 0:
        reply = get("/v1/data/lists/rows", {**params, "max_cents": 0}, key)
        return {"page": page, "rows": [], "spent_cents": 0, "priced": {
            k: reply.get(k) for k in ("rows_waiting", "new_rows_waiting", "price_cents_all", "balance_cents")}}
    rows, spent, cursor = [], 0, None
    while True:
        budget = max_cents
        budget -= spent
        if budget <= 0:
            break
        reply = get("/v1/data/lists/rows", {**params, "cursor": cursor, "max_cents": budget}, key)
        rows.extend(reply.get("rows") or [])
        spent += int(reply.get("price_cents") or 0) if reply.get("charged_rows") else 0
        cursor = reply.get("next_cursor")
        if not cursor:
            break
    return {"page": page, "rows": rows, "spent_cents": spent, "priced": None}


def search_rows(queries: list[str], num: int = 10) -> list[dict]:
    """The live sources of each query, fast tier ($1 per 1,000 searches)."""
    out = []
    for q in dict.fromkeys(q.strip() for q in queries if q and q.strip()):
        data = ss.web_search(q[:2000], speed="fast", num=num)
        for source in ss.sources(data):
            out.append({"q": q, **source})
    return out

