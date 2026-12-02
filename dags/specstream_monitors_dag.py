"""Weekly SpecStream load into Postgres, and S3 when a bucket is set.

Tasks, every Monday at 06:00 UTC:
  create_tables       the four tables below, if missing
  load_monitor_tiers  the 8 weekly monitors' tiers, prices and coverage   -> specstream_monitor_tiers (no key)
  load_list_rows      the new rows of each list in specstream_lists        -> specstream_list_rows, specstream_list_prices
  load_searches       the live sources of each query in specstream_queries -> specstream_search_results
  export_to_s3        new rows and sources as JSON Lines, when specstream_s3_bucket is set

Airflow Variables (all optional): specstream_api_key (or SPECSTREAM_API_KEY in the environment),
specstream_lists (JSON list, default ["/data/carriers/new"]), specstream_max_cents (default 0: price
the rows and load none), specstream_queries (JSON list), specstream_s3_bucket. Connection: specstream_postgres.
Runs on Airflow 2.10 and 3.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone

try:  # Airflow 3
    from airflow.sdk import Variable, dag, task
except ImportError:  # Airflow 2
    from airflow.decorators import dag, task
    from airflow.models import Variable

import specstream_monitors as sm

POSTGRES = "specstream_postgres"
DDL = """
CREATE TABLE IF NOT EXISTS specstream_monitor_tiers (
    monitor text, tier text, monitor_name text, monitor_page text, name text, monthly_usd numeric,
    scoped boolean, checkout_url text, cadence text, coverage jsonb, read_at timestamptz,
    PRIMARY KEY (monitor, tier));
CREATE TABLE IF NOT EXISTS specstream_list_rows (
    page text, row_id text, row_date date, row jsonb, loaded_at timestamptz, PRIMARY KEY (page, row_id));
CREATE TABLE IF NOT EXISTS specstream_list_prices (
    page text, read_at timestamptz, rows_waiting integer, new_rows_waiting integer, price_cents_all integer,
    PRIMARY KEY (page, read_at));
CREATE TABLE IF NOT EXISTS specstream_search_results (
    q text, rank integer, url text, title text, site text, snippet text, published text, read_at timestamptz,
    PRIMARY KEY (q, url, read_at));
"""


def setting(name: str, default):
    try:
        raw = Variable.get(name)
    except Exception:  # a missing Variable raises KeyError on Airflow 2 and 3
        return default
    if isinstance(default, (list, int)):
        return json.loads(raw)
    return raw


def hook():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=POSTGRES)


@dag(schedule="0 6 * * 1", start_date=datetime(2026, 11, 30), catchup=False, max_active_runs=1,
     tags=["specstream", "monitors"], doc_md=__doc__)
def specstream_monitors():
    @task
    def create_tables():
        hook().run(DDL)

    @task
    def load_monitor_tiers() -> int:
        tiers = sm.monitor_tiers()
        now = datetime.now(timezone.utc).isoformat()
        hook().insert_rows(
            "specstream_monitor_tiers",
            [(t["monitor"], t["tier"], t["monitor_name"], t["monitor_page"], t["name"], t["monthly_usd"], t["scoped"],
              t["checkout_url"], t["cadence"], json.dumps(t["coverage"]), now) for t in tiers],
            target_fields=["monitor", "tier", "monitor_name", "monitor_page", "name", "monthly_usd", "scoped",
                           "checkout_url", "cadence", "coverage", "read_at"],
            replace=True, replace_index=["monitor", "tier"])
        return len(tiers)

    @task
    def list_pages() -> list[str]:
        return setting("specstream_lists", ["/data/carriers/new"])

    @task
    def load_list_rows(page: str) -> dict:
        key = setting("specstream_api_key", os.environ.get("SPECSTREAM_API_KEY", ""))
        got = sm.list_rows(page, max_cents=int(setting("specstream_max_cents", 0)), key=key or None)
        now = datetime.now(timezone.utc).isoformat()
        if got["priced"] is not None:
            p = got["priced"]
            hook().insert_rows("specstream_list_prices",
                               [(page, now, p["rows_waiting"], p["new_rows_waiting"], p["price_cents_all"])],
                               target_fields=["page", "read_at", "rows_waiting", "new_rows_waiting", "price_cents_all"])
        if got["rows"]:
            hook().insert_rows(
                "specstream_list_rows",
                [(page, r.get("_id"), r.get("_date"), json.dumps(r), now) for r in got["rows"] if r.get("_id")],
                target_fields=["page", "row_id", "row_date", "row", "loaded_at"],
                replace=True, replace_index=["page", "row_id"])
        return {"page": page, "rows": len(got["rows"]), "spent_cents": got["spent_cents"], "priced": got["priced"]}

    @task
    def load_searches() -> int:
        queries = setting("specstream_queries", [])
        if not queries:
            return 0
        key = setting("specstream_api_key", os.environ.get("SPECSTREAM_API_KEY", ""))
        if key:
            os.environ["SPECSTREAM_API_KEY"] = key
        found = sm.search_rows(queries)
        now = datetime.now(timezone.utc).isoformat()
        hook().insert_rows(
            "specstream_search_results",
            [(r["q"], r["rank"], r["url"], r["title"], r["site"], r["snippet"], r["published"], now) for r in found],
            target_fields=["q", "rank", "url", "title", "site", "snippet", "published", "read_at"])
        return len(found)

    @task
    def export_to_s3(loaded: list[dict], searched: int, ds=None) -> list[str]:
        bucket = setting("specstream_s3_bucket", "")
        if not bucket:
            return []
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        s3, written = S3Hook(), []
        for table, where in (("specstream_list_rows", "loaded_at::date = %s::date"),
                             ("specstream_search_results", "read_at::date = %s::date")):
            rows = hook().get_records(f"SELECT row_to_json(t)::text FROM {table} t WHERE {where}", parameters=(ds,))
            key = f"specstream/{table}/{ds}.jsonl"
            s3.load_string("\n".join(r[0] for r in rows), key=key, bucket_name=bucket, replace=True)
            written.append(f"s3://{bucket}/{key}")
        return written

    made = create_tables()
    tiers = load_monitor_tiers()
    rows = load_list_rows.expand(page=list_pages())
    searched = load_searches()
    made >> [tiers, rows, searched]
    export_to_s3(rows, searched)


dag = specstream_monitors()
