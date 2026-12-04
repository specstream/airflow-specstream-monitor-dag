# Airflow DAG for SpecStream's weekly monitors and live web search

A weekly Apache Airflow DAG that loads SpecStream into Postgres, and into S3 when you name a bucket:

* the tiers, prices and coverage of SpecStream's eight weekly monitors, read from their public endpoints with no key;
* the new rows of the lists behind them (new trucking carriers, Form D filings, FDA clearances, open tenders and more), with a spending cap you set;
* the live sources of the searches you watch, each with its URL.

Runs on Airflow 2.10 and 3.4, tested end to end on both against Postgres 16.

## The eight monitors

Each monitor sends a CSV and JSON file every week by email, with a link to the file, from $199/mo. Subscribe by card on its page:

| Monitor | Lists this DAG can load | Page |
|---|---|---|
| New trucking carriers | `/data/carriers/new` | [specstream.ai/carriers-monitor](https://specstream.ai/carriers-monitor) |
| SEC Form D | `/data/form-d` | [specstream.ai/sec-form-d-feed](https://specstream.ai/sec-form-d-feed) |
| FDA | `/data/fda-clearances`, `/data/fda-warning-letters`, `/data/recalls` | [specstream.ai/fda-monitor](https://specstream.ai/fda-monitor) |
| Tenders | `/data/tenders` | [specstream.ai/tenders-monitor](https://specstream.ai/tenders-monitor) |
| Sanctions | `/data/global-sanctions` | [specstream.ai/sanctions-monitor](https://specstream.ai/sanctions-monitor) |
| Tech stack | `/data/subprocessors` | [specstream.ai/tech-stack-monitor](https://specstream.ai/tech-stack-monitor) |
| Building permits | `/data/building-permits` | [specstream.ai/permits-monitor](https://specstream.ai/permits-monitor) |
| Sub-processors | `/data/subprocessors` | [specstream.ai/subprocessor-monitor](https://specstream.ai/subprocessor-monitor) |

The DAG reads the same lists through the API on your own schedule, so the rows land in your warehouse with no file to download.

## Tasks

Every Monday at 06:00 UTC ([`dags/specstream_monitors_dag.py`](dags/specstream_monitors_dag.py)):

| Task | Writes | Needs |
|---|---|---|
| `create_tables` | the four tables, if missing | |
| `load_monitor_tiers` | `specstream_monitor_tiers`: monitor, tier, name, monthly_usd, checkout_url, coverage | nothing, no key |
| `load_list_rows` (one per list) | `specstream_list_rows`: page, row_id, row_date, the row as JSON; or `specstream_list_prices` when it only prices | a key |
| `load_searches` | `specstream_search_results`: q, rank, url, title, site, snippet, published | a key |
| `export_to_s3` | `s3://<bucket>/specstream/<table>/<date>.jsonl` | `specstream_s3_bucket` and an `aws_default` connection |

## Spending

`specstream_max_cents` is 0 by default: the first run only prices the rows waiting in each list (`rows_waiting`, `new_rows_waiting`, `price_cents_all`) and loads none. Set it to the most a run may spend on rows, for example `500` for $5. A row costs 5 cents the first time your account takes it, and a row it already had comes again free, so a weekly run pays only for new rows. Each search in `specstream_queries` is one fast search, $1 per 1,000.

## Set it up

```bash
cp dags/*.py $AIRFLOW_HOME/dags/
airflow connections add specstream_postgres --conn-uri postgresql://user:password@host:5432/warehouse
airflow variables set specstream_api_key "$SPECSTREAM_API_KEY"          # from https://specstream.ai/workspace
airflow variables set specstream_lists '["/data/carriers/new", "/data/form-d", "/data/tenders"]'
airflow variables set specstream_max_cents 500
airflow variables set specstream_queries '["FMCSA new entrant program changes", "EU tender portal outage"]'
```

Airflow masks a Variable whose name holds `api_key` in its logs and UI. Rows are paid from purchased credit, such as the $49 of API credit in the [Monthly Pro Pass](https://specstream.ai/v1/billing/credit-plans/checkout?plan=starter); the free sign up credit covers the searches.

## Test

```bash
python -m unittest discover -s tests -v          # the SpecStream module, no Airflow needed
```

The DAG tests run inside the official images with no internet, against Postgres 16 on an internal Docker network:

```bash
docker network create --internal specstream-test
docker run -d --name pg --network specstream-test -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=ss postgres:16-alpine
docker run --rm --network specstream-test --entrypoint bash -v "$PWD:/w" -w /w \
  -e SPECSTREAM_TEST_POSTGRES=postgresql://postgres:pw@pg:5432/ss -e AIRFLOW__CORE__LOAD_EXAMPLES=false \
  apache/airflow:3.4.0 -c "airflow db migrate >/dev/null && python -m unittest discover -s tests -v"
```

They load the DAG with no import errors, check its tasks and order, then run it twice with `dag.test()` against a local stand-in for the API ([`tests/mock_lists.py`](tests/mock_lists.py)): once pricing only, once with a 100 cent cap that follows the cursor over two pages, and read the tables back (16 tiers of 8 monitors, a tier with a null checkout link, rows with blank Phone and Email cells, a source with no date). The module tests also check that rows need a key (401) and that a cap stops the pull. Nothing reaches SpecStream and nothing is spent. Passed on `apache/airflow:2.10.4-python3.12` and `apache/airflow:3.4.0`.

## Prices

| | Price |
|---|---|
| Fast search (`speed: "fast"`), up to 10 results | $1 per 1,000 searches, 937 ms median over 6,548 live calls in the 7 days to December 1, 2026 |
| Default search, with a cited answer when the question has one | $5 per 1,000 searches |
| Extract, a page read as Markdown | $0.80 per 1,000 pages read |
| Free credit on sign up | $2, which is 2,000 fast searches or 2,500 pages read, no card |
| [Monthly Pro Pass](https://specstream.ai/v1/billing/credit-plans/checkout?plan=starter) | $49 a month: 5,000 ready list rows a month and $49 of API credit |

SpecStream is the live web data engine: first on WideSearch and 99 on SimpleQA Verified ([benchmarks](https://specstream.ai/benchmarks)).

## Links

* All monitors: [specstream.ai/monitoring](https://specstream.ai/monitoring)
* Data catalog: [specstream.ai/data](https://specstream.ai/data)
* For dbt models over the ready lists, see [airflow-dbt-specstream-pipelines](https://github.com/specstream/airflow-dbt-specstream-pipelines)
* Search API: [specstream.ai/search-api](https://specstream.ai/search-api)
* Extract API: [specstream.ai/extract-api](https://specstream.ai/extract-api)
* API reference: [specstream.ai/docs/api](https://specstream.ai/docs/api)
* Prices: [specstream.ai/pricing](https://specstream.ai/pricing)
* Get a key: [specstream.ai/workspace](https://specstream.ai/workspace)

## Related data and plans

* Open samples with DOIs: [UK new companies 2026](https://zenodo.org/records/24810777), [industrial manufacturers in 45 countries](https://zenodo.org/records/24808956) and [chain store locations across 11 countries](https://zenodo.org/records/24814024)
* API reference, quickstarts and the MCP server: [specstream.ai/docs](https://specstream.ai/docs)
* Every request ready to run in Postman: [SpecStream API collection](https://www.postman.com/specstream-9463290/specstream/collection/b1o0cmn/specstream-api)
* Ready datasets searched in plain words: [dataset finder](https://specstream.ai/tools/dataset-finder)
* Current offers: [specstream.ai/deals](https://specstream.ai/deals)
* Monthly plans: Starter $49, Growth $199 and Scale $499, each fee paid back as API credit; Enterprise from $2,500 a month. Every new account starts with $2 of credit, no card: [specstream.ai/pricing](https://specstream.ai/pricing)

## License

MIT
