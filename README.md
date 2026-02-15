# Currency Warehouse ETL

MVP pipeline that loads currency metadata and exchange rates from the [CurrencyBeacon API](https://currencybeacon.com/) into a local DuckDB star schema (`dim_currency`, `fact_rates`). All logic lives in a single file: `pipeline.py`.

## Setup

1. **Python 3.10+**  
   Requires Python 3.10+.

2. **Virtual environment and dependencies**  
   From the project root:

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate   # Windows: .venv\Scripts\activate
   pip install -r requirements.txt
   ```

3. **API key**  
   Copy the example env file and set your CurrencyBeacon API key:

   ```bash
   cp .env.example .env
   # Edit .env and set CURRENCYBEACON_API_KEY=your_api_key_here
   ```

## Run the pipeline

```bash
python pipeline.py
```

Or use explicit CLI mode selection:

```bash
python pipeline.py --mode daily
python pipeline.py --mode backfill --start-date 2025-01-01 --end-date 2025-01-05
```

Behavior by mode:

- `daily`: fetches `/currencies` and `/latest?base=EUR`, full-refreshes `dim_currency`, and idempotently loads rates for the latest date.
- `backfill`: skips `/currencies` refresh and loops through each day in the inclusive date range, fetching `/historical` and idempotently loading each date partition.

This will:

- Create or reuse `warehouse.db` and apply the inline DDL for `dim_currency` and `fact_rates`.
- Run Extraction, Transformation (list-of-dicts), and Loading (full refresh for dimensions, delete-then-insert for fact date partitions).
- Print phase logs, row counts, and a verification sample (join of fact_rates and dim_currency) to prove the ETL succeeded.
- Print a date-partition summary from `fact_rates` to prove daily/backfill history in the warehouse.
- Print a pipeline summary (total time and rows loaded).

## Verify with SQL

Query the warehouse with DuckDB (CLI or Python). `analysis.sql` includes three sample queries (join, aggregates, and date coverage):

```bash
duckdb warehouse.db -c "$(cat analysis.sql)"
```

Or in Python:

```python
import duckdb
conn = duckdb.connect("warehouse.db")
print(conn.execute(open("analysis.sql").read()).fetchdf())
```

## Project layout

| File / folder   | Purpose |
|-----------------|--------|
| `pipeline.py`   | Single-file ETL: env, DuckDB connection, DDL, extraction, transform, load, verification |
| `requirements.txt` | Python dependencies (requests, duckdb, python-dotenv; optional pandas for variable ingestion) |
| `.env.example`  | Example environment variables (copy to `.env`) |
| `analysis.sql`  | Sample analysis queries (join, aggregates, date coverage) |
| `warehouse.db`  | Local DuckDB database (created on first run) |

## Assumptions & decisions

- API source is CurrencyBeacon with `base=EUR`.
- API key is read from `.env` as `CURRENCYBEACON_API_KEY`.
- Data is stored in a local DuckDB file (`warehouse.db`), not a remote warehouse.
- `dim_currency` is fully replaced on daily runs.
- `fact_rates` is loaded with delete-then-insert by `rate_date` so reruns stay idempotent.
- Non-positive rate values are skipped during transform.

## Approach & challenges

The pipeline is a single file by design: load env, connect DuckDB, create tables, fetch API data, transform to flat rows, and load into dimension/fact tables. CLI supports `daily` and `backfill` modes.

- API payload shape can differ between `/latest` and `/historical`; `_rates_from_payload()` normalizes both into one format.
- Backfills need to be safe to rerun; deleting each date partition before insert avoids duplicates.

