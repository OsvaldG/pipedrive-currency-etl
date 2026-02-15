"""
Currency Warehouse ETL Pipeline — Single-file architecture.
Phase 1: Load env, connect to warehouse.db, create dim_currency and fact_rates.
Phase 2: Validated extraction from CurrencyBeacon (/currencies, /latest).
Phase 3: Transform to list[dict], load via DuckDB variable ingestion (full refresh dim, append facts).
Phase 4: Verification join + sample output.
"""

import os
import sys
import time
import argparse
from datetime import date, timedelta
from pathlib import Path

from dotenv import load_dotenv
import duckdb
import requests
from requests.exceptions import RequestException


PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_DB_PATH = PROJECT_ROOT / "warehouse.db"

BASE_URL = "https://api.currencybeacon.com/v1"
REQUEST_TIMEOUT = 10

DDL_QUERY = """
CREATE TABLE IF NOT EXISTS dim_currency (
    code VARCHAR PRIMARY KEY,
    name VARCHAR,
    symbol VARCHAR
);

CREATE TABLE IF NOT EXISTS fact_rates (
    rate_date DATE,
    currency_code VARCHAR,
    rate_to_eur DOUBLE,
    UNIQUE (rate_date, currency_code)
);
"""


def get_currencybeacon_api_key(env_var: str = "CURRENCYBEACON_API_KEY") -> str:
    """Return API key from environment; sys.exit(1) if missing or invalid."""
    api_key = os.getenv(env_var)
    if not api_key or not api_key.strip():
        print(f"Error: {env_var} is not set or invalid.", file=sys.stderr)
        print("Create a `.env` file (see `.env.example`) and set your API key.", file=sys.stderr)
        sys.exit(1)
    return api_key.strip()


def connect_warehouse(db_path: Path = DEFAULT_DB_PATH) -> duckdb.DuckDBPyConnection:
    """Connect to the persistent DuckDB warehouse. Creates file if missing."""
    return duckdb.connect(str(db_path))


def fetch_from_api(
    session: requests.Session,
    endpoint: str,
    params: dict,
    *,
    base_url: str = BASE_URL,
    timeout: int = REQUEST_TIMEOUT,
) -> dict:
    """
    GET JSON from CurrencyBeacon. Uses session for connection pooling.
    Validates: HTTP 200, JSON has 'response' key, meta['code'] == 200 when present.
    Raises RequestException on transport errors; ValueError on validation failure.
    """
    url = f"{base_url.rstrip('/')}/{endpoint.lstrip('/')}"
    try:
        r = session.get(url, params=params, timeout=timeout)
        r.raise_for_status()
    except RequestException as e:
        print(f"API request failed: {e}", file=sys.stderr)
        raise

    try:
        data = r.json()
    except ValueError as e:
        raise ValueError(f"Non-JSON response: {e}") from e

    if "response" not in data:
        raise ValueError("JSON must contain the 'response' key.")

    meta = data.get("meta")
    if meta is not None and meta.get("code") != 200:
        raise ValueError(f"API meta code is not 200: {meta!r}")

    return data


def _rates_from_payload(rates_data: dict) -> tuple[str, dict]:
    """Extract rate_date (YYYY-MM-DD) and rates dict from latest/historical payload."""
    response_obj = rates_data.get("response")
    meta = rates_data.get("meta") or {}
    rate_date = meta.get("date") or (response_obj.get("date") if isinstance(response_obj, dict) else None)
    if not rate_date:
        raise ValueError("Rates payload must provide a date in meta or response.")
    rate_date = str(rate_date)[:10]
    rates = None
    if isinstance(response_obj, dict):
        rates = response_obj.get("rates")
    if not isinstance(rates, dict):
        rates = rates_data.get("rates")
    if not isinstance(rates, dict):
        raise ValueError("Rates payload must contain a 'rates' dictionary.")
    return rate_date, rates


def fetch_batch(
    api_key: str, target_date: str | None = None, *, include_currencies: bool = True
) -> tuple[dict | None, dict]:
    """
    Fetch one rates batch and optionally /currencies.
    When target_date is provided, query /historical?base=EUR&date=target_date.
    When target_date is None, query /latest?base=EUR.
    Returns (currencies_payload_or_none, rates_payload).
    """
    print("Phase: Extraction")
    params_common = {"api_key": api_key}

    with requests.Session() as session:
        currencies_data = None
        if include_currencies:
            currencies_data = fetch_from_api(session, "/currencies", params_common)
            response = currencies_data["response"]
            if not isinstance(response, list):
                raise ValueError("'/currencies' response must be a list.")
            num_currencies = len(response)
            print(f"Fetched {num_currencies} currencies.")

        # Endpoint 2: /latest or /historical — base=EUR; extract date and rates
        endpoint = "/historical" if target_date else "/latest"
        latest_params = {**params_common, "base": "EUR"}
        if target_date:
            latest_params["date"] = str(target_date)[:10]
        latest_data = fetch_from_api(session, endpoint, latest_params)
        rate_date, rates = _rates_from_payload(latest_data)
        num_rates = len(rates)
        print(f"Fetched {num_rates} rates for date {rate_date}.")

    return currencies_data, latest_data


def transform_currencies(currencies_data: dict) -> list[dict]:
    """
    Map /currencies response to list[dict] with keys code, name, symbol.
    Uses short_code as the join key.
    """
    response = currencies_data.get("response") or []
    if not isinstance(response, list):
        raise ValueError("currencies_data['response'] must be a list.")
    return [
        {
            "code": str(item.get("short_code", "")),
            "name": str(item.get("name", "")),
            "symbol": str(item.get("symbol", "")),
        }
        for item in response
        if isinstance(item, dict)
    ]


def transform_rates(rates_data: dict) -> list[dict]:
    """
    Map /latest or /historical payload into list[dict]:
    rate_date, currency_code, rate_to_eur.
    Rate values cast to float; non-positive values skipped.
    """
    rate_date, rates = _rates_from_payload(rates_data)
    out = []
    for code, raw in rates.items():
        try:
            val = float(raw)
        except (TypeError, ValueError) as e:
            raise ValueError(f"Invalid rate for {code!r}: {raw!r}") from e
        if val <= 0:
            continue
        out.append({"rate_date": rate_date, "currency_code": str(code), "rate_to_eur": val})
    return out


def load_dim_currency(conn: duckdb.DuckDBPyConnection, dim_data: list[dict]) -> int:
    """
    Full refresh: DELETE then INSERT. Bulk executemany (avoids DuckDB/pandas str dtype issues).
    No row loops. Explicit column names used in INSERT statements.
    """
    conn.execute("BEGIN TRANSACTION")
    try:
        conn.execute("DELETE FROM dim_currency")
        if not dim_data:
            conn.execute("COMMIT")
            return 0
        rows = [(d["code"], d["name"], d["symbol"]) for d in dim_data]
        conn.executemany(
            "INSERT INTO dim_currency (code, name, symbol) VALUES (?, ?, ?)",
            rows,
        )
        conn.execute("COMMIT")
        return len(dim_data)
    except Exception:
        conn.execute("ROLLBACK")
        raise


def load_fact_rates(
    conn: duckdb.DuckDBPyConnection, rate_data: list[dict], target_date: str
) -> int:
    """
    Idempotent partition overwrite for one date:
    DELETE existing rows for target_date, then bulk INSERT current batch rows.
    """
    normalized_date = str(target_date)[:10]
    conn.execute("BEGIN TRANSACTION")
    try:
        conn.execute("DELETE FROM fact_rates WHERE rate_date = ?", [normalized_date])
        if not rate_data:
            conn.execute("COMMIT")
            return 0
        rows = [(d["rate_date"], d["currency_code"], d["rate_to_eur"]) for d in rate_data]
        conn.executemany(
            "INSERT INTO fact_rates (rate_date, currency_code, rate_to_eur) VALUES (?, ?, ?)",
            rows,
        )
        conn.execute("COMMIT")
        return len(rate_data)
    except Exception:
        conn.execute("ROLLBACK")
        raise


VERIFICATION_JOIN = """
    SELECT d.name, f.rate_to_eur
    FROM fact_rates f
    JOIN dim_currency d ON f.currency_code = d.code
    ORDER BY d.code
    LIMIT 10
"""


def run_verification(conn: duckdb.DuckDBPyConnection) -> None:
    """Print table counts and a sample of the join (d.name, f.rate_to_eur) to prove ETL success."""
    dim_count = conn.execute("SELECT COUNT(*) FROM dim_currency").fetchone()[0]
    fact_count = conn.execute("SELECT COUNT(*) FROM fact_rates").fetchone()[0]
    print(f"Verification: dim_currency={dim_count} rows, fact_rates={fact_count} rows.")

    date_summary = conn.execute(
        """
        SELECT rate_date, COUNT(*)
        FROM fact_rates
        GROUP BY rate_date
        ORDER BY rate_date DESC
        """
    ).fetchall()
    print("Rate partitions (rate_date, count):")
    for row in date_summary:
        print(f"  {row[0]}: {row[1]}")

    result = conn.execute(VERIFICATION_JOIN).fetchall()
    print("Sample (name, rate_to_eur):")
    for row in result:
        print(f"  {row[0]!r}: {row[1]}")


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for daily run vs historical backfill."""
    parser = argparse.ArgumentParser(description="Currency warehouse ETL pipeline")
    parser.add_argument(
        "--mode",
        choices=("daily", "backfill"),
        default="daily",
        help="Execution mode: daily (default) or backfill.",
    )
    parser.add_argument(
        "--start-date",
        dest="start_date",
        help="Backfill start date (YYYY-MM-DD). Required when --mode=backfill.",
    )
    parser.add_argument(
        "--end-date",
        dest="end_date",
        help="Backfill end date (YYYY-MM-DD). Optional; defaults to --start-date.",
    )
    return parser.parse_args()


def main() -> None:
    start = time.perf_counter()
    args = parse_args()
    load_dotenv()
    api_key = get_currencybeacon_api_key()

    conn = connect_warehouse()
    conn.execute(DDL_QUERY)
    print(f"Database ready: {DEFAULT_DB_PATH}")
    dim_count = 0
    fact_count = 0

    if args.mode == "daily":
        currencies_data, latest_data = fetch_batch(api_key, include_currencies=True)

        print("Phase: Transformation")
        if currencies_data is None:
            raise ValueError("Daily mode requires currencies payload.")
        dim_data = transform_currencies(currencies_data)
        rate_data = transform_rates(latest_data)
        print(f"Transformed {len(rate_data)} rates.")

        print("Phase: Loading")
        dim_count = load_dim_currency(conn, dim_data)
        batch_date = rate_data[0]["rate_date"] if rate_data else time.strftime("%Y-%m-%d")
        fact_count = load_fact_rates(conn, rate_data, batch_date)
        print(f"Loaded {dim_count} rows into dim_currency.")
        print(f"Loaded {fact_count} rows into fact_rates.")
    else:
        if not args.start_date:
            raise ValueError("--start-date is required when --mode=backfill.")

        try:
            start_dt = date.fromisoformat(args.start_date)
        except ValueError as e:
            raise ValueError(
                f"Invalid start-date '{args.start_date}'. Expected YYYY-MM-DD."
            ) from e

        if args.end_date:
            try:
                end_dt = date.fromisoformat(args.end_date)
            except ValueError as e:
                raise ValueError(
                    f"Invalid end-date '{args.end_date}'. Expected YYYY-MM-DD."
                ) from e
        else:
            end_dt = start_dt

        if end_dt < start_dt:
            raise ValueError("--end-date must be greater than or equal to --start-date.")

        print("Phase: Transformation/Loading (Backfill)")
        dim_count_check = conn.execute("SELECT COUNT(*) FROM dim_currency").fetchone()[0]
        if dim_count_check == 0:
            print("dim_currency is empty, fetching currencies first.")
            currencies_data, _ = fetch_batch(
                api_key, start_dt.isoformat(), include_currencies=True
            )
            if currencies_data is None:
                raise ValueError("Expected currencies payload while initializing dim_currency.")
            dim_data = transform_currencies(currencies_data)
            dim_count = load_dim_currency(conn, dim_data)
            print(f"Loaded {dim_count} rows into dim_currency.")

        current_date = start_dt
        while current_date <= end_dt:
            _, historical_data = fetch_batch(
                api_key, current_date.isoformat(), include_currencies=False
            )
            rate_data = transform_rates(historical_data)
            batch_date = current_date.isoformat()
            loaded = load_fact_rates(conn, rate_data, batch_date)
            fact_count += loaded
            print(f"Backfilling {batch_date}: {loaded} rows.")
            current_date += timedelta(days=1)

    run_verification(conn)
    conn.close()

    elapsed = time.perf_counter() - start
    total_rows = dim_count + fact_count
    print(f"Pipeline summary: {elapsed:.2f}s total, {total_rows} rows loaded (dim + fact).")


if __name__ == "__main__":
    main()
