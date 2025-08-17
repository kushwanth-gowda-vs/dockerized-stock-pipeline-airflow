import os
import time
import json
import logging
from datetime import datetime
from typing import Dict, Any, Iterable

import requests
import psycopg2
from psycopg2.extras import execute_batch
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

API_KEY = os.getenv("API_KEY")
SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "IBM").split(",") if s.strip()]
DB_HOST = os.getenv("POSTGRES_HOST", "postgres")
DB_NAME = os.getenv("POSTGRES_DB", "market")
DB_USER = os.getenv("POSTGRES_USER", "market")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "market")
DB_PORT = int(os.getenv("POSTGRES_PORT", "5432"))

ALPHA_URL = "https://www.alphavantage.co/query"

class DataEmpty(Exception):
    pass

@retry(
    reraise=True,
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=8),
    retry=retry_if_exception_type((requests.RequestException, DataEmpty)),
)
def fetch_symbol(symbol: str) -> Dict[str, Any]:
    params = {
        "function": "TIME_SERIES_INTRADAY",
        "symbol": symbol,
        "interval": "5min",
        "apikey": API_KEY,
        "outputsize": "compact",
    }
    resp = requests.get(ALPHA_URL, params=params, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    ts = data.get("Time Series (5min)")
    if not ts:
        # Fallback to daily if intraday is missing (e.g., API limit specific to intraday)
        params_fallback = {
            "function": "TIME_SERIES_DAILY",
            "symbol": symbol,
            "apikey": API_KEY,
            "outputsize": "compact",
        }
        resp2 = requests.get(ALPHA_URL, params=params_fallback, timeout=30)
        resp2.raise_for_status()
        data2 = resp2.json()
        ts2 = data2.get("Time Series (Daily)")
        if not ts2:
            logger.warning("No time series found for %s. Raw: %s", symbol, json.dumps(data)[:300])
            raise DataEmpty(f"No time series for {symbol}")
        # normalize keys to look similar to intraday
        return {"meta": {"symbol": symbol, "granularity": "1d"}, "series": ts2}
    return {"meta": {"symbol": symbol, "granularity": "5min"}, "series": ts}

def rows_from_series(symbol: str, series: Dict[str, Dict[str, str]]) -> Iterable[tuple]:
    for ts_str, vals in series.items():
        # Alpha Vantage uses different timestamp formats for daily vs intraday
        fmt = "%Y-%m-%d %H:%M:%S" if " " in ts_str else "%Y-%m-%d"
        ts = datetime.strptime(ts_str, fmt)
        try:
            open_ = float(vals.get("1. open")) if vals.get("1. open") is not None else None
            high_ = float(vals.get("2. high")) if vals.get("2. high") is not None else None
            low_ = float(vals.get("3. low")) if vals.get("3. low") is not None else None
            close_ = float(vals.get("4. close")) if vals.get("4. close") is not None else None
            vol = int(float(vals.get("5. volume"))) if vals.get("5. volume") is not None else None
        except (ValueError, TypeError) as e:
            logger.warning("Parse issue for %s at %s: %s", symbol, ts_str, e)
            continue
        yield (symbol, ts, open_, high_, low_, close_, vol, "alphavantage")

def upsert_rows(conn, rows):
    sql = '''
    INSERT INTO stock_data (symbol, ts, open, high, low, close, volume, source)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (symbol, ts) DO UPDATE SET
        open = EXCLUDED.open,
        high = EXCLUDED.high,
        low = EXCLUDED.low,
        close = EXCLUDED.close,
        volume = EXCLUDED.volume,
        source = EXCLUDED.source;
    '''
    execute_batch(conn.cursor(), sql, list(rows), page_size=200)
    conn.commit()

def main():
    if not API_KEY:
        raise RuntimeError("API_KEY not set. Put it in .env or container env.")

    conn = psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASS
    )
    try:
        for i, sym in enumerate(SYMBOLS):
            try:
                payload = fetch_symbol(sym)
                rows = list(rows_from_series(sym, payload["series"]))
                if not rows:
                    logger.info("No rows parsed for %s", sym)
                    continue
                upsert_rows(conn, rows)
                logger.info("Upserted %d rows for %s", len(rows), sym)
            except Exception as e:
                logger.exception("Failed processing %s: %s", sym, e)
            # Respect Alpha Vantage rate limits (5 req/min free tier)
            if i < len(SYMBOLS) - 1:
                time.sleep(15)
    finally:
        conn.close()

if __name__ == "__main__":
    main()
