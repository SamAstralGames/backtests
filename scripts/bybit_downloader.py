"""
Download Bybit historical market data for lead-lag backtesting.

Data fetched:
  - Spot klines (1m) for SOLUSDT, JUPUSDT, PYTHUSDT, JTOUSDT (+ BTCUSDT for context)
  - Linear perpetual klines (1m) for the same pairs
  - Funding rate history (linear perpetual)
  - Open interest history (linear perpetual)
  - Liquidation data (linear perpetual)

Output: data/raw/bybit/

Usage:
  python scripts/bybit/bybit_downloader.py --days 30
  python scripts/bybit/bybit_downloader.py --pair SOLUSDT JUPUSDT --days 7
  python scripts/bybit/bybit_downloader.py --pair SOLUSDT --days 30 --force
  python scripts/bybit/bybit_downloader.py --print  (summary)
  python scripts/bybit/bybit_downloader.py --days 30 --skip-linear  (spot only)
  python scripts/bybit/bybit_downloader.py --days 30 --skip-funding --skip-oi

Bybit public API rate limit: 50 req/s. We pace at 10 req/s to be safe.
"""

import asyncio
import argparse
import json
import time
from datetime import datetime, timedelta
from pathlib import Path

import httpx
import polars as pl

BASE_URL = "https://api.bybit.com"
OUTPUT_ROOT = Path("data/raw/bybit")

DEFAULT_PAIRS = ["SOLUSDT", "JUPUSDT", "PYTHUSDT", "JTOUSDT", "BTCUSDT"]

# Rate limiter
_rate_lock = asyncio.Lock()
_last_request = 0.0
_RATE_INTERVAL = 0.1  # 10 req/s (safe for 50 req/s limit)


async def rate_limit():
    global _last_request
    async with _rate_lock:
        now = time.monotonic()
        wait = _last_request + _RATE_INTERVAL - now
        if wait > 0:
            await asyncio.sleep(wait)
        _last_request = time.monotonic()


async def _get(client: httpx.AsyncClient, endpoint: str, params: dict, silent_404: bool = False) -> dict:
    """GET request with rate limiting, retry on 429."""
    for attempt in range(3):
        await rate_limit()
        try:
            resp = await client.get(
                f"{BASE_URL}{endpoint}",
                params=params,
                timeout=30.0,
            )
            if resp.status_code == 429:
                await asyncio.sleep(2.0 * (attempt + 1))
                continue
            if resp.status_code != 200:
                if resp.status_code != 404 or not silent_404:
                    print(f"    HTTP {resp.status_code} on {endpoint}")
                return {"retCode": -1, "retMsg": f"HTTP {resp.status_code}"}
            data = resp.json()
            if data.get("retCode") != 0:
                print(f"    API error: {data.get('retMsg')} on {endpoint}")
            return data
        except Exception as e:
            if attempt < 2:
                await asyncio.sleep(1.0)
            else:
                print(f"    Request failed: {e}")
                return {"retCode": -1, "retMsg": str(e)}


# ---------------------------------------------------------------------------
# Klines (candles)
# ---------------------------------------------------------------------------

async def fetch_klines(
    client: httpx.AsyncClient,
    symbol: str,
    interval: str,
    category: str,
    start_ms: int,
    end_ms: int,
) -> list:
    """
    Fetch klines between start_ms and end_ms (inclusive-ish).
    Returns list of dicts with keys:
      startTime, open, high, low, close, volume, turnover
    """
    all_rows = []
    current_end = end_ms
    earliest_seen = None
    page = 0

    while True:
        params = {
            "category": category,
            "symbol": symbol,
            "interval": interval,
            "limit": 1000,
        }
        if current_end:
            params["end"] = current_end
        if start_ms:
            params["start"] = start_ms

        data = await _get(client, "/v5/market/kline", params)
        if data.get("retCode") != 0:
            break

        result = data.get("result", {})
        candles = result.get("list", [])
        if not candles:
            break

        page += 1

        # Each candle: [startTime, open, high, low, close, volume, turnover]
        for row in candles:
            all_rows.append({
                "startTime": int(row[0]),
                "open": float(row[1]),
                "high": float(row[2]),
                "low": float(row[3]),
                "close": float(row[4]),
                "volume": float(row[5]),
                "turnover": float(row[6]),
            })

        candidate = int(candles[0][0])

        if earliest_seen is None or candidate < earliest_seen:
            earliest_seen = candidate

        # Stop if we've gone past the requested start
        if start_ms and earliest_seen <= start_ms:
            break

        # If we got fewer than limit, there's no more data
        if len(candles) < 1000:
            break

        # The API returns in reverse chronological order.
        # The earliest candle is candles[-1][0]. Set end just before it.
        last_candle_ts = int(candles[-1][0])
        if last_candle_ts >= current_end:
            # Avoid infinite loop if API returns same data
            break
        current_end = last_candle_ts - 1

    # Deduplicate by startTime (some boundary overlap possible)
    seen = set()
    unique = []
    for r in reversed(all_rows):  # chronological order
        if r["startTime"] not in seen:
            seen.add(r["startTime"])
            unique.append(r)
    return unique


async def download_klines_for_pair(
    client: httpx.AsyncClient,
    symbol: str,
    category: str,
    days: int,
    force: bool,
    interval: str = "1",
) -> int:
    """Download klines, save daily parquet files. Returns number of candles."""
    out_dir = OUTPUT_ROOT / "klines" / category / symbol
    out_dir.mkdir(parents=True, exist_ok=True)
    now_ms = int(time.time() * 1000)
    start_ms = int((datetime.now() - timedelta(days=days)).timestamp() * 1000)

    # Build a target file path per day
    combined_path = out_dir / f"{symbol}-{interval}m-{days}d.parquet"

    if not force and combined_path.exists():
        print(f"    [{category}] Already cached → {combined_path.name}")
        try:
            df = pl.read_parquet(combined_path)
            return len(df)
        except Exception:
            print("    Corrupted cache, re-downloading...")

    print(f"    [{category}] Fetching {days}d of {interval}m klines...")
    rows = await fetch_klines(client, symbol, interval, category, start_ms, now_ms)

    if not rows:
        print(f"    [{category}] No data returned")
        return 0

    df = pl.DataFrame(
        rows,
        schema={
            "startTime": pl.Int64,
            "open": pl.Float64,
            "high": pl.Float64,
            "low": pl.Float64,
            "close": pl.Float64,
            "volume": pl.Float64,
            "turnover": pl.Float64,
        },
    ).sort("startTime")

    df.write_parquet(combined_path)
    print(f"    [{category}] Saved {len(df)} candles → {combined_path.name}")
    return len(df)


# ---------------------------------------------------------------------------
# Funding rate history
# ---------------------------------------------------------------------------

async def fetch_funding_history(
    client: httpx.AsyncClient,
    symbol: str,
    start_ms: int,
    end_ms: int,
) -> list:
    """Fetch funding rate history with pagination."""
    all_rows = []
    current_start = start_ms
    page = 0

    while True:
        params = {
            "category": "linear",
            "symbol": symbol,
            "limit": 200,
        }
        if current_start:
            params["startTime"] = current_start
        if end_ms:
            params["endTime"] = end_ms

        data = await _get(client, "/v5/market/funding/history", params)
        if data.get("retCode") != 0:
            break

        result = data.get("result", {})
        entries = result.get("list", [])
        if not entries:
            break

        page += 1
        for e in entries:
            all_rows.append({
                "symbol": e["symbol"],
                "fundingRate": float(e["fundingRate"]),
                "fundingRateTimestamp": int(e["fundingRateTimestamp"]),
            })

        if len(entries) < 200:
            break

        # Move to next page: max timestamp + 1
        max_ts = max(int(e["fundingRateTimestamp"]) for e in entries)
        if max_ts >= end_ms or max_ts <= current_start:
            break
        current_start = max_ts + 1

    # Deduplicate and sort chronologically
    seen = set()
    unique = []
    for r in sorted(all_rows, key=lambda x: x["fundingRateTimestamp"]):
        if r["fundingRateTimestamp"] not in seen:
            seen.add(r["fundingRateTimestamp"])
            unique.append(r)
    return unique


async def download_funding(
    client: httpx.AsyncClient,
    symbol: str,
    days: int,
    force: bool,
) -> int:
    out_dir = OUTPUT_ROOT / "funding"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{symbol}.parquet"

    if not force and path.exists():
        print(f"    [funding] Already cached → {path.name}")
        try:
            df = pl.read_parquet(path)
            return len(df)
        except Exception:
            print("    Corrupted cache, re-downloading...")

    start_ms = int((datetime.now() - timedelta(days=days)).timestamp() * 1000)
    end_ms = int(time.time() * 1000)

    print(f"    [funding] Fetching {days}d...")
    rows = await fetch_funding_history(client, symbol, start_ms, end_ms)

    if not rows:
        print(f"    [funding] No data returned")
        return 0

    df = pl.DataFrame(
        rows,
        schema={
            "symbol": pl.Utf8,
            "fundingRate": pl.Float64,
            "fundingRateTimestamp": pl.Int64,
        },
    ).sort("fundingRateTimestamp")

    df.write_parquet(path)
    print(f"    [funding] Saved {len(df)} rows → {path.name}")
    return len(df)


# ---------------------------------------------------------------------------
# Open interest
# ---------------------------------------------------------------------------

async def fetch_open_interest(
    client: httpx.AsyncClient,
    symbol: str,
    interval_time: str,
    start_ms: int,
    end_ms: int,
) -> list:
    """Fetch open interest with pagination."""
    all_rows = []

    params = {
        "category": "linear",
        "symbol": symbol,
        "intervalTime": interval_time,
        "limit": 200,
    }
    if start_ms:
        params["startTime"] = start_ms
    if end_ms:
        params["endTime"] = end_ms

    cursor = None
    page = 0

    while True:
        if cursor:
            params["cursor"] = cursor

        data = await _get(client, "/v5/market/open-interest", params)
        if data.get("retCode") != 0:
            break

        result = data.get("result", {})
        entries = result.get("list", [])
        if not entries:
            break

        page += 1
        for e in entries:
            all_rows.append({
                "symbol": result.get("symbol", symbol),
                "openInterest": float(e["openInterest"]),
                "timestamp": int(e["timestamp"]),
            })

        cursor = result.get("nextPageCursor", "")
        if not cursor:
            break

        # Safety
        if page > 1000:
            print(f"    [oi] Pagination safety limit reached")
            break

    # Deduplicate and sort
    seen = set()
    unique = []
    for r in sorted(all_rows, key=lambda x: x["timestamp"]):
        if r["timestamp"] not in seen:
            seen.add(r["timestamp"])
            unique.append(r)
    return unique


async def download_open_interest(
    client: httpx.AsyncClient,
    symbol: str,
    days: int,
    force: bool,
) -> int:
    out_dir = OUTPUT_ROOT / "open_interest"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{symbol}.parquet"

    if not force and path.exists():
        print(f"    [oi] Already cached → {path.name}")
        try:
            df = pl.read_parquet(path)
            return len(df)
        except Exception:
            print("    Corrupted cache, re-downloading...")

    start_ms = int((datetime.now() - timedelta(days=days)).timestamp() * 1000)
    end_ms = int(time.time() * 1000)

    print(f"    [oi] Fetching {days}d of 15min OI...")
    rows = await fetch_open_interest(client, symbol, "15min", start_ms, end_ms)

    if not rows:
        print(f"    [oi] No data returned")
        return 0

    df = pl.DataFrame(
        rows,
        schema={
            "symbol": pl.Utf8,
            "openInterest": pl.Float64,
            "timestamp": pl.Int64,
        },
    ).sort("timestamp")

    df.write_parquet(path)
    print(f"    [oi] Saved {len(df)} rows → {path.name}")
    return len(df)


# ---------------------------------------------------------------------------
# Liquidations
# ---------------------------------------------------------------------------

async def fetch_liquidations(
    client: httpx.AsyncClient,
    symbol: str,
    start_ms: int,
    end_ms: int,
) -> list:
    """
    Fetch liquidation data.
    Bybit pushes allLiquidations every 500ms via WebSocket.
    The REST endpoint returns recent liquidations only (limited history).
    """
    all_rows = []

    params = {
        "category": "linear",
        "symbol": symbol,
        "limit": 200,
    }
    if start_ms:
        params["startTime"] = start_ms
    if end_ms:
        params["endTime"] = end_ms

    cursor = None
    page = 0

    while True:
        if cursor:
            params["cursor"] = cursor

        data = await _get(client, "/v5/market/liquidation", params, silent_404=True)
        if data.get("retCode") != 0:
            break

        result = data.get("result", {})
        entries = result.get("list", [])
        if not entries:
            break

        page += 1
        for e in entries:
            all_rows.append({
                "symbol": e.get("symbol", symbol),
                "side": e.get("side", ""),
                "size": float(e.get("size", 0)),
                "price": float(e.get("price", 0)),
                "updatedTime": int(e.get("updatedTime", 0)),
            })

        cursor = result.get("nextPageCursor", "")
        if not cursor:
            break
        if page > 500:
            break

    seen = set()
    unique = []
    for r in sorted(all_rows, key=lambda x: x["updatedTime"]):
        key = (r["updatedTime"], r["size"], r["price"])
        if key not in seen:
            seen.add(key)
            unique.append(r)
    return unique


async def download_liquidations(
    client: httpx.AsyncClient,
    symbol: str,
    days: int,
    force: bool,
) -> int:
    out_dir = OUTPUT_ROOT / "liquidations"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{symbol}.parquet"

    if not force and path.exists():
        print(f"    [liq] Already cached → {path.name}")
        try:
            df = pl.read_parquet(path)
            return len(df)
        except Exception:
            print("    Corrupted cache, re-downloading...")

    start_ms = int((datetime.now() - timedelta(days=days)).timestamp() * 1000)
    end_ms = int(time.time() * 1000)

    print(f"    [liq] Fetching {days}d of liquidations...")
    rows = await fetch_liquidations(client, symbol, start_ms, end_ms)

    if not rows:
        print(f"    [liq] No data returned (REST history may be limited to ~24h)")
        return 0

    df = pl.DataFrame(
        rows,
        schema={
            "symbol": pl.Utf8,
            "side": pl.Utf8,
            "size": pl.Float64,
            "price": pl.Float64,
            "updatedTime": pl.Int64,
        },
    ).sort("updatedTime")

    df.write_parquet(path)
    print(f"    [liq] Saved {len(df)} rows → {path.name}")
    return len(df)


# ---------------------------------------------------------------------------
# Summary / --print
# ---------------------------------------------------------------------------

def print_summary():
    if not OUTPUT_ROOT.exists():
        print("No data downloaded yet.")
        return

    print(f"\n{'Data Type':>25s}  {'Rows':>10s}  {'Earliest':>22s}  {'Latest':>22s}")
    print("─" * 85)

    # Klines (spot and linear) — stored in subdirectories by pair
    for kline_cat, kline_label in [("klines/spot", "Klines Spot"),
                                    ("klines/linear", "Klines Linear")]:
        d = OUTPUT_ROOT / kline_cat
        if not d.exists():
            continue
        for pair_dir in sorted(d.iterdir()):
            if not pair_dir.is_dir():
                continue
            for pq in sorted(pair_dir.glob("*.parquet")):
                try:
                    df = pl.read_parquet(pq)
                    n = len(df)
                    ts_col = "startTime"
                    earliest, latest = "", ""
                    if ts_col in df.columns and n > 0:
                        t_min = df[ts_col].min()
                        t_max = df[ts_col].max()
                        if t_min is not None:
                            earliest = datetime.fromtimestamp(t_min / 1000).strftime("%Y-%m-%d %H:%M")
                        if t_max is not None:
                            latest = datetime.fromtimestamp(t_max / 1000).strftime("%Y-%m-%d %H:%M")
                    label = f"{kline_label} {pair_dir.name}"
                    print(f"  {label:<25s}  {n:>10,}  {earliest:>22s}  {latest:>22s}")
                except Exception:
                    print(f"  {kline_label + ' ' + pq.stem:<25s}  {'ERR':>10s}")

    # Flat categories
    other_categories = {
        "funding": ("Funding Rate", "fundingRateTimestamp"),
        "open_interest": ("Open Interest", "timestamp"),
        "liquidations": ("Liquidations", "updatedTime"),
    }

    for rel_dir, (label, ts_col) in other_categories.items():
        d = OUTPUT_ROOT / rel_dir
        if not d.exists():
            continue
        for pq in sorted(d.glob("*.parquet")):
            try:
                df = pl.read_parquet(pq)
                n = len(df)
                earliest, latest = "", ""
                if ts_col in df.columns and n > 0:
                    t_min = df[ts_col].min()
                    t_max = df[ts_col].max()
                    if t_min is not None:
                        earliest = datetime.fromtimestamp(t_min / 1000).strftime("%Y-%m-%d %H:%M")
                    if t_max is not None:
                        latest = datetime.fromtimestamp(t_max / 1000).strftime("%Y-%m-%d %H:%M")
                print(f"  {label + ' ' + pq.stem:<25s}  {n:>10,}  {earliest:>22s}  {latest:>22s}")
            except Exception:
                print(f"  {label + ' ' + pq.stem:<25s}  {'ERR':>10s}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main():
    parser = argparse.ArgumentParser(
        description="Download Bybit historical data for lead-lag backtesting"
    )
    parser.add_argument(
        "--pair", nargs="*",
        help="Pairs, space or comma separated. Ex: --pair SOLUSDT,JUPUSDT or --pair SOLUSDT JUPUSDT",
    )
    parser.add_argument(
        "--days", type=int, default=30,
        help="Number of days of history (default: 30)",
    )
    parser.add_argument(
        "--force", action="store_true",
        help="Re-download even if cache exists",
    )
    parser.add_argument("--print", "--summary", dest="summary", action="store_true",
                        help="Print summary of available data")
    parser.add_argument("--skip-linear", action="store_true",
                        help="Skip linear perpetual klines (spot only)")
    parser.add_argument("--skip-funding", action="store_true",
                        help="Skip funding rate download")
    parser.add_argument("--skip-oi", action="store_true",
                        help="Skip open interest download")
    parser.add_argument("--skip-liq", action="store_true",
                        help="Skip liquidation download")
    args = parser.parse_args()

    if args.summary:
        print_summary()
        return

    pairs = []
    if args.pair:
        for token in args.pair:
            for part in token.split(","):
                part = part.strip().upper()
                if part:
                    pairs.append(part)
    pairs = pairs or DEFAULT_PAIRS
    days = args.days

    print(f"Bybit Downloader — {len(pairs)} pair(s) × {days} days")
    print(f"  Pairs: {', '.join(pairs)}")
    if args.force:
        print("  Mode: --force (re-download all)")
    if args.skip_linear:
        print("  Skipping: linear perpetual klines")
    if args.skip_funding:
        print("  Skipping: funding rate")
    if args.skip_oi:
        print("  Skipping: open interest")
    if args.skip_liq:
        print("  Skipping: liquidations")
    print()

    async with httpx.AsyncClient() as client:
        for symbol in pairs:
            print(f"▸ {symbol}")

            # Spot klines
            n = await download_klines_for_pair(
                client, symbol, "spot", days, args.force
            )

            # Linear/perpetual klines
            if not args.skip_linear:
                await download_klines_for_pair(
                    client, symbol, "linear", days, args.force
                )

            # Funding
            if not args.skip_funding:
                await download_funding(client, symbol, days, args.force)

            # Open interest
            if not args.skip_oi:
                await download_open_interest(client, symbol, days, args.force)

            # Liquidations
            if not args.skip_liq:
                await download_liquidations(client, symbol, days, args.force)

    print("\n✓ Done.")
    print_summary()

    print("\n⚠ Note: For 1s/5s/15s return computation, 1m klines are coarse.")
    print("  Use bybit_ws_collector.py (live WebSocket) for tick-level depth/trade data.")
    print("  Liquidations are best collected via WebSocket allLiquidation stream.")


if __name__ == "__main__":
    asyncio.run(main())
