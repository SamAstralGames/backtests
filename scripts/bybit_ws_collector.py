"""
Bybit WebSocket unified collector — real-time data for lead-lag backtesting.

Streams collected:
  trades          publicTrade.{symbol}          (spot)    real-time, up to 1024 trades/msg
  book_l2         orderbook.200.{symbol}        (spot)    100ms push, snapshot + delta
  ticker          tickers.{symbol}              (linear)  funding, OI, mark/index, BBO
  liquidations    allLiquidation.{symbol}       (linear)  500ms push

Fields per message type include 3 timestamps:
  exchange_ts   — from Bybit message payload
  recv_ts       — local time when message hits the process
  ingest_ts     — local time after parsing, before disk write

Output: data/raw/bybit/{stream_type}/{date}/{symbol}/part-*.parquet
Compression: zstd

Usage:
  python scripts/bybit/bybit_ws_collector.py
  python scripts/bybit/bybit_ws_collector.py --streams trades,book_l2,ticker,liq
  python scripts/bybit/bybit_ws_collector.py --pair SOLUSDT,JUPUSDT --duration 3600
  python scripts/bybit/bybit_ws_collector.py --flush-interval 5 --no-book
"""

import argparse
import asyncio
import hashlib
import json
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import polars as pl
import websockets
import websockets.exceptions

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
SPOT_WS_URL = "wss://stream.bybit.com/v5/public/spot"
LINEAR_WS_URL = "wss://stream.bybit.com/v5/public/linear"

OUTPUT_ROOT = Path("data/raw/bybit")

DEFAULT_PAIRS = ["SOLUSDT", "BTCUSDT", "JUPUSDT", "PYTHUSDT", "JTOUSDT"]

# Flush buffers
BUFFERS: dict[str, list[dict]] = {
    "trades": [],
    "book_l2": [],
    "ticker": [],
    "liquidations": [],
}

stop_event = asyncio.Event()
stats: dict[str, int] = defaultdict(int)


# ---------------------------------------------------------------------------
# Orderbook reconstruction (spot, L200)
# ---------------------------------------------------------------------------

class OrderBook:
    """Maintains a reconstructed L2 orderbook from snapshot + delta."""

    def __init__(self, symbol: str):
        self.symbol = symbol
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.seq: int = 0
        self.update_id: int = 0

    def apply_snapshot(self, data: dict):
        self.bids = {float(p): float(s) for p, s in data.get("b", [])}
        self.asks = {float(p): float(s) for p, s in data.get("a", [])}
        self.seq = data.get("seq", 0)
        self.update_id = data.get("u", 0)

    def apply_delta(self, data: dict):
        for p, s in data.get("b", []):
            price = float(p)
            size = float(s)
            if size == 0:
                self.bids.pop(price, None)
            else:
                self.bids[price] = size
        for p, s in data.get("a", []):
            price = float(p)
            size = float(s)
            if size == 0:
                self.asks.pop(price, None)
            else:
                self.asks[price] = size
        u = data.get("u", 0)
        if u:
            self.update_id = u
        seq = data.get("seq", 0)
        if seq:
            self.seq = seq

    def bbo(self) -> dict:
        """Return best bid/ask and spread."""
        best_bid = max(self.bids.keys()) if self.bids else None
        best_ask = min(self.asks.keys()) if self.asks else None
        bid_sz = self.bids.get(best_bid, 0) if best_bid else 0
        ask_sz = self.asks.get(best_ask, 0) if best_ask else 0
        spread = (best_ask - best_bid) if (best_bid and best_ask) else None
        mid = (best_bid + best_ask) / 2 if (best_bid and best_ask) else None

        # Top-10 levels for depth context
        top_bids = sorted(self.bids.items(), reverse=True)[:10]
        top_asks = sorted(self.asks.items())[:10]

        return {
            "best_bid": best_bid,
            "best_ask": best_ask,
            "bid_size": bid_sz,
            "ask_size": ask_sz,
            "spread": spread,
            "mid": mid,
            "bid_levels": json.dumps([[p, s] for p, s in top_bids]),
            "ask_levels": json.dumps([[p, s] for p, s in top_asks]),
            "num_bids": len(self.bids),
            "num_asks": len(self.asks),
            "seq": self.seq,
            "update_id": self.update_id,
        }


# Per-symbol book state
BOOKS: dict[str, OrderBook] = {}


# ---------------------------------------------------------------------------
# Message handlers
# ---------------------------------------------------------------------------

def handle_trade(msg: dict, recv_ms: int) -> list[dict]:
    """Parse publicTrade.{symbol} message. Returns list of trade rows."""
    ingest_ms = int(time.time() * 1000)
    topic = msg.get("topic", "")
    symbol = topic.replace("publicTrade.", "")
    rows = []
    for td in msg.get("data", []):
        rows.append({
            "exchange_ts": int(td["T"]),
            "recv_ts": recv_ms,
            "ingest_ts": ingest_ms,
            "symbol": symbol,
            "price": float(td["p"]),
            "size": float(td["v"]),
            "taker_side": td["S"],
            "trade_id": td["i"],
            "seq": int(td.get("seq", 0)),
        })
    return rows


def handle_orderbook(msg: dict, recv_ms: int) -> Optional[dict]:
    """Parse orderbook.200.{symbol} message. Returns a reconstructed BBO row."""
    ingest_ms = int(time.time() * 1000)
    topic = msg.get("topic", "")
    # topic = "orderbook.200.SOLUSDT"
    parts = topic.split(".")
    if len(parts) >= 3:
        symbol = parts[2]
    else:
        return None

    book = BOOKS.get(symbol)
    if book is None:
        book = OrderBook(symbol)
        BOOKS[symbol] = book

    data = msg.get("data", {})
    msg_type = msg.get("type", "")

    if msg_type == "snapshot":
        book.apply_snapshot(data)
    elif msg_type == "delta":
        book.apply_delta(data)
    else:
        return None

    row = book.bbo()
    row["exchange_ts"] = int(msg.get("ts", 0))
    row["recv_ts"] = recv_ms
    row["ingest_ts"] = ingest_ms
    row["symbol"] = symbol
    row["type"] = msg_type
    return row


def handle_ticker(msg: dict, recv_ms: int) -> Optional[dict]:
    """Parse tickers.{symbol} message (linear). Returns one row."""
    ingest_ms = int(time.time() * 1000)
    data = msg.get("data", {})
    if not data:
        return None
    return {
        "exchange_ts": int(msg.get("ts", 0)),
        "recv_ts": recv_ms,
        "ingest_ts": ingest_ms,
        "symbol": data.get("symbol", ""),
        "last_price": float(data.get("lastPrice", 0)),
        "index_price": float(data.get("indexPrice", 0)),
        "mark_price": float(data.get("markPrice", 0)),
        "open_interest": float(data.get("openInterest", 0)),
        "open_interest_value": float(data.get("openInterestValue", 0)),
        "funding_rate": float(data.get("fundingRate", 0)),
        "next_funding_time": int(data.get("nextFundingTime", 0)),
        "bid1_price": float(data.get("bid1Price", 0)),
        "ask1_price": float(data.get("ask1Price", 0)),
        "bid1_size": float(data.get("bid1Size", 0)),
        "ask1_size": float(data.get("ask1Size", 0)),
        "price_24h_pcnt": float(data.get("price24hPcnt", 0)),
        "turnover_24h": float(data.get("turnover24h", 0)),
        "volume_24h": float(data.get("volume24h", 0)),
    }


def handle_liquidation(msg: dict, recv_ms: int) -> list[dict]:
    """Parse allLiquidation.{symbol} message. S=Buy means long was liquidated."""
    ingest_ms = int(time.time() * 1000)
    topic = msg.get("topic", "")
    symbol = topic.replace("allLiquidation.", "")
    rows = []
    for td in msg.get("data", []):
        rows.append({
            "exchange_ts": int(td.get("T", 0)),
            "recv_ts": recv_ms,
            "ingest_ts": ingest_ms,
            "symbol": symbol,
            "price": float(td.get("p", 0)),
            "size": float(td.get("v", 0)),
            "side": td.get("S", ""),  # Buy = long liquidated, Sell = short liquidated
        })
    return rows


# Map topic prefix → (buffer_key, handler_fn)
TOPIC_DISPATCH = [
    ("publicTrade.", "trades", handle_trade),
    ("orderbook.", "book_l2", handle_orderbook),
    ("tickers.", "ticker", handle_ticker),
    ("allLiquidation.", "liquidations", handle_liquidation),
]


def dispatch(msg: dict, recv_ms: int):
    """Route an incoming WS message to the correct handler and buffer."""
    topic = msg.get("topic", "")
    for prefix, buf_key, handler in TOPIC_DISPATCH:
        if topic.startswith(prefix):
            result = handler(msg, recv_ms)
            if result:
                if isinstance(result, list):
                    BUFFERS[buf_key].extend(result)
                    stats[f"{buf_key}_rows"] += len(result)
                else:
                    BUFFERS[buf_key].append(result)
                    stats[f"{buf_key}_rows"] += 1
            stats[f"{buf_key}_msgs"] += 1
            break


# ---------------------------------------------------------------------------
# I/O
# ---------------------------------------------------------------------------

SCHEMAS = {
    "trades": {
        "exchange_ts": pl.Int64,
        "recv_ts": pl.Int64,
        "ingest_ts": pl.Int64,
        "symbol": pl.Utf8,
        "price": pl.Float64,
        "size": pl.Float64,
        "taker_side": pl.Utf8,
        "trade_id": pl.Utf8,
        "seq": pl.Int64,
    },
    "book_l2": {
        "exchange_ts": pl.Int64,
        "recv_ts": pl.Int64,
        "ingest_ts": pl.Int64,
        "symbol": pl.Utf8,
        "type": pl.Utf8,
        "best_bid": pl.Float64,
        "best_ask": pl.Float64,
        "bid_size": pl.Float64,
        "ask_size": pl.Float64,
        "spread": pl.Float64,
        "mid": pl.Float64,
        "bid_levels": pl.Utf8,
        "ask_levels": pl.Utf8,
        "num_bids": pl.Int64,
        "num_asks": pl.Int64,
        "seq": pl.Int64,
        "update_id": pl.Int64,
    },
    "ticker": {
        "exchange_ts": pl.Int64,
        "recv_ts": pl.Int64,
        "ingest_ts": pl.Int64,
        "symbol": pl.Utf8,
        "last_price": pl.Float64,
        "index_price": pl.Float64,
        "mark_price": pl.Float64,
        "open_interest": pl.Float64,
        "open_interest_value": pl.Float64,
        "funding_rate": pl.Float64,
        "next_funding_time": pl.Int64,
        "bid1_price": pl.Float64,
        "ask1_price": pl.Float64,
        "bid1_size": pl.Float64,
        "ask1_size": pl.Float64,
        "price_24h_pcnt": pl.Float64,
        "turnover_24h": pl.Float64,
        "volume_24h": pl.Float64,
    },
    "liquidations": {
        "exchange_ts": pl.Int64,
        "recv_ts": pl.Int64,
        "ingest_ts": pl.Int64,
        "symbol": pl.Utf8,
        "price": pl.Float64,
        "size": pl.Float64,
        "side": pl.Utf8,
    },
}


def checksum_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:16]


async def flush_buffer(stream: str):
    """Write buffered rows to date/symbol-partitioned parquet files."""
    rows = BUFFERS[stream]
    if not rows:
        return

    try:
        df = pl.DataFrame(rows, schema=SCHEMAS[stream])

        if "symbol" not in df.columns:
            print(f"  [flush:{stream}] No symbol column, skipping")
            BUFFERS[stream].clear()
            return

        symbols = df["symbol"].unique().to_list()

        for sym in symbols:
            sym_df = df.filter(pl.col("symbol") == sym)

            # Determine date partition from exchange_ts (fallback: recv_ts)
            first_ts = sym_df["exchange_ts"].min()
            if first_ts is not None and first_ts > 0:
                dt = datetime.fromtimestamp(first_ts / 1000, tz=timezone.utc)
            else:
                dt = datetime.now(timezone.utc)
            date_str = dt.strftime("%Y-%m-%d")

            out_dir = OUTPUT_ROOT / stream / date_str / sym
            out_dir.mkdir(parents=True, exist_ok=True)

            # Increment part file
            existing = sorted(out_dir.glob("part-*.parquet"))
            part_idx = len(existing)
            path = out_dir / f"part-{part_idx:04d}.parquet"

            # Drop symbol column (redundant with directory) but keep for self-containedness
            # Write with zstd
            sym_df.write_parquet(
                path,
                compression="zstd",
                compression_level=3,
            )

            # Checksum
            ck = checksum_sha256(path.read_bytes())
            ck_path = out_dir / f"part-{part_idx:04d}.sha256"
            ck_path.write_text(f"{ck}  part-{part_idx:04d}.parquet\n")

        BUFFERS[stream].clear()
    except Exception as e:
        print(f"  [flush:{stream}] Error: {e}")


async def flush_all():
    for stream in BUFFERS:
        await flush_buffer(stream)


async def periodic_flush(interval: int):
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
            break
        except asyncio.TimeoutError:
            await flush_all()


async def stats_reporter():
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=30)
            break
        except asyncio.TimeoutError:
            parts = []
            for stream in ["trades", "book_l2", "ticker", "liquidations"]:
                msgs = stats.get(f"{stream}_msgs", 0)
                rows = stats.get(f"{stream}_rows", 0)
                buf = len(BUFFERS[stream])
                if msgs or rows:
                    parts.append(f"{stream}: {msgs}m/{rows}r/{buf}b")
            lat = stats.get("latency_sum", 0)
            lat_n = stats.get("latency_count", 1)
            avg_lat = lat / lat_n if lat_n > 0 else 0
            parts.append(f"avg_lat={avg_lat:.1f}ms")
            print(f"  [stats] {' | '.join(parts)}")


# ---------------------------------------------------------------------------
# WebSocket connections
# ---------------------------------------------------------------------------

async def connect_and_listen(
    url: str,
    topics: list[str],
    queue: asyncio.Queue,
    label: str,
):
    """Connect to Bybit WS, subscribe, feed messages to queue."""
    subscribe_msg = json.dumps({
        "req_id": f"collector_{label}",
        "op": "subscribe",
        "args": topics,
    })

    backoff = 1
    while not stop_event.is_set():
        try:
            async with websockets.connect(
                url,
                ping_interval=20,
                ping_timeout=10,
                max_size=2**24,
            ) as ws:
                await ws.send(subscribe_msg)
                resp = await asyncio.wait_for(ws.recv(), timeout=5)
                print(f"  [{label}] Connected ({len(topics)} topics), resp: {resp[:120]}...")
                backoff = 1

                while not stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=30)
                    except asyncio.TimeoutError:
                        try:
                            pong = await ws.ping()
                            await asyncio.wait_for(pong, timeout=5)
                        except Exception:
                            print(f"  [{label}] Ping timeout, reconnecting...")
                            break
                        continue

                    recv_ms = int(time.time() * 1000)
                    msg = json.loads(raw)

                    if "topic" not in msg:
                        continue

                    # Track latency: difference between local recv and exchange timestamp
                    if "ts" in msg and msg["ts"]:
                        lat = recv_ms - int(msg["ts"])
                        stats["latency_sum"] += lat
                        stats["latency_count"] += 1

                    # Non-blocking put with drop on full
                    try:
                        queue.put_nowait((msg, recv_ms))
                    except asyncio.QueueFull:
                        stats["dropped"] += 1

        except (websockets.exceptions.ConnectionClosed,
                websockets.exceptions.WebSocketException,
                OSError) as e:
            if stop_event.is_set():
                break
            print(f"  [{label}] Disconnected: {e}. Reconnect in {backoff}s...")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)
        except Exception as e:
            if stop_event.is_set():
                break
            print(f"  [{label}] Error: {e}. Retry in {backoff}s...")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------

async def consumer(queue: asyncio.Queue):
    while not stop_event.is_set():
        try:
            msg, recv_ms = await asyncio.wait_for(queue.get(), timeout=1)
        except asyncio.TimeoutError:
            continue
        dispatch(msg, recv_ms)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_pairs(raw: list[str] | None) -> list[str]:
    if not raw:
        return DEFAULT_PAIRS
    out = []
    for token in raw:
        for part in token.split(","):
            part = part.strip().upper()
            if part:
                out.append(part)
    return out or DEFAULT_PAIRS


async def main():
    parser = argparse.ArgumentParser(
        description="Bybit WebSocket unified collector — trades, L2 book, ticker, liquidations"
    )
    parser.add_argument(
        "--pair", nargs="*",
        help="Pairs to stream. Default: SOLUSDT,BTCUSDT,JUPUSDT,PYTHUSDT,JTOUSDT",
    )
    parser.add_argument(
        "--streams",
        help="Streams to collect, comma-separated. Default: trades,book_l2,ticker,liq",
    )
    parser.add_argument(
        "--flush-interval", type=int, default=10,
        help="Flush buffers to disk every N seconds (default: 10)",
    )
    parser.add_argument(
        "--duration", type=int, default=0,
        help="Run for N seconds then exit (0 = forever)",
    )
    parser.add_argument(
        "--output", type=str, default="data/raw/bybit",
        help="Output root directory",
    )
    parser.add_argument(
        "--no-book", action="store_true",
        help="Disable orderbook stream (orderbook.200)",
    )
    parser.add_argument(
        "--no-ticker", action="store_true",
        help="Disable ticker stream",
    )
    parser.add_argument(
        "--no-liq", action="store_true",
        help="Disable liquidation stream",
    )
    parser.add_argument(
        "--no-trades", action="store_true",
        help="Disable trade stream",
    )
    args = parser.parse_args()

    pairs = parse_pairs(args.pair)

    # Determine which streams to activate
    stream_flags = {
        "trades": not args.no_trades,
        "book_l2": not args.no_book,
        "ticker": not args.no_ticker,
        "liquidations": not args.no_liq,
    }
    if args.streams:
        selected = set(s.strip().lower() for s in args.streams.split(","))
        # Aliases
        alias = {"liq": "liquidations", "book": "book_l2", "trades": "trades", "ticker": "ticker"}
        resolved = set()
        for s in selected:
            resolved.add(alias.get(s, s))
        for k in stream_flags:
            stream_flags[k] = k in resolved

    global OUTPUT_ROOT
    OUTPUT_ROOT = Path(args.output)
    OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)

    active = [k for k, v in stream_flags.items() if v]
    print(f"Bybit WS Unified Collector")
    print(f"  Pairs: {', '.join(pairs)}")
    print(f"  Streams: {', '.join(active)}")
    print(f"  Flush every {args.flush_interval}s")
    if args.duration:
        print(f"  Duration: {args.duration}s")
    print(f"  Output: {OUTPUT_ROOT.resolve()}")
    print()

    # Build topic lists per WS connection
    spot_topics = []
    linear_topics = []

    if stream_flags["trades"]:
        for p in pairs:
            spot_topics.append(f"publicTrade.{p}")
    if stream_flags["book_l2"]:
        for p in pairs:
            spot_topics.append(f"orderbook.200.{p}")
    if stream_flags["ticker"]:
        for p in pairs:
            linear_topics.append(f"tickers.{p}")
    if stream_flags["liquidations"]:
        for p in pairs:
            linear_topics.append(f"allLiquidation.{p}")

    # Signal handler
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    queue = asyncio.Queue(maxsize=50000)

    tasks = [asyncio.create_task(consumer(queue)),
             asyncio.create_task(periodic_flush(args.flush_interval)),
             asyncio.create_task(stats_reporter())]

    if spot_topics:
        tasks.append(asyncio.create_task(
            connect_and_listen(SPOT_WS_URL, spot_topics, queue, "spot")
        ))
    else:
        print("  ⚠ No spot topics — skipping spot WS")

    if linear_topics:
        tasks.append(asyncio.create_task(
            connect_and_listen(LINEAR_WS_URL, linear_topics, queue, "linear")
        ))
    else:
        print("  ⚠ No linear topics — skipping linear WS")

    if args.duration:
        async def auto_stop():
            await asyncio.sleep(args.duration)
            print(f"\n  Duration reached ({args.duration}s), stopping...")
            stop_event.set()
        tasks.append(asyncio.create_task(auto_stop()))

    await stop_event.wait()

    # Clean shutdown
    print("\nStopping...")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    await flush_all()

    print(f"Done.")
    for stream in ["trades", "book_l2", "ticker", "liquidations"]:
        msgs = stats.get(f"{stream}_msgs", 0)
        rows = stats.get(f"{stream}_rows", 0)
        if msgs or rows:
            print(f"  {stream}: {msgs} messages, {rows} rows")
    print(f"  Dropped: {stats.get('dropped', 0)} messages")
    lat_n = stats.get("latency_count", 1)
    if lat_n > 1:
        avg_lat = stats["latency_sum"] / lat_n
        print(f"  Avg latency (recv - exchange): {avg_lat:.1f} ms ({lat_n} samples)")


if __name__ == "__main__":
    asyncio.run(main())
