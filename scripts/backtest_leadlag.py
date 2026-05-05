"""
Lead-lag backtest: SOL impulse → ecosystem coins (JUP/PYTH/JTO).

Reads raw book_l2 data from bybit_ws_collector.py.
Simulates execution with realistic entry/exit prices, fees, slippage, latency,
including the SOL hedge leg.

First output: mispricing → future return curve (the key validation metric).

Usage:
  python scripts/bybit/backtest_leadlag.py --date 2026-05-04
  python scripts/bybit/backtest_leadlag.py --date 2026-05-04 --lead SOLUSDT --lag JUPUSDT
  python scripts/bybit/backtest_leadlag.py --date 2026-05-04 --plot --debug
"""

import argparse
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import numpy as np
import polars as pl

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
RAW_ROOT = Path("data/raw/bybit")

DEFAULT_LEAD = "SOLUSDT"
DEFAULT_LAGS = ["JUPUSDT", "PYTHUSDT", "JTOUSDT"]
DEFAULT_BTC = "BTCUSDT"

# Grid & latency
GRID_MS = 100                 # 100ms resolution for execution
LATENCY_MS = 20               # baseline one-way latency

# Strategy thresholds
IMPULSE_THRESHOLD_BPS = 5.0   # SOL must move at least N bps
BTC_CONTRADICTION_BPS = 3.0   # BTC must not move opposite
MAX_SPREAD_BPS = 20.0         # reject if spread > N bps
MIN_EDGE_BPS = 5.0            # mispricing must exceed cost + this margin
COOLDOWN_MS = 5000            # min time between independent signals

# Exit horizons (seconds)
EXIT_HORIZONS = [10, 30, 120]

# Fee tiers (basis points) — adjust to your actual Bybit tier
TAKER_FEE_LEAD_BPS = 5.5      # SOL taker fee
TAKER_FEE_LAG_BPS = 5.5       # JUP/PYTH/JTO taker fee
TAKER_FEE_BTC_BPS = 5.5

# ---------------------------------------------------------------------------
# Data loading
# ---------------------------------------------------------------------------

def load_book_l2(date_str: str, symbol: str) -> pl.DataFrame:
    """Load all book_l2 part files for a symbol/date, sort by exchange_ts."""
    d = RAW_ROOT / "book_l2" / date_str / symbol
    if not d.exists():
        raise FileNotFoundError(f"No book_l2 data for {symbol} on {date_str}: {d}")
    files = sorted(d.glob("part-*.parquet"))
    if not files:
        raise FileNotFoundError(f"No part files in {d}")
    dfs = [pl.read_parquet(f) for f in files]
    df = pl.concat(dfs, how="vertical")
    df = df.unique(subset=["exchange_ts"], keep="last").sort("exchange_ts")
    return df


# ---------------------------------------------------------------------------
# Feature preparation
# ---------------------------------------------------------------------------

def prepare_features(
    date_str: str,
    lead: str,
    lags: list[str],
    btc: str,
    grid_ms: int = GRID_MS,
) -> pl.DataFrame:
    """
    Load book_l2 data, align on common grid, compute returns/spreads/imbalances.
    Uses INTERSECTION of time ranges + BACKWARD asof join (no future leak).
    """
    symbols = [lead] + lags + [btc]
    raw_dfs = {}
    mins = []
    maxs = []

    for sym in symbols:
        raw = load_book_l2(date_str, sym).sort("exchange_ts")
        raw_dfs[sym] = raw
        sym_min = raw["exchange_ts"].min()
        sym_max = raw["exchange_ts"].max()
        if sym_min is not None:
            mins.append(sym_min)
        if sym_max is not None:
            maxs.append(sym_max)

    if not mins or not maxs:
        raise ValueError("No data for any symbol")

    # INTERSECTION: start from the latest start, end at the earliest end
    t_min = max(mins)
    t_max = min(maxs)
    if t_max <= t_min:
        raise ValueError(f"No overlapping data: ranges={list(zip(mins, maxs))}")

    t_min = int(t_min)
    t_max = int(t_max)

    grid_ts = list(range(t_min, t_max + grid_ms, grid_ms))
    grid_df = pl.DataFrame({"exchange_ts": grid_ts})
    print(f"  Grid: {len(grid_ts)} points @ {grid_ms}ms, "
          f"{datetime.fromtimestamp(t_min/1000, tz=timezone.utc).strftime('%H:%M:%S')} → "
          f"{datetime.fromtimestamp(t_max/1000, tz=timezone.utc).strftime('%H:%M:%S')}")

    # Resample each symbol to the shared grid with BACKWARD asof (last known ≤ t)
    symbol_grids = {}
    for sym in symbols:
        raw = raw_dfs[sym]
        sub = raw.select([
            "exchange_ts",
            pl.col("mid"),
            pl.col("best_bid"),
            pl.col("best_ask"),
            pl.col("spread"),
            pl.col("bid_size"),
            pl.col("ask_size"),
        ]).sort("exchange_ts")

        # BACKWARD: use the most recent past observation (no lookahead)
        resampled = grid_df.join_asof(
            sub,
            on="exchange_ts",
            strategy="backward",
        )
        # Fill leading nulls by forward-fill (only within available data range)
        resampled = resampled.fill_null(strategy="forward")

        cols_map = {
            "mid": f"mid_{sym}",
            "best_bid": f"bid_{sym}",
            "best_ask": f"ask_{sym}",
            "spread": f"spread_{sym}",
            "bid_size": f"bid_sz_{sym}",
            "ask_size": f"ask_sz_{sym}",
        }
        resampled = resampled.rename(cols_map)
        symbol_grids[sym] = resampled

    # Merge on shared grid (exact match now works since same grid)
    result = symbol_grids[symbols[0]]
    for sym in symbols[1:]:
        result = result.join(symbol_grids[sym], on="exchange_ts", how="inner")

    # Drop rows where lead mid is null
    result = result.filter(pl.col(f"mid_{lead}").is_not_null())

    if len(result) == 0:
        raise ValueError("No aligned data after merge")

    # Compute returns at each horizon (grid steps)
    horizons_steps = {
        h: max(1, h * 1000 // grid_ms) for h in [1, 5, 15, 30, 60, 120]
    }
    for sym in symbols:
        mid_col = f"mid_{sym}"
        for h, steps in horizons_steps.items():
            lagged = result[mid_col].shift(steps)
            result = result.with_columns(
                ((pl.col(mid_col) / lagged).log() * 10000).alias(f"r_{sym}_{h}s")
            )

    # Spread in bps
    for sym in symbols:
        result = result.with_columns(
            ((pl.col(f"spread_{sym}") / pl.col(f"mid_{sym}")) * 10000)
            .alias(f"spread_bps_{sym}")
        )

    # Book imbalance
    for sym in symbols:
        bid_sz = pl.col(f"bid_sz_{sym}")
        ask_sz = pl.col(f"ask_sz_{sym}")
        result = result.with_columns(
            ((bid_sz - ask_sz) / (bid_sz + ask_sz + 1e-12)).alias(f"imbalance_{sym}")
        )

    result = result.fill_null(strategy="forward")
    return result, horizons_steps


# ---------------------------------------------------------------------------
# Rolling beta (no lookahead)
# ---------------------------------------------------------------------------

def rolling_beta(
    df: pl.DataFrame,
    lead: str,
    lag: str,
    horizon: int,
    idx: int,
    window_steps: int = 3600,  # 1h lookback at 1s grid → 3600; at 100ms → 36000
) -> float:
    """
    Estimate beta using only data up to (but not including) idx.
    Falls back to 1.5 if insufficient data.
    """
    start = max(0, idx - window_steps)
    if idx - start < 100:
        return 1.5

    lead_col = f"r_{lead}_{horizon}s"
    lag_col = f"r_{lag}_{horizon}s"

    x = df[lead_col].slice(start, idx - start).drop_nulls().to_numpy()
    y = df[lag_col].slice(start, idx - start).drop_nulls().to_numpy()

    min_len = min(len(x), len(y))
    if min_len < 50:
        return 1.5

    x = x[-min_len:]
    y = y[-min_len:]
    cov = np.cov(x, y)[0, 1]
    var = np.var(x)
    if var < 1e-12:
        return 1.5
    beta = cov / var
    return float(max(0.5, min(3.0, beta)))


# ---------------------------------------------------------------------------
# Backtest engine
# ---------------------------------------------------------------------------

def run_backtest(
    df: pl.DataFrame,
    lead: str,
    lag: str,
    btc: str,
    horizon: int = 5,
    impulse_threshold_bps: float = IMPULSE_THRESHOLD_BPS,
    btc_contradiction_bps: float = BTC_CONTRADICTION_BPS,
    max_spread_bps: float = MAX_SPREAD_BPS,
    latency_ms: int = LATENCY_MS,
    grid_ms: int = GRID_MS,
    hedge_ratio: float = 1.0,
    cooldown_ms: int = COOLDOWN_MS,
    debug: bool = False,
) -> pl.DataFrame:
    """
    Run lead-lag backtest with hedged execution.

    For a long laggard signal:
      - long laggard at ask_lag[t + latency]
      - short SOL at bid_SOL[t + latency] scaled by hedge_ratio * beta
      - exit long at bid_lag[exit_t], exit short at ask_SOL[exit_t]

    hedge_ratio: 0.0 = no hedge, 0.5 = half hedge, 1.0 = full beta hedge.
    """
    n = len(df)
    latency_steps = max(1, math.ceil(latency_ms / grid_ms))
    max_exit = max(EXIT_HORIZONS)
    max_exit_steps = max_exit * 1000 // grid_ms

    results = []
    debug_printed = 0
    MAX_DEBUG = 10

    # Diagnostic counters
    diag = {"candidate": 0, "no_impulse": 0, "btc_filter": 0, "spread_filter": 0,
            "no_r_lag": 0, "entry_fail": 0, "exit_fail": 0, "cost_reject": 0,
            "cooldown": 0, "passed": 0}
    last_signal_ts = -10**18

    for i in range(horizon * 1000 // grid_ms + latency_steps + 1,
                   n - max_exit_steps - latency_steps - 1):
        row = df.row(i, named=True)

        # ── Signal: SOL impulse ──
        r_lead = row.get(f"r_{lead}_{horizon}s")
        if r_lead is None or abs(r_lead) <= impulse_threshold_bps:
            diag["no_impulse"] += 1
            continue

        is_pump = r_lead > 0
        diag["candidate"] += 1

        # ── Cooldown: skip if within cooldown of previous signal ──
        current_ts = row.get("exchange_ts", 0)
        if current_ts and current_ts - last_signal_ts < cooldown_ms:
            diag["cooldown"] += 1; continue
        last_signal_ts = current_ts

        # ── BTC filter ──
        r_btc = row.get(f"r_{btc}_{horizon}s")
        if r_btc is not None:
            if is_pump and r_btc < -btc_contradiction_bps:
                diag["btc_filter"] += 1; continue
            if not is_pump and r_btc > btc_contradiction_bps:
                diag["btc_filter"] += 1; continue

        # ── Spread checks ──
        spread_lag = row.get(f"spread_bps_{lag}")
        if spread_lag is None or spread_lag > max_spread_bps or spread_lag <= 0:
            diag["spread_filter"] += 1; continue
        spread_lead = row.get(f"spread_bps_{lead}")
        if spread_lead is None or spread_lead > max_spread_bps or spread_lead <= 0:
            diag["spread_filter"] += 1; continue

        # ── Rolling beta (no lookahead) ──
        beta = rolling_beta(df, lead, lag, horizon, i)

        # ── Mispricing ──
        r_lag = row.get(f"r_{lag}_{horizon}s")
        if r_lag is None:
            diag["no_r_lag"] += 1; continue

        expected_return = beta * r_lead  # signed: positive for pump, negative for dump
        mispricing = expected_return - r_lag  # + = laggard underpriced (long it)
        if is_pump:
            side = "long"
        else:
            side = "short"
            mispricing = -mispricing  # + = laggard overpriced (short it)

        # ── Cost per leg ──
        cost_lag_total = spread_lag + 2 * TAKER_FEE_LAG_BPS
        cost_lead_total = spread_lead + 2 * TAKER_FEE_LEAD_BPS
        total_cost = cost_lag_total + cost_lead_total * beta * hedge_ratio

        # Track whether this signal is economically tradable
        tradable = mispricing > total_cost + MIN_EDGE_BPS
        if not tradable:
            diag["cost_reject"] += 1

        # ── Entry prices at t + latency ──
        entry_idx = i + latency_steps
        if entry_idx >= n:
            diag["entry_fail"] += 1; continue
        entry_row = df.row(entry_idx, named=True)

        if side == "long":
            entry_lag_px = entry_row.get(f"ask_{lag}")
            entry_lead_px = entry_row.get(f"bid_{lead}")
        else:
            entry_lag_px = entry_row.get(f"bid_{lag}")
            entry_lead_px = entry_row.get(f"ask_{lead}")

        if (entry_lag_px is None or entry_lag_px <= 0 or
            entry_lead_px is None or entry_lead_px <= 0):
            diag["entry_fail"] += 1; continue

        # Depth check (skip if no size at best level)
        if side == "long":
            depth_ok = (entry_row.get(f"ask_sz_{lag}", 0) or 0) > 0
            hedge_depth_ok = (entry_row.get(f"bid_sz_{lead}", 0) or 0) > 0
        else:
            depth_ok = (entry_row.get(f"bid_sz_{lag}", 0) or 0) > 0
            hedge_depth_ok = (entry_row.get(f"ask_sz_{lead}", 0) or 0) > 0
        if not depth_ok or not hedge_depth_ok:
            diag["entry_fail"] += 1; continue

        # ── Compute future returns at each exit horizon ──
        # Store for ALL candidate signals (for mispricing curve), not just tradable ones
        for exit_h in EXIT_HORIZONS:
            exit_steps = exit_h * 1000 // grid_ms
            exit_idx = i + exit_steps
            if exit_idx >= n:
                continue
            exit_row_data = df.row(exit_idx, named=True)

            if side == "long":
                exit_lag_px = exit_row_data.get(f"bid_{lag}")
                exit_lead_px = exit_row_data.get(f"ask_{lead}")
            else:
                exit_lag_px = exit_row_data.get(f"ask_{lag}")
                exit_lead_px = exit_row_data.get(f"bid_{lead}")

            if (exit_lag_px is None or exit_lag_px <= 0 or
                exit_lead_px is None or exit_lead_px <= 0 or
                entry_lag_px <= 0 or entry_lead_px <= 0):
                continue

            # PnL laggard leg (gross)
            if side == "long":
                lag_ret_bps = (exit_lag_px / entry_lag_px - 1) * 10000
            else:
                lag_ret_bps = (entry_lag_px / exit_lag_px - 1) * 10000

            # PnL hedge leg (gross)
            if side == "long":
                hedge_ret_bps = (entry_lead_px / exit_lead_px - 1) * 10000
            else:
                hedge_ret_bps = (exit_lead_px / entry_lead_px - 1) * 10000

            hedged_gross = lag_ret_bps + beta * hedge_ratio * hedge_ret_bps
            hedged_net = hedged_gross - total_cost

            results.append({
                "ts": row["exchange_ts"],
                "signal_side": side,
                "exit_horizon_s": exit_h,
                "r_lead_bps": r_lead,
                "r_lag_bps": r_lag,
                "r_btc_bps": r_btc,
                "beta": beta,
                "hedge_ratio": hedge_ratio,
                "expected_bps": expected_return,
                "mispricing_bps": mispricing,
                "spread_lag_bps": spread_lag,
                "spread_lead_bps": spread_lead,
                "cost_lag_bps": cost_lag_total,
                "cost_hedge_bps": cost_lead_total * beta * hedge_ratio,
                "total_cost_bps": total_cost,
                "tradable": tradable,
                "entry_lag_px": entry_lag_px,
                "entry_lead_px": entry_lead_px,
                "exit_lag_px": exit_lag_px,
                "exit_lead_px": exit_lead_px,
                "lag_gross_bps": lag_ret_bps,
                "hedge_gross_bps": hedge_ret_bps,
                "hedged_gross_bps": hedged_gross,
                "hedged_net_bps": hedged_net,
            })

        if tradable:
            diag["passed"] += 1

        # Debug: print first N trade details
        if debug and debug_printed < MAX_DEBUG and results:
            last = results[-1]
            print(f"\n  [debug trade {debug_printed+1}]")
            print(f"    t={last['ts']} side={last['signal_side']} exit={last['exit_horizon_s']}s")
            print(f"    r_lead={last['r_lead_bps']:+.2f} r_lag={last['r_lag_bps']:+.2f} "
                  f"r_btc={last['r_btc_bps']:+.2f}  beta={last['beta']:.3f}")
            print(f"    mispricing={last['mispricing_bps']:+.2f}  total_cost={last['total_cost_bps']:.2f}")
            print(f"    entry: lag={last['entry_lag_px']:.6f} lead={last['entry_lead_px']:.4f}")
            print(f"    exit:  lag={last['exit_lag_px']:.6f} lead={last['exit_lead_px']:.4f}")
            print(f"    gross: lag={last['lag_gross_bps']:+.2f} hedge={last['hedge_gross_bps']:+.2f} "
                  f"hedged={last['hedged_gross_bps']:+.2f}")
            print(f"    net hedged={last['hedged_net_bps']:+.2f}")
            debug_printed += 1

    if not results:
        print("  WARNING: No signals generated.")
        print(f"  Diagnostics: {diag}")
        return pl.DataFrame(), diag

    # Print diagnostic filter breakdown
    print(f"  Signal diagnostics:")
    for k, v in sorted(diag.items(), key=lambda x: -x[1]):
        if v > 0:
            print(f"    {k}: {v}")

    tradable_count = sum(1 for r in results if r["tradable"])
    print(f"    tradable signals: {tradable_count}/{len(results)} "
          f"({tradable_count/max(1,len(results))*100:.1f}%)")
    print(f"    max mispricing: {max(r['mispricing_bps'] for r in results):.2f} bps")
    print(f"    min total cost: {min(r['total_cost_bps'] for r in results):.2f} bps")

    return pl.DataFrame(results), diag


# ---------------------------------------------------------------------------
# Mispricing curve analysis
# ---------------------------------------------------------------------------

def analyze_mispricing_curve(trades: pl.DataFrame, n_buckets: int = 10, label: str = ""):
    """Bucket mispricing and compute average hedged gross return per bucket."""
    if len(trades) == 0:
        print("  No trades to analyze.")
        return

    prefix = f"[{label}] " if label else ""

    for exit_h in EXIT_HORIZONS:
        subset = trades.filter(pl.col("exit_horizon_s") == exit_h)
        if len(subset) < 10:
            print(f"  Too few samples for {exit_h}s exit ({len(subset)}), skipping")
            continue

        col = "hedged_gross_bps"
        misp = subset["mispricing_bps"]
        q_min = misp.min()
        q_max = misp.max()
        if q_min is None or q_max is None or q_min == q_max:
            subset = subset.with_columns(pl.lit(0).alias("bucket"))
        else:
            step = (q_max - q_min) / n_buckets
            subset = subset.with_columns(
                ((pl.col("mispricing_bps") - q_min) / step)
                .cast(pl.Int64).clip(0, n_buckets - 1).alias("bucket")
            )

        grouped = subset.group_by("bucket").agg([
            pl.col(col).mean().alias("avg_gross_bps"),
            pl.col(col).std().alias("std_gross_bps"),
            pl.col("total_cost_bps").mean().alias("avg_cost_bps"),
            pl.col(col).count().alias("n"),
            pl.col("mispricing_bps").mean().alias("avg_mispricing_bps"),
            (pl.col(col) - pl.col("total_cost_bps")).mean().alias("avg_net_bps"),
        ]).sort("bucket")

        print(f"\n  Mispricing curve (HEDGED gross) — {exit_h}s exit:")
        print(f"  {'Bucket':>6s}  {'N':>6s}  {'Avg Mispricing':>15s}  "
              f"{'Gross':>10s}  {'Cost':>8s}  {'Net':>10s}  {'Std':>8s}")
        print(f"  {'─'*78}")
        for row in grouped.iter_rows(named=True):
            print(f"  {row['bucket']:>6}  {row['n']:>6}  "
                  f"{(row['avg_mispricing_bps'] or 0):>+15.2f}  "
                  f"{(row['avg_gross_bps'] or 0):>+10.2f}  "
                  f"{(row['avg_cost_bps'] or 0):>8.1f}  "
                  f"{(row['avg_net_bps'] or 0):>+10.1f}  "
                  f"{(row['std_gross_bps'] or 0):>8.2f}")

        # Spearman rank correlation
        valid_np = subset.select([
            pl.col("mispricing_bps"),
            pl.col(col),
        ]).drop_nulls().to_numpy()
        if len(valid_np) > 5:
            from scipy.stats import spearmanr
            corr, pval = spearmanr(valid_np[:, 0], valid_np[:, 1])
            sig = "***" if pval < 0.01 else "*" if pval < 0.05 else "(ns)"
            print(f"  Spearman r(mispricing, gross) = {corr:+.4f} p={pval:.4f} {sig}")


# ---------------------------------------------------------------------------
# PnL summary
# ---------------------------------------------------------------------------

def pnl_summary(trades: pl.DataFrame, label: str = ""):
    """Print PnL stats per exit horizon."""
    prefix = f"[{label}] " if label else ""
    for exit_h in EXIT_HORIZONS:
        subset = trades.filter(pl.col("exit_horizon_s") == exit_h)
        if len(subset) == 0:
            continue

        gross = subset["hedged_gross_bps"]
        cost = subset["total_cost_bps"]
        net = subset["hedged_net_bps"]

        print(f"\n  PnL — {exit_h}s exit ({len(subset)} trades):")
        print(f"    Gross mean:  {gross.mean():>+8.2f} bps  (std={gross.std():.2f})")
        print(f"    Cost mean:   {cost.mean():>8.2f} bps")
        print(f"    Net mean:    {net.mean():>+8.2f} bps")
        print(f"    Net total:   {net.sum():>+8.1f} bps")
        print(f"    Net win rate: {(net > 0).sum() / len(net) * 100:.1f}%")

        by_side = subset.group_by("signal_side").agg([
            pl.col("hedged_gross_bps").mean().alias("gross_mean"),
            pl.col("total_cost_bps").mean().alias("cost_mean"),
            pl.col("hedged_net_bps").mean().alias("net_mean"),
            pl.len().alias("n"),
        ])
        for r in by_side.sort("signal_side").iter_rows(named=True):
            print(f"    {r['signal_side']:>5s}: gross={r['gross_mean']:>+8.2f}  "
                  f"cost={r['cost_mean']:.1f}  net={r['net_mean']:>+8.2f}  n={r['n']}")

        # Leg decomposition
        lag_mean = subset["lag_gross_bps"].mean()
        hedge_mean = subset["hedge_gross_bps"].mean()
        beta_mean = subset["beta"].mean()
        print(f"    Leg decomp: lag={lag_mean:+.2f}  hedge={hedge_mean:+.2f}  avg_beta={beta_mean:.3f}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Lead-lag backtest: SOL impulse → ecosystem coins (hedged)"
    )
    parser.add_argument("--date", required=True, help="Date (YYYY-MM-DD)")
    parser.add_argument("--lead", default=DEFAULT_LEAD, help="Lead symbol")
    parser.add_argument("--lag", default=None, help="Laggard(s), comma-separated")
    parser.add_argument("--btc", default=DEFAULT_BTC, help="BTC filter symbol")
    parser.add_argument("--horizon", type=int, default=5, help="Signal horizon in seconds")
    parser.add_argument("--impulse", type=float, default=IMPULSE_THRESHOLD_BPS,
                        help="SOL impulse threshold (bps)")
    parser.add_argument("--latency", type=int, default=LATENCY_MS,
                        help="Execution latency (ms)")
    parser.add_argument("--max-spread", type=float, default=MAX_SPREAD_BPS,
                        help="Max spread (bps)")
    parser.add_argument("--min-edge", type=float, default=MIN_EDGE_BPS,
                        help="Min mispricing edge above cost (bps)")
    parser.add_argument("--hedge-ratio", type=float, default=1.0,
                        help="Hedge ratio: 0.0=no hedge, 0.5=half, 1.0=full beta (default: 1.0)")
    parser.add_argument("--grid-ms", type=int, default=GRID_MS,
                        help="Grid resolution (ms, default 100)")
    parser.add_argument("--cooldown", type=int, default=COOLDOWN_MS // 1000,
                        help="Cooldown between signals in seconds (default: 5)")
    parser.add_argument("--all-lags", action="store_true", help="Run on all laggards")
    parser.add_argument("--debug", action="store_true", help="Print first 10 trade details")
    parser.add_argument("--plot", action="store_true", help="Generate mispricing curve plot")
    args = parser.parse_args()

    lags = []
    if args.lag:
        for part in args.lag.split(","):
            part = part.strip().upper()
            if part:
                lags.append(part)
    if args.all_lags:
        lags = DEFAULT_LAGS
    if not lags:
        lags = [DEFAULT_LAGS[0]]

    cooldown_ms = args.cooldown * 1000

    print(f"Lead-Lag Backtest (hedged)")
    print(f"  Lead: {args.lead}  →  Lags: {', '.join(lags)}  |  BTC: {args.btc}")
    print(f"  Horizon: {args.horizon}s  |  Impulse: {args.impulse} bps  |  "
          f"Latency: {args.latency}ms  |  Grid: {args.grid_ms}ms")
    print(f"  Hedge ratio: {args.hedge_ratio}  |  Edge min: {args.min_edge} bps  |  "
          f"Cooldown: {args.cooldown}s  |  Max spread: {args.max_spread} bps")
    print()

    all_trades = []

    # Run per-pair: each lag gets its own feature grid (no cross-lag intersection truncation)
    for lag in lags:
        print(f"\n{'='*60}")
        print(f"  {args.lead} → {lag}")
        print(f"{'='*60}")

        # Prepare features for just this pair: SOL + BTC + lag
        try:
            df, _ = prepare_features(args.date, args.lead, [lag], args.btc,
                                     grid_ms=args.grid_ms)
        except FileNotFoundError as e:
            print(f"  Error: {e}")
            continue
        except ValueError as e:
            print(f"  Error: {e}")
            continue

        print(f"  Features: {len(df)} rows × {len(df.columns)} cols")

        trades, diag = run_backtest(
            df, args.lead, lag, args.btc,
            horizon=args.horizon,
            impulse_threshold_bps=args.impulse,
            max_spread_bps=args.max_spread,
            latency_ms=args.latency,
            grid_ms=args.grid_ms,
            hedge_ratio=args.hedge_ratio,
            cooldown_ms=cooldown_ms,
            debug=args.debug,
        )

        if len(trades) == 0:
            print("  No signals generated.")
            continue

        all_trades.append(trades.with_columns(pl.lit(lag).alias("lag_symbol")))

        # ── Research: mispricing curve on ALL candidates ──
        print(f"\n  ── Research candidates (NOT executable, {len(trades)} signals) ──")
        analyze_mispricing_curve(trades, label="RESEARCH")

        # ── Tradable: only signals passing edge filter ──
        tradable_df = trades.filter(pl.col("tradable"))
        if len(tradable_df) > 0:
            print(f"\n  ── Tradable only ({len(tradable_df)} signals) ──")
            pnl_summary(tradable_df, label="TRADABLE")
        else:
            print(f"\n  ── Tradable: 0 signals (edge too small vs costs) ──")

    # Combined analysis across all laggards (if multiple)
    if len(all_trades) > 1:
        combined = pl.concat(all_trades)
        print(f"\n{'='*60}")
        print(f"  Combined — all laggards ({len(combined)} research signals)")
        print(f"{'='*60}")
        analyze_mispricing_curve(combined, label="COMBINED")
        tradable_combined = combined.filter(pl.col("tradable"))
        if len(tradable_combined) > 0:
            pnl_summary(tradable_combined, label="COMBINED")
        else:
            print(f"\n  ── Combined tradable: 0 signals ──")

    # Plot
    if args.plot and all_trades:
        try:
            from matplotlib import pyplot as plt
            combined = pl.concat(all_trades)
            n_exits = len(EXIT_HORIZONS)
            fig, axes = plt.subplots(1, n_exits, figsize=(5 * n_exits, 4))
            if n_exits == 1:
                axes = [axes]

            for exit_h, ax in zip(EXIT_HORIZONS, axes):
                valid = combined.filter(
                    (pl.col("exit_horizon_s") == exit_h) &
                    pl.col("hedged_gross_bps").is_not_null()
                )
                if len(valid) == 0:
                    continue
                x = valid["mispricing_bps"].to_numpy()
                y = valid["hedged_gross_bps"].to_numpy()
                ax.scatter(x, y, alpha=0.3, s=2)
                ax.axhline(0, color="gray", linestyle="--", linewidth=0.5)
                ax.axvline(0, color="gray", linestyle="--", linewidth=0.5)

                # Bucket avg line
                misp_vals = valid["mispricing_bps"]
                q_min, q_max = misp_vals.min(), misp_vals.max()
                if q_min is not None and q_max is not None and q_min != q_max:
                    step = (q_max - q_min) / 10
                    vd = valid.with_columns(
                        ((pl.col("mispricing_bps") - q_min) / step)
                        .cast(pl.Int64).clip(0, 9).alias("bucket")
                    )
                else:
                    vd = valid.with_columns(pl.lit(0).alias("bucket"))
                ba = vd.group_by("bucket").agg([
                    pl.col("mispricing_bps").mean(),
                    pl.col("hedged_gross_bps").mean(),
                ]).sort("bucket")
                ax.plot(ba["mispricing_bps"].to_numpy(),
                        ba["hedged_gross_bps"].to_numpy(),
                        "r-o", linewidth=2, markersize=4, label="Bucket avg")
                ax.set_xlabel("Mispricing (bps)")
                ax.set_ylabel(f"Hedged return {exit_h}s (bps)")
                ax.set_title(f"Exit {exit_h}s")
                ax.legend()

            plt.tight_layout()
            out_path = Path(f"data/reports/mispricing_curve_{args.date}.png")
            out_path.parent.mkdir(parents=True, exist_ok=True)
            plt.savefig(out_path, dpi=150)
            print(f"\n  Plot saved: {out_path}")
        except Exception as e:
            print(f"  Plot error: {e}")


if __name__ == "__main__":
    main()
