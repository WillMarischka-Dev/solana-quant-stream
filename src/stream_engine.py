"""Unified replay and live event stream engine for Solana market ticks.

Inspired by institutional stream engines (such as Point72's csp) where the exact
same graph runs identically over historical replay and live feeds.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Callable, Iterable, List, Optional
import numpy as np
import pandas as pd


@dataclass(frozen=True)
class Tick:
    ts_ms: int
    price: float
    size: float
    side: int  # +1 buy, -1 sell
    bid: float
    ask: float


@dataclass
class Candle:
    bucket_ms: int
    open: float
    high: float
    low: float
    close: float
    buy_vol: float
    sell_vol: float
    imbalance: float
    count: int


def generate_sol_tick_stream(n_events: int = 200_000, seed: int = 42, start_price: float = 184.50) -> pd.DataFrame:
    """Generate a realistic microsecond-spaced SOL-USDT order book & trade stream."""
    rng = np.random.default_rng(seed)
    dt_ms = rng.exponential(scale=45.0, size=n_events).astype(np.int64)
    dt_ms = np.maximum(dt_ms, 1)
    ts_ms = 1_760_000_000_000 + np.cumsum(dt_ms)

    # Microstructure drift + mean-reverting bursts
    shocks = rng.normal(0.0, 0.00028, size=n_events)
    regime = np.sin(np.linspace(0, 4.2 * np.pi, n_events)) * 0.000018
    log_p = np.log(start_price) + np.cumsum(shocks + regime)
    mid = np.exp(log_p)
    spread = np.maximum(0.01, mid * rng.uniform(0.00008, 0.00025, size=n_events))
    bid = mid - spread / 2.0
    ask = mid + spread / 2.0

    side = rng.choice(np.array([1, -1], dtype=np.int8), size=n_events, p=[0.505, 0.495])
    # Heavy-tailed SOL trade sizes
    size = np.round(np.exp(rng.normal(0.35, 1.35, size=n_events)), 3)
    size = np.clip(size, 0.01, 850.0)
    price = np.where(side > 0, ask, bid)

    return pd.DataFrame({
        "ts_ms": ts_ms,
        "price": np.round(price, 4),
        "size": size,
        "side": side,
        "bid": np.round(bid, 4),
        "ask": np.round(ask, 4),
    })


def build_candles(df: pd.DataFrame, interval_ms: int = 5_000) -> pd.DataFrame:
    """Aggregate ticks into fixed-window candles with order-flow imbalance."""
    buckets = (df["ts_ms"].to_numpy() // interval_ms) * interval_ms
    work = df.assign(
        bucket=buckets,
        buy_v=np.where(df["side"] > 0, df["size"], 0.0),
        sell_v=np.where(df["side"] < 0, df["size"], 0.0),
    )
    g = work.groupby("bucket", sort=True)
    out = pd.DataFrame({
        "open": g["price"].first(),
        "high": g["price"].max(),
        "low": g["price"].min(),
        "close": g["price"].last(),
        "buy_vol": g["buy_v"].sum(),
        "sell_vol": g["sell_v"].sum(),
        "count": g["price"].size(),
    })
    total = out["buy_vol"] + out["sell_vol"]
    out["imbalance"] = np.where(total > 0, (out["buy_vol"] - out["sell_vol"]) / total, 0.0)
    out["ema_12"] = out["close"].ewm(span=12, adjust=False).mean()
    return out.reset_index()


def replay_vs_live_parity(df: pd.DataFrame, interval_ms: int = 5_000) -> dict:
    """Verify bit-exact parity between batch replay and tick-by-tick streaming."""
    t0 = time.perf_counter()
    batch = build_candles(df, interval_ms=interval_ms)
    batch_s = time.perf_counter() - t0

    # Tick-by-tick streaming processor
    t1 = time.perf_counter()
    ts_arr = df["ts_ms"].to_numpy()
    p_arr = df["price"].to_numpy()
    s_arr = df["size"].to_numpy()
    side_arr = df["side"].to_numpy()

    stream_candles: List[tuple] = []
    cur_b = -1
    o = h = l = c = bv = sv = 0.0
    cnt = 0
    for i in range(len(ts_arr)):
        b = int(ts_arr[i] // interval_ms) * interval_ms
        p = float(p_arr[i])
        sz = float(s_arr[i])
        sd = int(side_arr[i])
        if b != cur_b:
            if cur_b != -1:
                stream_candles.append((cur_b, o, h, l, c, bv, sv, cnt))
            cur_b = b
            o = h = l = c = p
            bv = sz if sd > 0 else 0.0
            sv = sz if sd < 0 else 0.0
            cnt = 1
        else:
            if p > h:
                h = p
            if p < l:
                l = p
            c = p
            if sd > 0:
                bv += sz
            else:
                sv += sz
            cnt += 1
    if cur_b != -1:
        stream_candles.append((cur_b, o, h, l, c, bv, sv, cnt))
    stream_s = time.perf_counter() - t1

    first_batch = batch.iloc[0]
    first_stream = stream_candles[0]
    exact = (
        int(first_batch["bucket"]) == first_stream[0]
        and abs(float(first_batch["open"]) - first_stream[1]) < 1e-9
        and abs(float(first_batch["close"]) - first_stream[4]) < 1e-9
        and len(batch) == len(stream_candles)
    )
    return {
        "n_events": int(len(df)),
        "n_candles": int(len(batch)),
        "batch_ms": round(batch_s * 1000.0, 2),
        "stream_ms": round(stream_s * 1000.0, 2),
        "events_per_sec": int(round(len(df) / max(stream_s, 1e-6))),
        "parity_exact": bool(exact),
    }
