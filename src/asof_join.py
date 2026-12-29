"""Temporal as-of joiner and microstructure profiler for Solana trades & quotes.

Inspired by Two Sigma's Flint temporal joins, FINOS Perspective bucketed views,
and Man Group's D-Tale summary profiling.
"""
from __future__ import annotations

import numpy as np
import pandas as pd


def asof_match_trades(trades: pd.DataFrame, quotes: pd.DataFrame, tolerance_ms: int = 1_000) -> dict:
    """Match each trade to the latest quote at or before trade timestamp within tolerance."""
    t_sorted = trades.sort_values("ts_ms").reset_index(drop=True)
    q_sorted = quotes.sort_values("ts_ms").reset_index(drop=True)
    merged = pd.merge_asof(
        t_sorted,
        q_sorted[["ts_ms", "bid", "ask"]],
        on="ts_ms",
        direction="backward",
        tolerance=tolerance_ms,
        suffixes=("", "_q"),
    )
    matched = int(merged["bid_q"].notna().sum())
    total = int(len(merged))
    return {
        "total_trades": total,
        "matched_trades": matched,
        "match_rate_pct": round(100.0 * matched / max(total, 1), 2),
        "tolerance_ms": tolerance_ms,
    }


def trade_size_buckets(df: pd.DataFrame) -> list[dict]:
    """Bucket SOL trades by size for real-time order-flow table."""
    edges = [
        ("over 100 SOL", df["size"] > 100.0),
        ("10 to 100", (df["size"] > 10.0) & (df["size"] <= 100.0)),
        ("1 to 10", (df["size"] > 1.0) & (df["size"] <= 10.0)),
        ("under 1 SOL", df["size"] <= 1.0),
    ]
    rows = []
    for label, mask in edges:
        sub = df.loc[mask]
        buys = int((sub["side"] > 0).sum())
        sells = int((sub["side"] < 0).sum())
        rows.append({
            "bucket": label,
            "buys": buys,
            "sells": sells,
            "buy_vol": round(float(sub.loc[sub["side"] > 0, "size"].sum()), 2),
            "sell_vol": round(float(sub.loc[sub["side"] < 0, "size"].sum()), 2),
        })
    return rows


def profile_dataframe(df: pd.DataFrame) -> dict:
    """Compute distribution summary statistics without plotting boilerplate."""
    wait_ms = np.diff(df["ts_ms"].to_numpy(), prepend=df["ts_ms"].iloc[0])
    return {
        "price": {
            "median": round(float(df["price"].median()), 3),
            "mean": round(float(df["price"].mean()), 3),
            "max": round(float(df["price"].max()), 3),
        },
        "size_sol": {
            "median": round(float(df["size"].median()), 3),
            "mean": round(float(df["size"].mean()), 3),
            "max": round(float(df["size"].max()), 3),
        },
        "wait_ms": {
            "median": round(float(np.median(wait_ms)), 2),
            "mean": round(float(np.mean(wait_ms)), 2),
            "max": round(float(np.max(wait_ms)), 2),
        },
    }
