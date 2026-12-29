"""Run end-to-end stream, orderbook bucket, profiler, and as-of join benchmarks."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from stream_engine import generate_sol_tick_stream, replay_vs_live_parity
from asof_join import asof_match_trades, trade_size_buckets, profile_dataframe


def run() -> dict:
    df = generate_sol_tick_stream(n_events=200_000, seed=42)
    parity = replay_vs_live_parity(df, interval_ms=5_000)
    # Sample quotes every 5th tick and test as-of matching on 30,000 trades
    quotes = df.iloc[::5].copy()
    trades = df.iloc[:30_000].copy()
    asof = asof_match_trades(trades, quotes, tolerance_ms=1_000)
    buckets = trade_size_buckets(df.iloc[:30_000])
    prof = profile_dataframe(df.iloc[:30_000])
    return {
        "parity": parity,
        "asof": asof,
        "buckets": buckets,
        "profile": prof,
    }


if __name__ == "__main__":
    res = run()
    print(json.dumps(res, indent=2))
