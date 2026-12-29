import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from stream_engine import generate_sol_tick_stream, replay_vs_live_parity
from asof_join import asof_match_trades, trade_size_buckets, profile_dataframe


class TestSolanaQuantStream(unittest.TestCase):
    def test_replay_matches_live(self):
        df = generate_sol_tick_stream(n_events=5_000, seed=7)
        res = replay_vs_live_parity(df, interval_ms=5_000)
        self.assertTrue(res["parity_exact"])
        self.assertGreater(res["events_per_sec"], 10_000)

    def test_asof_and_profile(self):
        df = generate_sol_tick_stream(n_events=2_000, seed=9)
        asof = asof_match_trades(df.iloc[:500], df.iloc[::4], tolerance_ms=1_000)
        self.assertGreater(asof["match_rate_pct"], 95.0)
        buckets = trade_size_buckets(df)
        self.assertEqual(len(buckets), 4)
        prof = profile_dataframe(df)
        self.assertGreater(prof["price"]["median"], 0)


if __name__ == "__main__":
    unittest.main()
