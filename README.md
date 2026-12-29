# solana-quant-stream

Unified batch-replay and tick-by-tick event stream engine for Solana market data, paired with order-flow bucketing, DataFrame distribution profiling, and backward temporal as-of joins.

Inspired by institutional streaming and microstructure tools (such as `csp`, `Perspective`, `D-Tale`, and `Flint`), implemented in pure Python + NumPy + Pandas with zero external infrastructure.

## Modules

- `src/stream_engine.py` — Generates microsecond-spaced SOL-USDT tick streams, aggregates 5-second OHLCV + order-flow imbalance candles, and verifies bit-exact parity between batch replay and tick-by-tick streaming.
- `src/asof_join.py` — Backward `merge_asof` trade-to-quote matcher, SOL trade-size bucket table, and summary distribution profiler.

## Verified Local Benchmark

| Metric | Measured Result |
|---|---|
| Events processed | 200,000 SOL-USDT ticks |
| 5-second candles built | 1,780 |
| Stream throughput | **2,586,308 events/sec** |
| Replay vs live parity | **Exact (`True`)** |
| As-of trade-to-quote match (1s tol.) | **30,000 / 30,000 (100.0%)** |

## Quickstart

```bash
pip install -r requirements.txt
python3 -m unittest discover -s tests -v
python3 run_benchmark.py
```

## Disclaimer

Educational and research code only. Simulated tick streams; no live exchange order execution. MIT License.
