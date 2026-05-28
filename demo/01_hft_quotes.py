"""Demo 1 — HFT quote stream → top-K outliers.

Simulates a market-data feed where most prints are noise around the mid and
0.1% are real outliers we want to surface. Demonstrates the rank-then-filter
shape: the membrane discards 99.9% in ~1 clock cycle.
"""
from __future__ import annotations
import time
import numpy as np
from stratum import Pipeline, PipelineConfig


def synth_quotes(n: int, outlier_rate: float = 0.001, seed: int = 7) -> np.ndarray:
    rng = np.random.default_rng(seed)
    mid = 1_000_000  # 1.00000 in micro-units
    noise = rng.integers(mid - 50, mid + 50, size=n, dtype=np.uint64)
    n_out = int(n * outlier_rate)
    idx = rng.choice(n, size=n_out, replace=False)
    noise[idx] = rng.integers(mid + 10_000, mid + 1_000_000, size=n_out, dtype=np.uint64)
    return noise.astype(np.uint64)


def main():
    cfg = PipelineConfig(shards=4, local_k=64, global_k=32, merge_interval_ms=20)
    quotes = synth_quotes(n=2_000_000)
    print(f"generated {len(quotes):,} quotes ({0.1:.1f}% outliers)")

    with Pipeline(cfg) as p:
        t0 = time.perf_counter()
        accepted = p.ingest_bulk(quotes, shard_hint=-1)
        # let the pipeline drain
        time.sleep(0.2)
        gen = p.merge_generation()
        # wait one more merge tick
        while p.merge_generation() == gen:
            time.sleep(0.005)
        elapsed = time.perf_counter() - t0
        top = p.global_topk()

    print(f"accepted {accepted:,} in {elapsed*1000:.1f} ms "
          f"({accepted/elapsed/1e6:.1f} M ingests/sec)")
    print(f"top {len(top)} outlier quotes (descending):")
    for v in top[:10]:
        print(f"  {v:>10}")


if __name__ == "__main__":
    main()
