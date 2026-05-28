"""Demo 3 — Continuous top-movers feed.

Streams quotes in chunks; prints the rolling global Top-K every 100ms. This
mirrors a production dashboard pattern: producers write, a Python consumer
periodically reads the merged Top-K snapshot.
"""
from __future__ import annotations
import time
import numpy as np
from stratum import Pipeline, PipelineConfig


def main(seconds: float = 3.0, chunk: int = 200_000):
    rng = np.random.default_rng(42)
    cfg = PipelineConfig(shards=4, local_k=128, global_k=20, merge_interval_ms=25)
    with Pipeline(cfg) as p:
        t_end = time.perf_counter() + seconds
        last_print = 0.0
        sent = 0
        while time.perf_counter() < t_end:
            data = rng.integers(0, 2**60, size=chunk, dtype=np.uint64)
            sent += p.ingest_bulk(data, shard_hint=-1)
            now = time.perf_counter()
            if now - last_print > 0.5:
                last_print = now
                top = p.global_topk()
                print(f"[t={now:.2f}] sent={sent:>10,} gen={p.merge_generation()} "
                      f"top5={[hex(v)[:10] for v in top[:5]]}")
        print(f"\nfinal top-20 (descending hex):")
        for v in p.global_topk():
            print(f"  {hex(v)}")


if __name__ == "__main__":
    main()
