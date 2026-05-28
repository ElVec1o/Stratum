"""Demo 2 — End-to-end throughput benchmark.

Measures Python → C ingest path. The pure C++ hot loop is much faster — this
number reflects the FFI/bulk-copy boundary, which is the realistic upper bound
for Python-driven producers.
"""
from __future__ import annotations
import time
import numpy as np
from stratum import Pipeline, PipelineConfig


def bench(n: int = 10_000_000, shards: int = 4):
    rng = np.random.default_rng(0)
    data = rng.integers(0, 2**63 - 1, size=n, dtype=np.uint64)

    cfg = PipelineConfig(
        shards=shards,
        queue_size=1 << 16,
        expected_keys=n,
        local_k=2048,
        global_k=1024,
        topk_buffer=8192,
        merge_interval_ms=50,
    )

    with Pipeline(cfg) as p:
        # Warmup
        p.ingest_bulk(data[:10_000], shard_hint=-1)
        time.sleep(0.05)

        t0 = time.perf_counter()
        accepted = p.ingest_bulk(data, shard_hint=-1)
        elapsed = time.perf_counter() - t0

        # Drain
        time.sleep(0.1)
        top = p.global_topk()

    rate = accepted / elapsed
    print(f"n           = {n:,}")
    print(f"shards      = {shards}")
    print(f"accepted    = {accepted:,}")
    print(f"elapsed     = {elapsed*1000:.1f} ms")
    print(f"throughput  = {rate/1e6:.2f} M ingests/sec")
    print(f"global_topk = {len(top)} items, max = {top[0] if top else 'n/a'}")


if __name__ == "__main__":
    bench()
