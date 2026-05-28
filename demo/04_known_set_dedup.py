"""Demo 4 — Build a Galois filter over a known-key set, save, reload.

The classical use case: you have a known "allow list" or "seen" set (e.g.,
IDs from yesterday's processing), and you want fast, low-memory, zero-FN
membership checks at runtime, with the index loaded from disk via mmap.
"""
from __future__ import annotations
import os
import tempfile
import time
import numpy as np
from stratum import Filter, has_avx512_vpopcnt


def main():
    print(f"AVX-512 VPOPCNT path: {has_avx512_vpopcnt()}")
    N = 200_000

    rng = np.random.default_rng(0)
    keys = rng.integers(0, 2**63, size=N, dtype=np.uint64)

    f = Filter(expected_keys=N, shards=1)
    print(f"footprint: {f.bits_per_key(N):.2f} bits/key  ({f.footprint_bytes/1024:.1f} KB)")

    t0 = time.perf_counter()
    unbuildable = f.build_shard(0, keys)
    build_t = time.perf_counter() - t0
    print(f"build: {N:,} keys in {build_t*1000:.1f} ms "
          f"({N/build_t/1e6:.1f} Mkeys/s), unbuildable_blocks={unbuildable}")
    assert unbuildable == 0

    # All known keys must match.
    hits = sum(f.contains(0, int(k)) for k in keys[:10_000])
    print(f"membership: {hits}/10000 known keys match (must be 10000)")
    assert hits == 10_000

    # Save to disk + reload via mmap.
    path = os.path.join(tempfile.gettempdir(), "stratum_demo.sst")
    f.save(path)
    print(f"saved to {path} ({os.path.getsize(path)/1024:.1f} KB)")
    f.close()

    g = Filter.load(path)
    print(f"reloaded: shards={g.shards}, blocks={g.blocks_per_shard}")
    hits = sum(g.contains(0, int(k)) for k in keys[:10_000])
    assert hits == 10_000, "reloaded filter lost members!"
    print(f"reloaded membership: {hits}/10000 OK")

    # False-positive probe.
    probes = rng.integers(0, 2**63, size=100_000, dtype=np.uint64)
    fp = sum(g.contains(0, int(k)) for k in probes if k not in set(keys[:1000]))
    print(f"FP rate on 100k random probes: {fp/100_000*100:.2f}%  (theoretical ≈ 0.78%)")


if __name__ == "__main__":
    main()
