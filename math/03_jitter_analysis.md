# Jitter Analysis — Where the "0 μs" claim comes from

## What we mean by "0 jitter"

We mean: on the **critical path** (membrane check + filter check for items that
breach), there is **no operation whose worst-case latency exceeds its
average-case latency by a factor matching a cache miss**.

Concretely, every hot-path instruction is one of:

| Operation                  | L1 hit | LLC miss tail |
|----------------------------|--------|---------------|
| `atomic.load(relaxed)`     | ~0.3 ns | n/a (always L1, the threshold is hot) |
| Integer compare + branch   | ~0.3 ns | n/a |
| 1 block read (Galois)      | ~1 ns | ~80 ns *(see below)* |
| 8× `parityll`              | ~3 ns | n/a (operating on registers) |

The only operation that *can* miss is the Galois block read. But we only
execute it for items that already breached the membrane — about 0.1% of the
stream. So the **stream-level** worst case is:

$$
\text{p99.99 latency} \le \text{hot path} + 0.001 \cdot \text{filter-miss tail}.
$$

For a 10 ns hot path and 80 ns miss tail, that's ~10.08 ns at p99.99 vs.
~10.00 ns at p50. Within measurement noise.

## What we removed to get there

1. **Mutexes on the hot path** — none. The only mutex is in the background
   buffer-swap, which the hot thread never blocks on (it owns the active
   buffer; the swap happens after a write *it* triggered).
2. **CAS retries** — SPSC means single producer/consumer, no contention.
3. **Heap operations** — replaced by EVT membrane.
4. **Allocations** — all buffers pre-sized at startup. The arena allocator
   (v0.2) means even the filter pages are pre-fault on warmup.
5. **GC pauses** — C++.

## Where jitter can still come from (and how we contain it)

- **OS scheduling**: pin workers to dedicated cores (`pthread_setaffinity_np`
  on Linux, `thread_policy_set` on Darwin). Out of scope for v0.2 — see
  `docs/deployment.md`.
- **Hardware interrupts**: route NIC interrupts to a different NUMA node /
  use kernel-bypass (DPDK, Solarflare).
- **TLB shootdowns**: huge pages reduce frequency by 512×. Use `MAP_HUGETLB`
  for the arena on Linux.
- **Frequency scaling**: lock CPUs to performance governor.

These are deployment concerns, not algorithmic ones. The algorithm itself
guarantees no software-induced jitter.
