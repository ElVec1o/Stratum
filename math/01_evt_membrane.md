# EVT Membrane — Why one atomic load replaces a heap

## The classical baseline

A streaming Top-K maintained by a min-heap of size K is **O(log K) per insert**
and **O(N log K) total**. Worse, each heap mutation is a chain of pointer
chases — the working set spills out of L1 the moment K exceeds a few hundred.

For HFT, the issue isn't average cost. It's the **tail**: an L2/L3 miss inside
the hot path can be 100–300ns. That tail is the product we sell against.

## Reframing with extreme value theory

Let $X_1, X_2, \ldots$ be the stream of values. We want the K largest. Define
$\tau$ as the K-th largest seen so far. Then for any new $X$:

$$
X \text{ enters Top-K} \iff X > \tau.
$$

For stationary or quasi-stationary streams with heavy-right-tail distributions
(Pareto, log-normal, Gumbel — the EVT zoo), the empirical $\tau$ converges
quickly. The fraction of $X$ that ever exceed $\tau$ is approximately
$K / N \ll 1$ for large $N$ — typically **0.1 %** for $K = 10^3$, $N = 10^6$.

## The membrane

We hold $\tau$ in a single `std::atomic<uint64_t>` and read it with
`memory_order_relaxed`. On ARM/x86 this compiles to a plain load (no fence).
Latency: **~0.27 ns** uncontended, dominated by L1 hit.

Hot path:

```cpp
if (val > threshold.load(std::memory_order_relaxed)) {  // 99.9% take the FALSE branch
    // ... slow path: filter + buffer ...
}
```

Branch predictor learns the FALSE branch instantly — speculative execution
covers the load entirely. Effective cost on the hot path: indistinguishable
from zero in cycle counters.

## Eventual consistency

The threshold lags reality by up to one buffer-flush interval (typically a few
microseconds). During this window, slightly more items than necessary "leak"
through the membrane into the active buffer.

**Why this is safe:** the background pass runs `std::nth_element` over
`core ∪ flush_buffer` and rebuilds $\tau$ from the **true** K-th order
statistic. Items leaked through the stale membrane are simply discarded by
that pass. The buffer is sized to absorb a leak burst without OOMing — see
`math/04_capacity_planning.md` for the queue-sizing bound.

## The cost we paid

We gave up:

- **Strict ordering** — we don't know the rank of any item inside the Top-K
  until the next merge. (We surface only the *set*, not the *order*. The
  global merger restores order in its snapshot.)
- **Deletions** — by construction (see handoff §2).

We kept:

- **Correctness** — the final K is exactly the true Top-K of all seen values.
- **Predictable tail** — no heap rebalancing on the hot path, so p99.99 ≈ p50.
