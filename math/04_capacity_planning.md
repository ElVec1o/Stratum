# Capacity Planning — Sizing the buffers

## SPSC queue size

Per-shard queue must hold $\ge \Delta t \cdot \lambda$ items, where:

- $\lambda$ = peak per-shard arrival rate (items/sec)
- $\Delta t$ = max consumer stall (sec) — typically the worst-case Galois block
  miss + the buffer-swap pause

For $\lambda = 100$M/s and $\Delta t = 1\,\mu s$, we need $\ge 100$ slots. We
default to $2^{14} = 16{,}384$ for two orders of margin. Power-of-two so the
modulo is a mask AND.

## Top-K active buffer (B)

When the membrane is stale by $\delta$ μs, items leak in at rate $\lambda_{\text{leak}}
\approx \lambda \cdot \mathbb{P}(X > \tau_{\text{stale}})$. Bound:

$$
B \;\ge\; \lambda_{\text{leak}} \cdot \delta_{\text{max}}.
$$

For $\lambda = 100$M/s, $\delta_{\text{max}} = 50\,\mu s$ (the merge interval),
$\mathbb{P}(\cdot) \approx 0.001$, we get $B \ge 5{,}000$. Default 4,096 (a
single L1-sized buffer); raise to 8,192 if your stream has fat-tail bursts.

## Filter footprint

For $N$ expected keys across $S$ shards:

$$
\text{blocks per shard} = \left\lceil \frac{N / 60}{S} \right\rceil + 1,
\quad \text{bytes} = \text{blocks} \cdot S \cdot 65.
$$

So 1B keys, 4 shards: ~4.17M blocks × 65 B = **~272 MB** total. Comfortably
fits in DDR; if the working set fits in L2, query is L1-only after the first
touch.

## Global Top-K snapshot cadence

The merger sleeps `merge_interval_ms` between passes. Each pass copies
$S \cdot K_{\text{local}}$ values and runs `nth_element`. For $S=4$,
$K_{\text{local}}=2048$: ~8K elements, ~20 μs on Apple M-series. So even a
1ms merge interval is feasible if downstream consumers need sub-frame freshness.
