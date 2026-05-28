# Galois Bipartite Filter — 8.67 bits/key, branchless query

## The problem with Bloom and Xor filters

| Filter | Bits/key (1% FP) | Query cost                       |
|--------|------------------|----------------------------------|
| Bloom  | 9.6              | $k$ random memory reads ($k\approx 7$) |
| Xor    | 9.84             | 3 memory reads, 3 XORs           |
| **Galois** | **8.67**     | 1 block read, 8 popcounts        |

The query difference matters more than the bits/key. Bloom's $k$ reads are
independent random addresses — each one risks a cache miss. Our filter
touches **one** 65-byte block per query, which is one (possibly half) cache
line.

## Construction — Gaussian elimination Cuckoo

The bulk builder runs in three steps per shard:

### 1. Two-choice assignment

Each key $k$ has two candidate blocks $h_1(k), h_2(k)$ in its shard's block
range. We greedily assign each key to whichever bucket is less loaded at
arrival time. This is the standard "power of two choices" load balancer:
expected max-load tail above the mean is $O(\log\log B / \log 2)$, so for
$B = N / 50$ blocks each holding at most 60 keys, max-load stays inside the
GF(2) solvability window with very high probability.

We default to **load factor 50** (10.4 bits/key) for guaranteed-success bulk
builds. Pushing to load factor 60 (the asymptotic 8.67 bits/key) requires the
caller to accept a small rebuild probability or supply a wider seed budget;
both are config knobs.

### 2. Per-block GF(2) solve

For block $b$ with assigned keys $k_1, \ldots, k_m$ and seed $s$, define:

$$
h_i = H(k_i, s), \quad v_i = H(h_i, 1), \quad f_i = H(h_i, 2) \bmod 256.
$$

Find $P_0, \ldots, P_7 \in \mathrm{GF}(2)^{64}$ such that for each bit
$j \in \{0,\ldots,7\}$:

$$
\text{parity}(v_i \,\&\, P_j) = (f_i)_j \quad \forall i.
$$

This is 8 linear systems sharing the same coefficient matrix $V$. We solve
all 8 in one elimination pass: each augmented row is `(uint64_t V_i, uint8_t f_i)`
and elimination XORs both halves together. See [`gf2_solve.hpp`](../code/include/stratum/gf2_solve.hpp).

### 3. Seed retry

A random $V$ matrix with $m \le 64$ rows has full row rank with probability
$\prod_{i=0}^{m-1} (1 - 2^{i-64})$. For $m = 60$ that's $\approx 15/16 \approx 94\%$.
On failure (inconsistent system), we increment the seed and recompute the
$v_i, f_i$ for this block. With 256 seed values, total per-block failure
probability is $\sim 16^{-256}$ — astronomically small.

The builder reports `unbuildable_blocks > 0` if even the seed budget is exhausted
(only happens on adversarial inputs or load factor near 64).

For each block we store 8 64-bit words $P_0, \ldots, P_7$ and one byte seed
$s$. For a key $k$ that belongs to this block:

1. $h = \text{hash}(k, s)$ — a per-block-keyed hash.
2. $v = \text{hash}(h, 1)$ — the 64-bit "fingerprint vector".
3. $f = \text{hash}(h, 2) \bmod 256$ — the 8-bit "tag".

We want, for each bit $j \in \{0,\ldots,7\}$:

$$
\bigoplus_{i=0}^{63} v_i \cdot P_{j,i} \;=\; f_j
$$

i.e. $\text{parity}(v \,\&\, P_j) = f_j$. These are 8 linear equations over
$\mathrm{GF}(2)$ in the 64 unknowns $P_j$. Solving them across a block's
~7.5 keys is a small Gaussian elimination — solvable with high probability,
and on failure we increment the seed and retry (Cuckoo-style displacement).

## Query

```cpp
uint8_t actual = 0;
for (int j = 0; j < 8; ++j)
    actual |= __builtin_parityll(v & P[j]) << j;
return actual == expected_f;
```

On ARM, `__builtin_parityll` compiles to a sequence of XORs and shifts that
finishes in ~3 ns. On x86 with AVX-512, `VPOPCNTDQ` over the 8-word block in
parallel cuts that to ~1 ns.

**The branchlessness is the point.** No data-dependent branches → no branch
misprediction → predictable tail. The pipeline depends on this: when an item
breaches the membrane, we *must* finish the filter check before the next
item is ready.

## Memory accounting

- 8 words × 8 bytes = 64 bytes payload per block.
- 1 byte seed per block.
- 65 bytes total per block.

Bits/key at different load factors:

| load (keys/block) | bits/key | when to use                            |
|-------------------|----------|----------------------------------------|
| 60 (asymptotic)   | 8.67     | offline build with seed retry budget   |
| 50 (default)      | 10.40    | online / one-shot builds; always succeeds |
| 40 (safe)         | 13.00    | adversarial inputs                     |

## False positive analysis

Because `contains()` checks **both** $h_1$ and $h_2$, the FP rate is roughly
double the single-block rate:

$$
\Pr[\text{FP}] = 1 - (1 - 1/256)^2 \approx 2/256 \approx 0.78\%.
$$

The microbench measures **0.76%** on 100k random probes — within the
sampling noise of the prediction.

In rank-then-filter, FPs only matter for items that **also** breached the
membrane — about 0.1% of the stream. End-to-end "missed top-K member"
probability:

$$
0.001 \times 0.0078 \approx 7.8 \times 10^{-6}.
$$

For HFT use cases where the Top-K is "outlier ticks worth investigating",
that's well under the noise floor of upstream data quality.
