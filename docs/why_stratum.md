# When to use Stratum — and when not to

> **The shortest answer is:** run [`./scripts/run_explainer.sh`](../scripts/run_explainer.sh).
> It runs the same workload through pure Python, Redis (if available), and
> Stratum, and prints throughput + tail-latency numbers + an honest verdict.

## What problem is Stratum actually solving?

You have a stream of events — API latencies, market quotes, ad bids, fraud
signals — and you want, at every moment, the K most extreme values and to
de-duplicate against a set of known IDs.

That's it. That's the whole problem.

It's the same problem every observability dashboard, ad exchange, trading
desk, and SRE alert pipeline has. People solve it differently depending on
scale and SLA.

## What this library provides

A small set of streaming primitives, each addressing one concern that gives
classical in-memory aggregates trouble at scale:

| Concern            | Primitive                                                     |
|--------------------|---------------------------------------------------------------|
| Persistence        | snapshot + merge on recovery (no WAL needed)                  |
| Distributed view   | deterministic merge across nodes — no coordinator needed      |
| Heavy hitters      | `HeavyHitters` (Misra-Gries)                                  |
| Distinct count     | `Cardinality` (HyperLogLog)                                   |
| SQL / joins        | Arrow bridge — query from DuckDB, Polars, DataFusion          |

The unifying property is **mergeable summaries** (Agarwal et al. 2013) +
**Apache Arrow** as the columnar interop layer. If a summary admits a
deterministic associative commutative ⊕ such that `S(a) ⊕ S(b) == S(a ++ b)`,
you get persistence, gossip-style distribution, and time-window rollups for
free. If those summaries expose `.to_arrow()`, every SQL engine can already
query them. The hot path is untouched in both directions.

See:
  - [math/05_mergeable_summaries.md](../math/05_mergeable_summaries.md) — the algebra
  - [math/06_sql_bridge.md](../math/06_sql_bridge.md) — the interop

Try the demos:
```bash
source .venv/bin/activate
python demo/06_mergeable.py   # persistence + distributed + heavy hitters
python demo/07_sql_bridge.py  # SQL + joins + window aggregates via merging
```

## Honest comparison

Measured locally on a Mac mini M-series, single process, 5M events, Top-100:

### Bulk mode (one `add_many(numpy_array)` call)

| Approach                       | Throughput         | LOC | Build      |
|--------------------------------|--------------------|-----|------------|
| `heapq.nlargest`               | 10.2 M ev/s        | ~5  | none       |
| **`TopK(backend="python")`**   | **131.7 M ev/s**   | ~3  | **none**   |
| `TopK(backend="native")`       | 36.4 M ev/s        | ~3  | one .sh    |

`backend="python"` wins because `numpy.argpartition` is O(N) and SIMD'd. The
native FFI hop costs more per-event than the algorithmic work for one-shot
bulk.

### Streaming mode (one-at-a-time `.add(v)`)

| Approach                       | Throughput         | p99.99 tail  |
|--------------------------------|--------------------|--------------|
| `heapq.heappush` loop          | 17.5 M ev/s        | 9.75 μs      |
| `TopK(backend="python")`       | 13.9 M ev/s        | ~250 ns      |
| **`TopK(backend="native")`**   | (use `add_many`)\* | **5.9 ns**   |

\* Streaming via Python `for` loop costs ~600ns/call in FFI overhead, which
defeats native's purpose. For true per-event streaming, batch your events
into chunks of 1k+ and call `add_many` — that's what gets you the
nanosecond tail. Or integrate from C++/Rust directly (Rust crate ships in
[`rust/stratum/`](../rust/stratum/)).

## When pure Python is the right answer

- Total throughput < 1 M events/sec.
- Tail latency doesn't matter.
- You just want to ship the prototype.

`heapq.heappush` + `set` is correct, 10 lines, zero deps, and the inner loop
is C-implemented. It's faster than you'd guess.

## When Redis is the right answer

- You need **durability** (Stratum has none — in-memory only).
- Multiple producers across machines need to write to a shared Top-K.
- Throughput target is below ~100K events/sec from any single client.

Stratum is a library; Redis is a system. Different categories of need.

## When Kafka + Flink / Materialize is the right answer

- You need **distributed durability + replay**.
- You want **SQL** over the stream.
- The data lives multiple seconds and is consumed by many downstream jobs.

Stratum sits *inside* one such consumer. It's not a Kafka replacement.

## When Stratum is the right answer

- **p99.99 latency is in your contract.** A trading firm's execution engine,
  an ad exchange's bid handler, a payments fraud filter. Python's GC pauses
  alone disqualify it; Redis's network round-trips alone disqualify it.
- **Throughput target > 10M events/sec on one node.** Linear scaling with
  cores, no GIL.
- **You need to dedup against millions of known IDs in a tight memory
  budget.** Galois filter: ~10 bits/key. Python `set` of ints: ~50 bytes/key.
  500× difference at scale.
- **Multi-process sharing of a built filter.** `mmap`'d SSTable file → N
  query processes share physical pages.

## Where this is heading

Stratum is a research-grade implementation of two pieces of math
(EVT-membrane Top-K, Galois bipartite filter) wrapped in production hygiene
(SPSC, shared-nothing, mmap, C ABI, bindings). It's deliberately small —
~3,000 lines of C++ — and we publish all the numbers and all the math.

If your team's bottleneck is one of the rows in the table above, talk to us.
If not, use one of the alternatives. We'll tell you which.
