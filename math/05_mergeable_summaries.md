# Mergeable Summaries

> "If your summary is mergeable, you've already solved persistence,
> distribution, and time-window rollups. You just don't know it yet."

## The definition

A summary $S(\cdot)$ over a stream is **mergeable** iff there exists a
deterministic, associative, commutative operation $\oplus$ such that:

$$
S(A) \oplus S(B) = S(A \mathbin{+\!\!+} B)
$$

— exactly, or with the same error bound as $S$ alone. Here $A \mathbin{+\!\!+} B$
denotes the concatenation of the two streams.

This is the streaming-algorithms version of an algebraic concept that goes
by many names in many fields:

| Field                       | Name                                |
|-----------------------------|-------------------------------------|
| Streaming algorithms        | Mergeable summary (Agarwal 2013)    |
| Distributed systems         | CRDT (Shapiro 2011)                 |
| Database systems            | Linearizable aggregate              |
| Algebra                     | Commutative monoid / semilattice    |
| Category theory             | Monoid object                       |

The fact that the same concept appears in five fields under five names is
the clue that something fundamental is being captured.

## Why it matters operationally

A mergeable summary $S$ gives you three properties for free:

### (a) Persistence without a write-ahead log

Recovery from a crash is just a merge:

$$
S_\text{recovered} = S_\text{disk\_snapshot} \oplus S_\text{post\_snapshot}
$$

You snapshot whenever you want — every minute, every event, whatever your
durability budget. The hot path NEVER touches disk. The cost is bounded
loss: at most $|S_\text{post\_snapshot}|$ events between snapshot and crash.

Traditional approach: write-ahead log + fsync per event. Adds 1–10 μs of
syscall latency to every operation — wrecks the zero-jitter property.

### (b) Distributed views without consensus

Each node builds its own summary independently. To get a global view, gossip
the summaries (O(K) bytes per peer) and merge. There is no coordinator and
no need for Raft/Paxos.

This is the algebraic foundation under Cassandra's anti-entropy, Riak's
sloppy quorums, and DynamoDB's eventual consistency. They all sit on the
same theorem: **commutative merging is consensus-free**.

### (c) Time-window rollups without re-scanning

Build a summary $S_t$ per minute. The summary for any time window $[a, b]$
is just:

$$
S_{[a, b]} = S_a \oplus S_{a+1} \oplus \cdots \oplus S_b
$$

Hour-over-hour rollups cost O(K · 60), not O(N · 60). Day-over-day rollups
cost O(K · 24), not O(N · 24).

## What's mergeable in Stratum

| Primitive                          | Mergeable? | Operation $\oplus$         |
|------------------------------------|------------|----------------------------|
| EVT membrane Top-K                 | Yes        | concat + `nth_element`     |
| Misra-Gries heavy hitters          | Yes ★      | union, top-K, subtract cutoff |
| Galois bipartite filter (set)      | Yes †      | bitwise-OR of payloads     |
| HyperLogLog                         | Yes        | per-register max           |
| Count-Min Sketch (planned)          | Yes        | element-wise sum           |

★ The merge preserves the error bound $n/(k+1)$. Proof: Agarwal et al. 2013,
Theorem 2.
† Galois filter merge only works if both filters were built over the same
seed plan — practical workflow is "concat key sets, rebuild filter."

## The Misra-Gries merge in one paragraph

To merge two MG summaries with $K$ slots each:

1. **Union** their key→count maps, summing counts on shared keys. At most
   $2K$ entries result.
2. **Find the $(K+1)$-th largest** count. Call it $c^\star$.
3. **Subtract $c^\star$** from every entry. Drop entries that go to zero
   or below.
4. **Keep the top $K$.**

Step 3 is the magic. It's why the error bound is preserved: the merged
summary is exactly what you'd have built by treating those $c^\star$ shared
events as "decrement everyone" steps. The reduction is the standard MG
behavior on $c^\star$ novel arrivals into a full table — telescoped.

## How this property is used in Stratum

The same primitive (Misra-Gries heavy hitters) gives:

- **Persistence**: `MisraGries::save()` / `load()`, plus merge on recovery.
  416 bytes for a 32-slot summary, mmap'd.
- **Distribution**: any two summaries on any two nodes can be merged
  byte-deterministically. No coordinator.
- **Frequencies**: drop-in primitive next to the membrane Top-K. Same API
  shape (`add`, `add_many`, `top`), same dual backend (python / native).

For SQL / joins, summaries expose `.to_arrow()` and any SQL engine that
reads Arrow (DuckDB, Polars, DataFusion, Velox) can query them.

## Reading list

- Agarwal et al., "Mergeable Summaries" (PODS 2013) — the streaming view.
- Shapiro et al., "Conflict-free Replicated Data Types" (SSS 2011) — the
  distributed-systems view.
- Misra & Gries, "Finding repeated elements" (1982) — the OG paper. Four
  pages, beats most modern streaming sketches.
- Demers et al., "Epidemic algorithms for replicated database maintenance"
  (PODC 1987) — gossip as anti-entropy. The reason mergeable matters in
  production.
