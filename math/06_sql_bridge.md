# The SQL bridge — why this library doesn't ship a query engine

> A streaming primitive shouldn't grow into a database. It should hand off
> to one cleanly. Apache Arrow is how.

## The two correct answers

When you find yourself needing SQL over a streaming primitive, there are
exactly two correct moves:

**Wrong move:** build a query engine inside the primitive. (Cf. every
"streaming SQL" startup that died trying to be a database.)

**Right move 1 (database-side):** expose the primitive as a function the
database planner can pick. PostgreSQL extensions, DuckDB extensions,
Spark UDAFs. Best when the primitive is a single column-shaped operator.

**Right move 2 (interop-side):** speak the columnar lingua franca and let
every database that already exists pick you up for free. Apache Arrow is
that lingua franca. This is what Stratum picks.

The two moves aren't exclusive. Right Move 2 is strictly cheaper to
implement and gives you DuckDB + Polars + DataFusion + ClickHouse +
Snowflake (via Arrow) in one shot. Right Move 1 is the next step if a
specific engine needs deep integration.

## The Stratum ↔ SQL dictionary

Every Stratum primitive maps onto a specific SQL pattern:

| Stratum primitive       | SQL pattern it implements fast              | Memory       |
|-------------------------|---------------------------------------------|--------------|
| `TopK`                  | `ORDER BY x DESC LIMIT K`                   | O(K)         |
| `HeavyHitters`          | `GROUP BY x ORDER BY COUNT(*) DESC LIMIT K` | O(K)         |
| `Cardinality` (HLL)     | `COUNT(DISTINCT x)`                         | O(1)         |
| `Filter` (Galois)       | `WHERE x IN (set)`                          | O(|set| · 10 bits) |
| `merge()` of two summaries | `UNION ALL` then re-aggregate, **without re-scanning** | O(K) shipped |

The right-hand column is what makes Stratum interesting *as a SQL
accelerator* — these are queries that, run via a generic engine, scan all
input rows. Run via Stratum's mergeable summaries, they touch only
K-sized state. That's the asymptotic difference that justifies the
existence of a streaming primitive in an SQL pipeline.

## The Arrow interop in one paragraph

Every Stratum primitive has a `to_arrow()` that emits a `pyarrow.Table`
with the natural columnar schema for its semantics. DuckDB (and Polars,
and DataFusion) register Arrow tables as virtual tables in zero-copy. SQL
just runs. There is no query language to learn, no UDF macro to register,
no extension to compile. The whole bridge is ~80 lines of Python in
[`python/stratum/sql.py`](../python/stratum/sql.py).

## Why this preserves the core advantage

The hot path never moved. Arrow conversion happens on demand, outside the
streaming loop, when a SQL consumer asks for the snapshot. The streaming
primitive still:

- runs at hardware speed (membrane = 0.26 ns, filter = 5.94 ns)
- uses O(K) memory regardless of N
- is mergeable (cross-process, cross-node, time-window)
- is persistable via the snapshot mechanism

The Arrow conversion is the *boundary* between "streaming Stratum" and
"batch SQL." That boundary is exactly where you want it: cheap, schema-
preserved, zero-copy where the data layout allows.

## The HyperLogLog primitive

HLL ships alongside the SQL bridge because:

1. It's the obvious next mergeable summary (per-register max is the join).
2. It maps to a SQL pattern (`COUNT(DISTINCT)`) that's *expensive* in
   every database — Stratum's HLL gives a 16 KB answer where a hashset
   needs O(unique-keys) bytes.
3. It rounds out the four-primitive set: Top-K (largest), HeavyHitters
   (most frequent), Filter (membership), Cardinality (distinct count).
   That's the full surface a typical SQL planner cares about for
   "exotic" aggregates.

## What's still genuinely missing

The gap between Stratum and a real streaming-SQL system is:

- **Streaming joins** — temporal joins, watermarked windows, late-data
  handling. These are query-engine territory; Stratum stays a primitive.
- **Multi-key composite types** — Stratum's primitives are all on
  `uint64`. Strings, tuples, structs require an upstream hash you supply.
- **Exact aggregates** — Stratum trades a small error bound for asymptotic
  speed-ups. If you need exact, run DuckDB on the full event log (and pay
  the O(N) memory + time).

These are honest gaps, and they're appropriately the gaps that *a query
engine* solves, not *a streaming primitive*. The right answer to those is
"use DuckDB or Materialize for the query layer; use Stratum for the
sketch layer." The Arrow bridge makes that composition trivial.

## Reading list

- Apache Arrow project — [arrow.apache.org](https://arrow.apache.org).
  The IPC format and the columnar memory layout are the protocol every
  modern analytics tool speaks.
- DuckDB's `register_arrow` API — zero-copy virtual tables from Arrow.
  This is the integration point we use.
- Flajolet et al., "HyperLogLog" (2007). The original paper. Surprisingly
  readable.
- Heule et al., "HyperLogLog in Practice" (2013). Google's production
  notes — bias correction, sparse representations, the engineering
  details that turn HLL from a paper into a system.
- Substrait — [substrait.io](https://substrait.io). The cross-engine
  query-plan format. The future of Right Move 1 above; once Substrait
  stabilizes, registering Stratum as a recognized operator across all
  engines becomes a single declaration.
