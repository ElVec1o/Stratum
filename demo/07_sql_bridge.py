"""
================================================================================
  STRATUM — THE SQL BRIDGE
================================================================================

Stratum doesn't ship a query engine. Instead, its primitives expose
.to_arrow() — so every SQL engine that already exists (DuckDB, Polars,
DataFusion, ClickHouse via Arrow) can query Stratum's streaming state as a
regular table.

The mental model:

    Stratum primitive    ↔    SQL pattern it implements fast
    ─────────────────────────────────────────────────────────────────────
    TopK                 ↔    ORDER BY x DESC LIMIT K
    HeavyHitters         ↔    GROUP BY x ORDER BY COUNT(*) DESC LIMIT K
    Cardinality (HLL)    ↔    COUNT(DISTINCT x)
    merge() of summaries ↔    UNION ALL + re-aggregate without re-scanning

Stratum does the streaming heavy lifting; DuckDB does the joins, projections,
and window functions. Both halves stay good at what they're good at.

This demo:
  1. Builds three Stratum primitives over the same synthetic event stream.
  2. Exposes each as an Arrow table.
  3. Runs real SQL against them — including a JOIN with a separate users table.
  4. Compares Stratum-then-SQL vs DuckDB-only on the same task.
"""
from __future__ import annotations

import time
import numpy as np
import duckdb
import pyarrow as pa

import stratum
from stratum import TopK, HeavyHitters, Cardinality

# ---------------------------------------------------------------------------
#  Workload — a synthetic event log with user_id, latency, and a few attackers.
# ---------------------------------------------------------------------------
N_EVENTS  = 5_000_000
N_USERS   = 200_000
ATTACKERS = np.array([100, 200, 300, 400, 500, 600, 700, 800], dtype=np.uint64)
# MG guarantees keys with freq > N/(K+1) are tracked. K=32 → threshold ≈ 151k.
# Put each attacker at 300k events (6% of stream) — comfortably above.
ATTACKER_FREQ = 300_000

def make_workload(seed: int = 7):
    rng = np.random.default_rng(seed)
    n_normal = N_EVENTS - len(ATTACKERS) * ATTACKER_FREQ
    normal_ids = rng.integers(1_000_000, 1_000_000 + N_USERS,
                              size=n_normal, dtype=np.uint64)
    user_ids = np.concatenate([np.repeat(ATTACKERS, ATTACKER_FREQ), normal_ids])
    # Latencies: most fast, attackers slow (DoS pattern).
    latency_us = rng.integers(100, 5000, size=N_EVENTS, dtype=np.uint64)
    latency_us[:len(ATTACKERS) * ATTACKER_FREQ] = rng.integers(
        50_000, 500_000, size=len(ATTACKERS) * ATTACKER_FREQ, dtype=np.uint64)
    perm = rng.permutation(N_EVENTS)
    return user_ids[perm], latency_us[perm]

# ---------------------------------------------------------------------------
#  The reference "users" dimension table — what we'll JOIN against.
# ---------------------------------------------------------------------------
def make_users_table():
    rows = []
    # Tag the attackers explicitly.
    for uid in ATTACKERS.tolist():
        rows.append((uid, f"attacker-{uid}", "blocked", "fraud-team"))
    # And a sample of normal users.
    for i in range(1_000_000, 1_000_000 + 100):
        rows.append((i, f"user-{i}", "active", "free"))
    return pa.table({
        "id":   pa.array([r[0] for r in rows], type=pa.uint64()),
        "name": pa.array([r[1] for r in rows]),
        "status": pa.array([r[2] for r in rows]),
        "tier": pa.array([r[3] for r in rows]),
    })

# ---------------------------------------------------------------------------
def banner(s):
    print()
    print("=" * 78)
    print(f"  {s}")
    print("=" * 78)

# ---------------------------------------------------------------------------
def main():
    print(__doc__)
    user_ids, latency_us = make_workload()
    users = make_users_table()
    print(f"  Workload: {N_EVENTS:,} events, {N_USERS:,} normal users, "
          f"{len(ATTACKERS)} attackers.\n")

    con = duckdb.connect()
    con.register("users", users)

    # ----------------------------------------------------------------------
    #  PART 1 — Stratum builds three streaming summaries
    # ----------------------------------------------------------------------
    banner("PART 1 — Three Stratum primitives over the same stream")

    t0 = time.perf_counter()
    tk = TopK(k=20, backend="python");          tk.add_many(latency_us)
    hh = HeavyHitters(k=32, backend="native");  hh.add_many(user_ids)
    hl = Cardinality(precision=14);             hl.add_many(user_ids)
    elapsed = time.perf_counter() - t0
    print(f"  built all three in {elapsed*1000:.1f} ms "
          f"({N_EVENTS / elapsed / 1e6:.1f} M ev/s aggregate)")

    print(f"\n  TopK         (Top-20 slowest requests)      → bytes: ~{20*8:,}")
    print(f"  HeavyHitters (Top-32 most frequent user_ids) → bytes: ~{32*16:,}")
    print(f"  Cardinality  (distinct users HLL@14)         → bytes: {hl._impl.m:,}")

    # ----------------------------------------------------------------------
    #  PART 2 — Each becomes a queryable Arrow table
    # ----------------------------------------------------------------------
    banner("PART 2 — Each primitive becomes an Arrow table → DuckDB sees it")

    stratum.sql.register(con, "slowest",    tk)
    stratum.sql.register(con, "heaviest",   hh)
    stratum.sql.register(con, "distinct_u", hl)

    print("  registered tables:", con.sql("SHOW TABLES").fetchall())
    print()
    print("  SQL: SELECT * FROM heaviest LIMIT 5")
    print(con.sql("SELECT * FROM heaviest LIMIT 5"))

    print("  SQL: SELECT * FROM distinct_u   -- single-row HLL summary")
    print(con.sql("SELECT * FROM distinct_u"))

    # ----------------------------------------------------------------------
    #  PART 3 — Real SQL: a JOIN
    # ----------------------------------------------------------------------
    banner("PART 3 — JOIN Stratum's Top-K against the users dimension table")
    print("""
  This is the kind of query Stratum couldn't answer alone before. The
  JOIN is DuckDB's job; the streaming aggregation is Stratum's job.
""")
    res = con.sql("""
        SELECT h.key AS user_id, h.count AS event_count,
               u.name, u.status, u.tier
        FROM heaviest h
        LEFT JOIN users u ON h.key = u.id
        ORDER BY h.count DESC
        LIMIT 12
    """).fetchall()
    print("  user_id    count       name             status     tier")
    print("  " + "-" * 60)
    for row in res:
        uid, cnt, name, status, tier = row
        print(f"  {uid:<10} {cnt:>7,}    {str(name):<16} {str(status):<10} {str(tier)}")

    # ----------------------------------------------------------------------
    #  PART 4 — A window aggregate: top-K AND distinct count per "bucket"
    # ----------------------------------------------------------------------
    banner("PART 4 — Window aggregate via mergeable summaries")
    print("""
  Suppose we have one HLL per 1M-event window. The HLL for the entire stream
  is the merge of all per-window HLLs — O(buckets * register_count), NOT
  O(N). That's the mergeable-summary property doing window aggregates
  without a re-scan.
""")
    bucket_size = 1_000_000
    bucket_hlls = []
    for start in range(0, N_EVENTS, bucket_size):
        h = Cardinality(precision=14)
        h.add_many(user_ids[start:start + bucket_size])
        bucket_hlls.append(h)

    # Merge them ALL.
    from functools import reduce
    merged = reduce(Cardinality.merge, bucket_hlls)

    # Compare to single-pass.
    single = Cardinality(precision=14); single.add_many(user_ids)

    print(f"  per-bucket HLLs (5 buckets of 1M events each)")
    for i, h in enumerate(bucket_hlls):
        print(f"    bucket {i}: {h.estimate():,.0f} distinct")
    print(f"\n  merge(all buckets):     {merged.estimate():,.0f}")
    print(f"  single-pass HLL:        {single.estimate():,.0f}")
    print(f"  true (numpy.unique):    {len(np.unique(user_ids)):,}")
    print(f"\n  → same answer (within HLL error), built from 5 mergeable summaries.")
    print(f"  → for hour-by-hour rollups over a year, that's 8760 merges vs 1 rescan.")

    # ----------------------------------------------------------------------
    #  PART 5 — Honest comparison: Stratum-then-SQL vs DuckDB-only
    # ----------------------------------------------------------------------
    banner("PART 5 — Stratum-then-SQL  vs  DuckDB-only")
    print("""
  The same question ("Top-32 most frequent user_ids JOIN users table") run
  two ways:
    (a) Build HeavyHitters in Stratum (streaming-friendly), pass result to
        DuckDB for the JOIN.
    (b) Hand the full event log to DuckDB and let it do GROUP BY + JOIN.

  DuckDB will be FASTER in this one-shot, fully-in-memory case — it's a
  best-in-class columnar engine and has every right to win on a batch. The
  point of (a) is that the *Stratum part* is STREAMING-FRIENDLY: it's
  mergeable, persistable, dual-backend, has a guaranteed flat tail. You can
  build the HeavyHitters online over months of data using O(K) memory; the
  DuckDB approach needs the full event log.
""")
    # (a) Stratum-then-SQL
    t0 = time.perf_counter()
    hh2 = HeavyHitters(k=32, backend="native"); hh2.add_many(user_ids)
    stratum.sql.register(con, "h2", hh2)
    rows_a = con.sql("""SELECT h.key, h.count, u.name
                        FROM h2 h LEFT JOIN users u ON h.key = u.id
                        ORDER BY h.count DESC LIMIT 32""").fetchall()
    t_a = time.perf_counter() - t0

    # (b) DuckDB-only — register the raw event log
    raw = pa.table({"user_id": pa.array(user_ids, type=pa.uint64())})
    con.register("raw", raw)
    t0 = time.perf_counter()
    rows_b = con.sql("""SELECT r.user_id, COUNT(*) AS cnt, u.name
                        FROM raw r LEFT JOIN users u ON r.user_id = u.id
                        GROUP BY r.user_id, u.name
                        ORDER BY cnt DESC LIMIT 32""").fetchall()
    t_b = time.perf_counter() - t0

    print(f"  (a) Stratum-then-SQL: {t_a*1000:6.1f} ms   "
          f"(streaming-friendly; mergeable; O(K) state)")
    print(f"  (b) DuckDB-only:      {t_b*1000:6.1f} ms   "
          f"(fast in-memory batch; can't stream; ~{N_EVENTS*8/1e6:.0f} MB state)")
    print(f"\n  → Use (b) for batch analytics. Use (a) when state size or")
    print(f"    online updates matter — that's where Stratum keeps winning.")

    banner("SUMMARY")
    print("""
    Stratum primitives → Arrow tables → any SQL engine can query them.

  Real SQL ran against the streaming summaries. Top-K results were JOINed
  against a dimension table without writing a single new line of query
  engine code. Mergeable summaries gave us window aggregates over 5 buckets
  without re-scanning the stream. HyperLogLog gave us COUNT(DISTINCT) with
  16 KB of state vs O(unique-keys) for a hashset.

  Mergeable summaries give us persistence (snapshot + merge), distribution
  (merge across nodes), and time-window rollups. The Arrow bridge gives us
  SQL. The hot path stays untouched in both directions.
""")

if __name__ == "__main__":
    main()
