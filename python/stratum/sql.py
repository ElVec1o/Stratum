"""
================================================================================
  stratum.sql — the bridge between Stratum's primitives and SQL engines.
================================================================================

Stratum doesn't ship a query engine. Instead it exposes its state in the
universal columnar protocol (Apache Arrow) so that *any* SQL engine can
query it: DuckDB, Polars, ClickHouse, DataFusion, Velox.

Conceptually:

    Stratum primitive    ↔    SQL pattern
    ───────────────────────────────────────────────────────────
    TopK                 ↔    ORDER BY x DESC LIMIT K
    HeavyHitters         ↔    GROUP BY x ORDER BY COUNT(*) DESC LIMIT K
    Filter               ↔    WHERE x IN (set)
    Cardinality (HLL)    ↔    COUNT(DISTINCT x)
    merge()              ↔    UNION ALL + re-aggregate

Stratum is the *fast streaming implementation* of these specific patterns.
The Arrow table conversion lets a SQL engine treat Stratum's result as a
table — joinable, filterable, windowable — without giving up the
streaming-friendly properties (mergeability, persistence, dual backend).

Usage:

    import stratum, duckdb
    hh = stratum.HeavyHitters(k=100); hh.add_many(arr)
    arrow_tbl = stratum.sql.to_arrow(hh)

    con = duckdb.connect()
    con.register("hits", arrow_tbl)
    con.sql('''
        SELECT h.key, h.count, u.name, u.org
        FROM hits h JOIN users u ON h.key = u.id
        ORDER BY h.count DESC LIMIT 10
    ''')

That's it. Stratum did the streaming heavy lifting; DuckDB does the joins
and projections. No new query language. No new database.
"""
from __future__ import annotations

from typing import Any, Optional

from .topk import TopK
from .heavy_hitters import HeavyHitters
from .cardinality import Cardinality


def to_arrow(obj: Any):
    """Convert a Stratum primitive to a pyarrow.Table.

    Schemas:
      TopK              → (rank: int32, value: uint64)
      HeavyHitters      → (key: uint64, count: uint64)
      Cardinality (HLL) → (precision: uint8, estimate: float64)  [scalar table]
    """
    import pyarrow as pa

    if isinstance(obj, TopK):
        top = obj.top()
        return pa.table({
            "rank":  pa.array(range(1, len(top) + 1), type=pa.int32()),
            "value": pa.array(top, type=pa.uint64()),
        })

    if isinstance(obj, HeavyHitters):
        rows = obj.top(obj.k)
        keys = [k for k, _ in rows]
        counts = [c for _, c in rows]
        return pa.table({
            "key":   pa.array(keys, type=pa.uint64()),
            "count": pa.array(counts, type=pa.uint64()),
        })

    if isinstance(obj, Cardinality):
        return pa.table({
            "precision": pa.array([obj.precision], type=pa.uint8()),
            "estimate":  pa.array([obj.estimate()], type=pa.float64()),
        })

    raise TypeError(f"to_arrow: unsupported type {type(obj).__name__}")


def register(con, name: str, obj: Any) -> None:
    """Register a Stratum primitive as a queryable table in a DuckDB connection.

    After this call, `name` is a virtual table that any SQL statement can
    reference. Updates to the primitive are NOT reflected — call register()
    again with the same name to refresh.

    Example:
        con = duckdb.connect()
        stratum.sql.register(con, "hh", my_heavy_hitters)
        con.sql("SELECT * FROM hh WHERE count > 100")
    """
    tbl = to_arrow(obj)
    con.register(name, tbl)


def topk_from_column(values, k: int = 100, backend: str = "auto"):
    """One-liner: build a TopK from a column (numpy array / pyarrow array /
    pandas Series / polars Series). Returns the TopK primitive.

    The caller chooses what to do next:
        topk_from_column(df["latency_us"], k=50).top()
        stratum.sql.to_arrow(stratum.sql.topk_from_column(...))
    """
    import numpy as np
    if hasattr(values, "to_numpy"): values = values.to_numpy()
    arr = np.ascontiguousarray(values, dtype=np.uint64)
    tk = TopK(k=k, backend=backend)
    tk.add_many(arr)
    return tk


def heavy_hitters_from_column(values, k: int = 64, backend: str = "auto"):
    """One-liner: build a HeavyHitters from a column."""
    import numpy as np
    if hasattr(values, "to_numpy"): values = values.to_numpy()
    arr = np.ascontiguousarray(values, dtype=np.uint64)
    hh = HeavyHitters(k=k, backend=backend)
    hh.add_many(arr)
    return hh


def cardinality_from_column(values, precision: int = 14, backend: str = "native"):
    """One-liner: estimate distinct count of a column via HLL."""
    import numpy as np
    if hasattr(values, "to_numpy"): values = values.to_numpy()
    arr = np.ascontiguousarray(values, dtype=np.uint64)
    c = Cardinality(precision=precision, backend=backend)
    c.add_many(arr)
    return c
