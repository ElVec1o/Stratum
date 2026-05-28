"""Stratum — Python bindings + unified Top-K API.

Two backends, one API:

    from stratum import TopK
    tk = TopK(k=100)                 # pure Python + numpy — default
    tk.add_many(arr)
    tk.top()

    tk = TopK(k=100, backend="native")   # libstratum C++ pipeline

See `docs/why_stratum.md` for which backend to pick.
"""

from ._ffi import (
    Pipeline,
    PipelineConfig,
    Filter,
    version,
    build_flags,
    has_avx512_vpopcnt,
)
from .topk import TopK, StreamFilter
from .heavy_hitters import HeavyHitters
from .cardinality import Cardinality
from . import sql  # noqa: F401  — `stratum.sql.to_arrow(...)`, `register(...)`

__all__ = [
    # Unified API (preferred):
    "TopK", "StreamFilter", "HeavyHitters", "Cardinality",
    # SQL / Arrow bridge:
    "sql",
    # Lower-level FFI (for advanced users):
    "Pipeline", "PipelineConfig", "Filter",
    "version", "build_flags", "has_avx512_vpopcnt",
]
__version__ = version()
