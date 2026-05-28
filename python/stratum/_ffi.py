"""ctypes FFI for libstratum. Keep this thin — pure mechanical translation."""

from __future__ import annotations

import ctypes as C
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


def _find_lib() -> str:
    env = os.environ.get("STRATUM_LIB")
    if env:
        return env
    here = Path(__file__).resolve().parent
    candidates = [
        here.parent.parent / "code" / "build" / "libstratum.dylib",
        here.parent.parent / "code" / "build" / "libstratum.so",
    ]
    for p in candidates:
        if p.exists():
            return str(p)
    raise OSError(
        "libstratum not found. Build it with scripts/build.sh, or set STRATUM_LIB."
    )


_lib = C.CDLL(_find_lib())


class _CConfig(C.Structure):
    _fields_ = [
        ("shards", C.c_uint64),
        ("queue_size", C.c_uint64),
        ("expected_keys", C.c_uint64),
        ("local_k", C.c_uint64),
        ("global_k", C.c_uint64),
        ("topk_buffer", C.c_uint64),
        ("merge_interval_ms", C.c_uint64),
    ]


_lib.stratum_pipeline_new.argtypes = [C.POINTER(_CConfig)]
_lib.stratum_pipeline_new.restype = C.c_void_p

_lib.stratum_pipeline_free.argtypes = [C.c_void_p]
_lib.stratum_pipeline_free.restype = None

_lib.stratum_ingest.argtypes = [C.c_void_p, C.c_uint32, C.c_uint64]
_lib.stratum_ingest.restype = C.c_int

_lib.stratum_ingest_bulk.argtypes = [C.c_void_p, C.POINTER(C.c_uint64), C.c_uint64, C.c_int32]
_lib.stratum_ingest_bulk.restype = C.c_uint64

_lib.stratum_global_topk.argtypes = [C.c_void_p, C.POINTER(C.c_uint64), C.c_uint64]
_lib.stratum_global_topk.restype = C.c_uint64

_lib.stratum_merge_generation.argtypes = [C.c_void_p]
_lib.stratum_merge_generation.restype = C.c_uint64

_lib.stratum_drain.argtypes = [C.c_void_p, C.c_uint64]
_lib.stratum_drain.restype = None

_lib.stratum_shards.argtypes = [C.c_void_p]
_lib.stratum_shards.restype = C.c_uint64

_lib.stratum_version.argtypes = []
_lib.stratum_version.restype = C.c_char_p

_lib.stratum_build_flags.argtypes = []
_lib.stratum_build_flags.restype = C.c_uint64

_lib.stratum_filter_new.argtypes = [C.c_uint64, C.c_uint64]
_lib.stratum_filter_new.restype = C.c_void_p
_lib.stratum_filter_load.argtypes = [C.c_char_p]
_lib.stratum_filter_load.restype = C.c_void_p
_lib.stratum_filter_free.argtypes = [C.c_void_p]
_lib.stratum_filter_free.restype = None
_lib.stratum_filter_build_shard.argtypes = [C.c_void_p, C.c_uint32, C.POINTER(C.c_uint64), C.c_uint64]
_lib.stratum_filter_build_shard.restype = C.c_uint64
_lib.stratum_filter_contains.argtypes = [C.c_void_p, C.c_uint32, C.c_uint64]
_lib.stratum_filter_contains.restype = C.c_int
_lib.stratum_filter_save.argtypes = [C.c_void_p, C.c_char_p]
_lib.stratum_filter_save.restype = C.c_int
_lib.stratum_filter_shards.argtypes = [C.c_void_p]
_lib.stratum_filter_shards.restype = C.c_uint64
_lib.stratum_filter_blocks_per_shard.argtypes = [C.c_void_p]
_lib.stratum_filter_blocks_per_shard.restype = C.c_uint64
_lib.stratum_filter_footprint_bytes.argtypes = [C.c_void_p]
_lib.stratum_filter_footprint_bytes.restype = C.c_uint64


def version() -> str:
    return _lib.stratum_version().decode("ascii")


def build_flags() -> int:
    return int(_lib.stratum_build_flags())


def has_avx512_vpopcnt() -> bool:
    return (build_flags() & 1) != 0


@dataclass
class PipelineConfig:
    shards: int = 4
    queue_size: int = 1 << 14
    expected_keys: int = 1_000_000
    local_k: int = 1024
    global_k: int = 1024
    topk_buffer: int = 4096
    merge_interval_ms: int = 50

    def _to_c(self) -> _CConfig:
        return _CConfig(
            self.shards, self.queue_size, self.expected_keys,
            self.local_k, self.global_k, self.topk_buffer, self.merge_interval_ms,
        )


class Pipeline:
    """High-level handle. Use `ingest_bulk` for NumPy arrays of uint64."""

    def __init__(self, config: Optional[PipelineConfig] = None):
        self._cfg = config or PipelineConfig()
        cc = self._cfg._to_c()
        self._handle = _lib.stratum_pipeline_new(C.byref(cc))
        if not self._handle:
            raise RuntimeError("stratum_pipeline_new failed")

    def __enter__(self): return self
    def __exit__(self, *a): self.close()

    def close(self):
        if self._handle:
            _lib.stratum_pipeline_free(self._handle)
            self._handle = None

    def __del__(self):
        try: self.close()
        except Exception: pass

    @property
    def shards(self) -> int:
        return int(_lib.stratum_shards(self._handle))

    def ingest(self, shard: int, value: int) -> bool:
        return _lib.stratum_ingest(self._handle, shard, value) == 1

    def ingest_bulk(self, values, shard_hint: int = -1) -> int:
        """Accept a Python sequence, numpy array, or bytes of uint64s.

        Returns count accepted (rejections happen when the SPSC queue is full).
        """
        try:
            import numpy as np  # optional
            if isinstance(values, np.ndarray):
                arr = np.ascontiguousarray(values, dtype=np.uint64)
                ptr = arr.ctypes.data_as(C.POINTER(C.c_uint64))
                return int(_lib.stratum_ingest_bulk(self._handle, ptr, arr.size, shard_hint))
        except ImportError:
            pass
        # Fallback: copy through a ctypes array.
        n = len(values)
        buf = (C.c_uint64 * n)(*values)
        return int(_lib.stratum_ingest_bulk(self._handle, buf, n, shard_hint))

    def global_topk(self, capacity: Optional[int] = None) -> list[int]:
        cap = capacity if capacity is not None else self._cfg.global_k
        out = (C.c_uint64 * cap)()
        n = int(_lib.stratum_global_topk(self._handle, out, cap))
        return [int(out[i]) for i in range(n)]

    def merge_generation(self) -> int:
        return int(_lib.stratum_merge_generation(self._handle))

    def drain(self, timeout_ms: int = 5000) -> None:
        """Block until all ingested events are reflected in global_topk().

        End-of-stream call. Not for the hot path.
        """
        _lib.stratum_drain(self._handle, timeout_ms)


class Filter:
    """Standalone Galois filter — build / save / load / query.

    Use this when you have a known key set (e.g., an allow-list, a "seen" set
    from a prior window) and want zero-copy mmap'd queries from a file.
    """

    def __init__(self, expected_keys: int, shards: int = 1):
        self._handle = _lib.stratum_filter_new(expected_keys, shards)
        if not self._handle:
            raise RuntimeError("stratum_filter_new failed")

    @classmethod
    def load(cls, path: str) -> "Filter":
        h = _lib.stratum_filter_load(path.encode("utf-8"))
        if not h:
            raise RuntimeError(f"stratum_filter_load failed: {path}")
        obj = cls.__new__(cls)
        obj._handle = h
        return obj

    def __enter__(self): return self
    def __exit__(self, *a): self.close()
    def __del__(self):
        try: self.close()
        except Exception: pass

    def close(self):
        if self._handle:
            _lib.stratum_filter_free(self._handle)
            self._handle = None

    def build_shard(self, shard: int, keys) -> int:
        """Returns count of unbuildable blocks (0 = success)."""
        try:
            import numpy as np
            if isinstance(keys, np.ndarray):
                arr = np.ascontiguousarray(keys, dtype=np.uint64)
                ptr = arr.ctypes.data_as(C.POINTER(C.c_uint64))
                return int(_lib.stratum_filter_build_shard(self._handle, shard, ptr, arr.size))
        except ImportError:
            pass
        n = len(keys)
        buf = (C.c_uint64 * n)(*keys)
        return int(_lib.stratum_filter_build_shard(self._handle, shard, buf, n))

    def contains(self, shard: int, key: int) -> bool:
        return _lib.stratum_filter_contains(self._handle, shard, key) == 1

    def save(self, path: str) -> None:
        rc = _lib.stratum_filter_save(self._handle, path.encode("utf-8"))
        if rc != 0:
            raise RuntimeError(f"stratum_filter_save failed: {path}")

    @property
    def shards(self) -> int:
        return int(_lib.stratum_filter_shards(self._handle))

    @property
    def blocks_per_shard(self) -> int:
        return int(_lib.stratum_filter_blocks_per_shard(self._handle))

    @property
    def footprint_bytes(self) -> int:
        return int(_lib.stratum_filter_footprint_bytes(self._handle))

    def bits_per_key(self, n_keys: int) -> float:
        return self.footprint_bytes * 8.0 / max(n_keys, 1)
