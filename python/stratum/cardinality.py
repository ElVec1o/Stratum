"""HyperLogLog cardinality — mergeable, persistable, SQL-compatible.

Drop-in for `COUNT(DISTINCT x)` patterns when exact isn't required. Standard
error is ~0.81% at the default precision=14 (16KB of state) — well below
the noise floor of most production analytics.

Mergeable: two HLLs merge into the HLL of the union of their inputs,
*exactly* (no error inflation from the merge itself). Use cases:
  - hourly distinct-counts → daily distinct-count via N merges, no rescan
  - per-shard distinct-counts → fleet-wide via gossip merge
  - snapshot to disk → recover via merge(load(snap), in_memory)
"""
from __future__ import annotations

import ctypes as C
import math
from typing import Optional

from ._ffi import _lib

# C ABI bindings
_lib.stratum_hll_new.argtypes      = [C.c_uint8]
_lib.stratum_hll_new.restype       = C.c_void_p
_lib.stratum_hll_free.argtypes     = [C.c_void_p]
_lib.stratum_hll_free.restype      = None
_lib.stratum_hll_add.argtypes      = [C.c_void_p, C.c_uint64]
_lib.stratum_hll_add.restype       = None
_lib.stratum_hll_add_bulk.argtypes = [C.c_void_p, C.POINTER(C.c_uint64), C.c_uint64]
_lib.stratum_hll_add_bulk.restype  = None
_lib.stratum_hll_cardinality.argtypes = [C.c_void_p]
_lib.stratum_hll_cardinality.restype  = C.c_double
_lib.stratum_hll_registers.argtypes   = [C.c_void_p]
_lib.stratum_hll_registers.restype    = C.c_uint64
_lib.stratum_hll_precision.argtypes   = [C.c_void_p]
_lib.stratum_hll_precision.restype    = C.c_uint8
_lib.stratum_hll_dump.argtypes        = [C.c_void_p, C.POINTER(C.c_uint8)]
_lib.stratum_hll_dump.restype         = None
_lib.stratum_hll_save.argtypes        = [C.c_void_p, C.c_char_p]
_lib.stratum_hll_save.restype         = C.c_int
_lib.stratum_hll_load.argtypes        = [C.c_char_p]
_lib.stratum_hll_load.restype         = C.c_void_p
_lib.stratum_hll_merge.argtypes       = [C.c_void_p, C.c_void_p]
_lib.stratum_hll_merge.restype        = C.c_void_p


class _PyHLL:
    """Pure-Python HLL — same math as native, slower per-add."""
    def __init__(self, precision: int = 14):
        if not 4 <= precision <= 18:
            raise ValueError("precision must be in [4, 18]")
        import numpy as np
        self.p = precision
        self.m = 1 << precision
        self.r = np.zeros(self.m, dtype=np.uint8)
        self._np = np

    def add(self, key: int):
        # SplitMix64-ish; must match libstratum's fast_hash for cross-backend merge.
        # For now we use Python's hash — only compatible with itself, not native.
        h = (key ^ 0xc0ffee) & 0xFFFFFFFFFFFFFFFF
        h ^= h >> 33; h = (h * 0xff51afd7ed558ccd) & 0xFFFFFFFFFFFFFFFF
        h ^= h >> 33; h = (h * 0xc4ceb9fe1a85ec53) & 0xFFFFFFFFFFFFFFFF
        h ^= h >> 33
        idx = h >> (64 - self.p)
        w = ((h << self.p) | (1 << (self.p - 1))) & 0xFFFFFFFFFFFFFFFF
        # leading zeros of w over 64 bits + 1
        rank = 64 - w.bit_length() + 1 if w else 64
        if rank > self.r[idx]: self.r[idx] = rank

    def add_many(self, keys):
        for k in keys: self.add(int(k))

    def cardinality(self) -> float:
        m = self.m
        sum_ = float((2.0 ** (-self.r.astype(self._np.int32))).sum())
        zeros = int((self.r == 0).sum())
        if m == 16:    alpha = 0.673
        elif m == 32:  alpha = 0.697
        elif m == 64:  alpha = 0.709
        else:          alpha = 0.7213 / (1.0 + 1.079 / m)
        E = alpha * m * m / sum_
        if E <= 2.5 * m and zeros > 0:
            return m * math.log(m / zeros)
        return E

    @staticmethod
    def merge(a, b):
        import numpy as np
        if a.p != b.p: raise ValueError("precision mismatch")
        m = _PyHLL(a.p); m.r = np.maximum(a.r, b.r); return m

    def save(self, path: str):
        import pickle
        with open(path, "wb") as f:
            pickle.dump({"p": self.p, "r": self.r}, f)

    @classmethod
    def load(cls, path: str):
        import pickle
        with open(path, "rb") as f: d = pickle.load(f)
        h = cls(d["p"]); h.r = d["r"]; return h


class _NativeHLL:
    def __init__(self, precision: int = 14, _handle: Optional[int] = None):
        if _handle is not None:
            self._h = _handle
            self.p = int(_lib.stratum_hll_precision(_handle))
        else:
            self._h = _lib.stratum_hll_new(precision)
            if not self._h: raise RuntimeError("stratum_hll_new failed")
            self.p = precision
        self.m = 1 << self.p

    def __del__(self):
        try:
            if getattr(self, "_h", None):
                _lib.stratum_hll_free(self._h); self._h = None
        except Exception: pass

    def add(self, key: int): _lib.stratum_hll_add(self._h, key)

    def add_many(self, keys):
        try:
            import numpy as np
            if isinstance(keys, np.ndarray):
                a = np.ascontiguousarray(keys, dtype=np.uint64)
                _lib.stratum_hll_add_bulk(self._h,
                    a.ctypes.data_as(C.POINTER(C.c_uint64)), a.size)
                return
        except ImportError:
            pass
        n = len(keys); buf = (C.c_uint64 * n)(*keys)
        _lib.stratum_hll_add_bulk(self._h, buf, n)

    def cardinality(self) -> float:
        return float(_lib.stratum_hll_cardinality(self._h))

    def save(self, path: str):
        if _lib.stratum_hll_save(self._h, path.encode("utf-8")) != 0:
            raise RuntimeError(f"stratum_hll_save failed: {path}")

    @classmethod
    def load(cls, path: str):
        h = _lib.stratum_hll_load(path.encode("utf-8"))
        if not h: raise RuntimeError(f"stratum_hll_load failed: {path}")
        return cls(_handle=h)

    @classmethod
    def merge(cls, a, b):
        h = _lib.stratum_hll_merge(a._h, b._h)
        if not h: raise RuntimeError("stratum_hll_merge failed")
        return cls(_handle=h)


class Cardinality:
    """Estimate distinct count of a stream. Dual backend, mergeable."""
    def __init__(self, precision: int = 14, backend: str = "native"):
        # native default here — pure-Python HLL is slow per-add (no SIMD)
        if backend == "auto": backend = "native"
        if backend not in ("python", "native"):
            raise ValueError("backend must be 'python', 'native', 'auto'")
        self._backend = backend
        self._impl = _NativeHLL(precision) if backend == "native" else _PyHLL(precision)
        self.precision = precision

    @property
    def backend(self): return self._backend

    def add(self, key: int): self._impl.add(int(key))
    def add_many(self, keys): self._impl.add_many(keys)
    def estimate(self) -> float: return self._impl.cardinality()

    def save(self, path: str): self._impl.save(path)

    @classmethod
    def load(cls, path: str, backend: str = "native") -> "Cardinality":
        impl_cls = _NativeHLL if backend == "native" else _PyHLL
        impl = impl_cls.load(path)
        o = cls.__new__(cls)
        o._backend = backend; o._impl = impl
        o.precision = impl.p
        return o

    @classmethod
    def merge(cls, a: "Cardinality", b: "Cardinality") -> "Cardinality":
        if a._backend != b._backend:
            raise ValueError("cannot merge across backends")
        impl = type(a._impl).merge(a._impl, b._impl)
        o = cls.__new__(cls)
        o._backend = a._backend; o._impl = impl
        o.precision = impl.p
        return o
