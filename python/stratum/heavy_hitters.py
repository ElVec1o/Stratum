"""Heavy-hitters detection via Misra-Gries — with mergeable semantics.

Two backends, same API as TopK / StreamFilter:

    from stratum import HeavyHitters

    hh = HeavyHitters(k=64)           # pure-Python collections.Counter (default)
    hh.add(user_id); hh.add_many(arr)
    hh.top(10)                        # [(key, count), ...]

    hh = HeavyHitters(k=64, backend="native")   # libstratum's Misra-Gries

Both backends are MERGEABLE — the property that unlocks the rest:

    a = HeavyHitters(k=64); a.add_many(arr_a)
    b = HeavyHitters(k=64); b.add_many(arr_b)
    c = HeavyHitters.merge(a, b)
    # c is what you'd have built from arr_a + arr_b (with bounded error).

This single property gives you:
    - cross-process global views (no coordinator, no consensus)
    - persistence: hh.save(path); HeavyHitters.load(path)
    - time-window rollups (merge per-window summaries on demand)

See math/05_mergeable_summaries.md for the theory.
"""
from __future__ import annotations

import ctypes as C
from collections import Counter
from typing import Iterable, Optional, Tuple, Union

from ._ffi import _lib

# ---------------------------------------------------------------------------
#  C ABI bindings
# ---------------------------------------------------------------------------
_lib.stratum_hh_new.argtypes      = [C.c_uint64]
_lib.stratum_hh_new.restype       = C.c_void_p
_lib.stratum_hh_free.argtypes     = [C.c_void_p]
_lib.stratum_hh_free.restype      = None
_lib.stratum_hh_add.argtypes      = [C.c_void_p, C.c_uint64]
_lib.stratum_hh_add.restype       = None
_lib.stratum_hh_add_bulk.argtypes = [C.c_void_p, C.POINTER(C.c_uint64), C.c_uint64]
_lib.stratum_hh_add_bulk.restype  = None
_lib.stratum_hh_top.argtypes      = [C.c_void_p, C.c_uint64,
                                     C.POINTER(C.c_uint64), C.POINTER(C.c_uint64),
                                     C.c_uint64]
_lib.stratum_hh_top.restype       = C.c_uint64
_lib.stratum_hh_k.argtypes        = [C.c_void_p]; _lib.stratum_hh_k.restype     = C.c_uint64
_lib.stratum_hh_live.argtypes     = [C.c_void_p]; _lib.stratum_hh_live.restype  = C.c_uint64
_lib.stratum_hh_total.argtypes    = [C.c_void_p]; _lib.stratum_hh_total.restype = C.c_uint64
_lib.stratum_hh_save.argtypes     = [C.c_void_p, C.c_char_p]; _lib.stratum_hh_save.restype = C.c_int
_lib.stratum_hh_load.argtypes     = [C.c_char_p];             _lib.stratum_hh_load.restype = C.c_void_p
_lib.stratum_hh_merge.argtypes    = [C.c_void_p, C.c_void_p]; _lib.stratum_hh_merge.restype = C.c_void_p


# ---------------------------------------------------------------------------
#  Python backend — collections.Counter wrapped in Misra-Gries semantics.
# ---------------------------------------------------------------------------
class _PyHH:
    def __init__(self, k: int):
        self.k = k
        self.t: Counter = Counter()
        self.total = 0

    def add(self, key: int):
        self.total += 1
        if key in self.t:
            self.t[key] += 1
        elif len(self.t) < self.k:
            self.t[key] = 1
        else:
            # Misra-Gries decrement step. O(K) — same as native.
            for k in list(self.t):
                self.t[k] -= 1
                if self.t[k] == 0:
                    del self.t[k]

    def add_many(self, keys):
        # Fast path for the "few heavy hitters" case: count the chunk first,
        # then fold into self. Equivalent to streaming one at a time, but lets
        # numpy / Counter do the inner loop.
        try:
            import numpy as np
            if isinstance(keys, np.ndarray):
                unique, counts = np.unique(keys, return_counts=True)
                for k, c in zip(unique.tolist(), counts.tolist()):
                    self._absorb(int(k), int(c))
                self.total += int(keys.size)
                return
        except ImportError:
            pass
        for key in keys: self.add(int(key))

    def _absorb(self, key: int, c: int):
        """Internal: add `c` occurrences of `key`, doing decrements as needed."""
        if key in self.t:
            self.t[key] += c
            return
        # The key isn't tracked. We need to fold in c occurrences. Each
        # occurrence either fills a slot (if vacant) or triggers a decrement.
        while c > 0:
            if len(self.t) < self.k:
                self.t[key] = c
                return
            # Decrement everyone by min(c, min_count). Any counter that hits 0
            # is freed. This is the batched MG decrement.
            min_c = min(self.t.values())
            d = min(c, min_c)
            for k in list(self.t):
                self.t[k] -= d
                if self.t[k] == 0: del self.t[k]
            c -= d
        # If c==0 here, the key wasn't placed — that's the MG semantics.

    def top(self, n: int):
        return self.t.most_common(n)

    def live(self): return len(self.t)
    def total_events(self): return self.total

    def save(self, path: str):
        import pickle
        with open(path, "wb") as f:
            pickle.dump({"k": self.k, "t": dict(self.t), "total": self.total}, f)

    @classmethod
    def load(cls, path: str):
        import pickle
        with open(path, "rb") as f: d = pickle.load(f)
        h = cls(d["k"]); h.t = Counter(d["t"]); h.total = d["total"]; return h

    @classmethod
    def merge(cls, a: "_PyHH", b: "_PyHH"):
        k = max(a.k, b.k)
        m = cls(k); m.total = a.total + b.total
        u: Counter = a.t + b.t
        if len(u) <= k:
            m.t = u; return m
        # Mergeable-summary trick: take top-K, subtract the (k+1)-th from all.
        items = sorted(u.items(), key=lambda kv: -kv[1])
        cutoff = items[k][1]
        for key, c in items[:k]:
            if c > cutoff: m.t[key] = c - cutoff
        return m


# ---------------------------------------------------------------------------
#  Native backend wrapper — thin shell around libstratum's MisraGries.
# ---------------------------------------------------------------------------
class _NativeHH:
    def __init__(self, k: int, _handle: Optional[int] = None):
        if _handle is not None:
            self._h = _handle
        else:
            self._h = _lib.stratum_hh_new(k)
            if not self._h:
                raise RuntimeError("stratum_hh_new failed")
        self.k = k

    def __del__(self):
        try:
            if getattr(self, "_h", None):
                _lib.stratum_hh_free(self._h); self._h = None
        except Exception: pass

    def add(self, key: int):
        _lib.stratum_hh_add(self._h, key)

    def add_many(self, keys):
        try:
            import numpy as np
            if isinstance(keys, np.ndarray):
                a = np.ascontiguousarray(keys, dtype=np.uint64)
                _lib.stratum_hh_add_bulk(self._h, a.ctypes.data_as(C.POINTER(C.c_uint64)), a.size)
                return
        except ImportError:
            pass
        n = len(keys); buf = (C.c_uint64 * n)(*keys)
        _lib.stratum_hh_add_bulk(self._h, buf, n)

    def top(self, n: int):
        n = int(n)
        ks = (C.c_uint64 * n)(); cs = (C.c_uint64 * n)()
        got = _lib.stratum_hh_top(self._h, n, ks, cs, n)
        return [(int(ks[i]), int(cs[i])) for i in range(int(got))]

    def live(self): return int(_lib.stratum_hh_live(self._h))
    def total_events(self): return int(_lib.stratum_hh_total(self._h))

    def save(self, path: str):
        if _lib.stratum_hh_save(self._h, path.encode("utf-8")) != 0:
            raise RuntimeError(f"stratum_hh_save failed: {path}")

    @classmethod
    def load(cls, path: str):
        h = _lib.stratum_hh_load(path.encode("utf-8"))
        if not h: raise RuntimeError(f"stratum_hh_load failed: {path}")
        # k is stored in the file; ask the lib.
        return cls(int(_lib.stratum_hh_k(h)), _handle=h)

    @classmethod
    def merge(cls, a: "_NativeHH", b: "_NativeHH"):
        h = _lib.stratum_hh_merge(a._h, b._h)
        if not h: raise RuntimeError("stratum_hh_merge failed")
        return cls(max(a.k, b.k), _handle=h)


# ---------------------------------------------------------------------------
#  Public façade
# ---------------------------------------------------------------------------
class HeavyHitters:
    """Heavy-hitters via Misra-Gries with mergeable semantics.

    Parameters
    ----------
    k : int
        Maximum number of slots. The Misra-Gries guarantee is that any key
        with frequency > total / (k+1) is in the result, with count
        underestimated by at most total / (k+1).
    backend : "python" | "native" | "auto"
        "python" (default for portability): no C build required.
        "native": uses libstratum's open-addressing implementation.
        "auto": prefers "python".
    """
    def __init__(self, k: int, backend: str = "python"):
        if backend == "auto": backend = "python"
        if backend not in ("python", "native"):
            raise ValueError("backend must be 'python', 'native', or 'auto'")
        self._backend = backend
        self._impl = _NativeHH(k) if backend == "native" else _PyHH(k)
        self.k = k

    @property
    def backend(self) -> str: return self._backend

    def add(self, key: int): self._impl.add(int(key))
    def add_many(self, keys): self._impl.add_many(keys)
    def top(self, n: int = None) -> list[Tuple[int, int]]:
        if n is None: n = self.k
        return self._impl.top(int(n))
    def live(self) -> int: return self._impl.live()
    def total_events(self) -> int: return self._impl.total_events()

    def save(self, path: str): self._impl.save(path)

    @classmethod
    def load(cls, path: str, backend: str = "python") -> "HeavyHitters":
        impl_cls = _NativeHH if backend == "native" else _PyHH
        impl = impl_cls.load(path)
        obj = cls.__new__(cls)
        obj._backend = backend
        obj._impl = impl
        obj.k = impl.k
        return obj

    @classmethod
    def merge(cls, a: "HeavyHitters", b: "HeavyHitters") -> "HeavyHitters":
        if a._backend != b._backend:
            raise ValueError("cannot merge across backends; load both with the same backend")
        merged_impl = type(a._impl).merge(a._impl, b._impl)
        obj = cls.__new__(cls)
        obj._backend = a._backend
        obj._impl = merged_impl
        obj.k = merged_impl.k
        return obj
