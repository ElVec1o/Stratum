"""Unified Top-K API with two backends.

The same TopK / Filter classes work in two modes:

  backend="python"  — pure Python + numpy. Zero C build required.
                       * add_many() uses np.argpartition (O(N), SIMD'd).
                       * add() uses EVT-membrane + heapq (skips 99% of work
                         once the threshold catches up).
                       Wins on bulk throughput because there's no FFI hop
                       per call.

  backend="native"  — wraps libstratum's Pipeline. SPSC ring buffers,
                       shared-nothing worker threads, mmap-backed Galois
                       filter. Wins on:
                         * tail latency (no GC, no allocations, no syscalls)
                         * multi-producer scenarios
                         * multi-million-key dedup memory footprint

  backend="auto"    — defaults to "python" (always available, fast). Promote
                       to "native" explicitly when you've measured that you
                       need the tail-latency guarantee.

The architectural bet: most users hit Stratum at the Python boundary, where
numpy already gives us SIMD vectorization for free. The native path is the
escape hatch for when the *tail* — not the throughput — is the SLA.
"""
from __future__ import annotations

import heapq
from typing import Optional, Union

import numpy as np


# ---------------------------------------------------------------------------
#  Pure-Python + numpy backend.
# ---------------------------------------------------------------------------

class _PyTopK:
    """EVT-membrane Top-K. Streaming via heapq; bulk via np.argpartition."""

    def __init__(self, k: int):
        self.k = k
        # The internal storage is a numpy array (for vectorized add_many) plus
        # an optional heapified flag for streaming add().
        self._buf: np.ndarray = np.empty(0, dtype=np.uint64)
        self._heap: list[int] = []   # used only on the streaming path
        self._heapified = False
        self._thr: int = 0           # current K-th largest, or 0 if not full

    # --- streaming path: O(log K) per add, but membrane skips 99% ----------
    def _ensure_heap(self):
        if self._heapified: return
        # Move buf into heap; clear buf.
        if self._buf.size:
            self._heap = self._buf.tolist()
            heapq.heapify(self._heap)
            self._buf = np.empty(0, dtype=np.uint64)
        self._heapified = True

    def add(self, v: int) -> None:
        # Membrane check — short-circuits 99%+ of streams.
        if v <= self._thr:
            return
        self._ensure_heap()
        if len(self._heap) < self.k:
            heapq.heappush(self._heap, int(v))
            if len(self._heap) == self.k:
                self._thr = self._heap[0]
        elif v > self._heap[0]:
            heapq.heapreplace(self._heap, int(v))
            self._thr = self._heap[0]

    # --- bulk path: O(N) via argpartition, SIMD'd in numpy -----------------
    def add_many(self, arr) -> None:
        arr = np.ascontiguousarray(arr, dtype=np.uint64)

        # Stage 1: vectorized membrane filter. Drops 99%+ of mature streams.
        if self._thr > 0:
            arr = arr[arr > self._thr]
            if arr.size == 0:
                return

        # Stage 2: merge with current state (whichever container holds it).
        if self._heapified and self._heap:
            current = np.fromiter(self._heap, dtype=np.uint64, count=len(self._heap))
            combined = np.concatenate([current, arr])
            self._heap = []
            self._heapified = False
        elif self._buf.size:
            combined = np.concatenate([self._buf, arr])
        else:
            combined = arr

        # Stage 3: trim back to K via argpartition.
        if combined.size <= self.k:
            self._buf = combined
        else:
            # K-th-largest via O(N) partial-selection. argpartition with
            # `combined.size - k` puts the K largest in the *right* tail.
            idx = np.argpartition(combined, combined.size - self.k)
            self._buf = combined[idx[-self.k:]]
            self._thr = int(self._buf.min())

    def top(self) -> list[int]:
        if self._heapified:
            return sorted(self._heap, reverse=True)
        return sorted(self._buf.tolist(), reverse=True)

    def threshold(self) -> int:
        return self._thr


# ---------------------------------------------------------------------------
#  Native (libstratum) backend.
# ---------------------------------------------------------------------------

class _NativeTopK:
    """Wraps Pipeline. Use when tail latency or multi-producer matters."""

    def __init__(self, k: int, *, shards: int = 4):
        from ._ffi import Pipeline, PipelineConfig
        self.k = k
        self._cfg = PipelineConfig(
            shards=shards,
            queue_size=1 << 16,
            expected_keys=10_000_000,
            local_k=max(k * 4, 256),
            global_k=k,
            topk_buffer=8192,
            merge_interval_ms=20,
        )
        self._pipe = Pipeline(self._cfg)
        self._needs_drain = True

    def add(self, v: int) -> None:
        v = int(v)
        # Spin until the SPSC accepts; in practice this rarely blocks because
        # the worker drains as we push.
        while not self._pipe.ingest(v % self._cfg.shards, v):
            pass
        self._needs_drain = True

    def add_many(self, arr) -> None:
        self._pipe.ingest_bulk(np.asarray(arr, dtype=np.uint64), shard_hint=-1)
        self._needs_drain = True

    def top(self) -> list[int]:
        if self._needs_drain:
            self._pipe.drain(timeout_ms=2000)
            self._needs_drain = False
        return self._pipe.global_topk()

    def threshold(self) -> int:
        t = self.top()
        return min(t) if t else 0

    def close(self):
        try: self._pipe.close()
        except Exception: pass


# ---------------------------------------------------------------------------
#  Public facade.
# ---------------------------------------------------------------------------

class TopK:
    """Streaming Top-K. Same API, two backends.

    Examples
    --------
    >>> from stratum import TopK
    >>> import numpy as np
    >>> tk = TopK(k=100)                          # backend="auto" → "python"
    >>> tk.add_many(np.random.default_rng(0).integers(0, 2**63, 1_000_000, dtype=np.uint64))
    >>> top = tk.top()                            # list[int], descending
    >>> len(top)
    100

    Switch to native when the tail matters:

    >>> tk = TopK(k=100, backend="native")        # requires libstratum
    """

    def __init__(self, k: int, *, backend: str = "auto", shards: int = 4):
        if k < 1:
            raise ValueError("k must be >= 1")
        if backend == "auto":
            backend = "python"
        self.backend = backend
        if backend == "python":
            self._impl: Union[_PyTopK, _NativeTopK] = _PyTopK(k)
        elif backend == "native":
            self._impl = _NativeTopK(k, shards=shards)
        else:
            raise ValueError(f"backend must be 'python', 'native', or 'auto'; got {backend!r}")
        self.k = k

    def add(self, v: int) -> None:
        """Add a single value. Streaming path."""
        self._impl.add(v)

    def add_many(self, arr) -> None:
        """Add a batch (numpy array or any iterable of uint64). Bulk path."""
        self._impl.add_many(arr)

    def top(self) -> list[int]:
        """Return the current Top-K, sorted descending."""
        return self._impl.top()

    def threshold(self) -> int:
        """Return the current K-th largest (the EVT 'membrane'). 0 until full."""
        return self._impl.threshold()

    def close(self) -> None:
        if isinstance(self._impl, _NativeTopK):
            self._impl.close()

    def __enter__(self): return self
    def __exit__(self, *a): self.close()


# ---------------------------------------------------------------------------
#  Filter facade — same dual-backend pattern.
# ---------------------------------------------------------------------------

class _PyFilter:
    def __init__(self, expected_keys: int):
        # Python set. ~50 bytes/key in CPython but conceptually simple.
        self._set: set[int] = set()
        self.expected_keys = expected_keys

    def add_many(self, keys) -> int:
        arr = np.ascontiguousarray(keys, dtype=np.uint64)
        self._set.update(arr.tolist())
        return 0  # unbuildable_blocks, by analogy

    def contains(self, key: int) -> bool:
        return int(key) in self._set

    @property
    def footprint_bytes(self) -> int:
        # Rough estimate — CPython int is ~28 bytes + set overhead.
        return len(self._set) * 50

    def bits_per_key(self, n_keys: int) -> float:
        return self.footprint_bytes * 8.0 / max(n_keys, 1)


class _NativeFilter:
    def __init__(self, expected_keys: int):
        from ._ffi import Filter
        self._f = Filter(expected_keys=expected_keys, shards=1)
        self.expected_keys = expected_keys

    def add_many(self, keys) -> int:
        return self._f.build_shard(0, keys)

    def contains(self, key: int) -> bool:
        return self._f.contains(0, int(key))

    @property
    def footprint_bytes(self) -> int:
        return self._f.footprint_bytes

    def bits_per_key(self, n_keys: int) -> float:
        return self._f.bits_per_key(n_keys)


class StreamFilter:
    """Approximate-set membership. Same API, two backends.

    Python backend uses a real `set` (no false positives, big memory).
    Native backend uses the Galois filter (~10 bits/key, ~0.78% FP, zero FN
    when build returns 0 unbuildable blocks).
    """

    def __init__(self, expected_keys: int, *, backend: str = "auto"):
        if backend == "auto":
            backend = "python"
        self.backend = backend
        if backend == "python":
            self._impl: Union[_PyFilter, _NativeFilter] = _PyFilter(expected_keys)
        elif backend == "native":
            self._impl = _NativeFilter(expected_keys)
        else:
            raise ValueError(f"backend must be 'python', 'native', or 'auto'; got {backend!r}")
        self.expected_keys = expected_keys

    def add_many(self, keys) -> int:
        """Bulk insert. Returns count of unbuildable blocks (native only).

        Python backend always returns 0.
        """
        return self._impl.add_many(keys)

    def contains(self, key: int) -> bool:
        return self._impl.contains(key)

    @property
    def footprint_bytes(self) -> int:
        return self._impl.footprint_bytes

    def bits_per_key(self, n_keys: int) -> float:
        return self._impl.bits_per_key(n_keys)
