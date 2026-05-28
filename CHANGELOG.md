# Changelog

## 0.7.0 — initial public release

### Streaming primitives
- `TopK` — extreme-value Top-K with EVT membrane (0.26 ns / event measured).
- `HeavyHitters` — Misra-Gries frequency Top-K.
- `Cardinality` — HyperLogLog distinct-count (16 KB, ~0.81% std err at p=14).
- `Filter` — Galois bipartite filter, ~10 bits / key, branchless query.

### Architecture
- Lock-free SPSC ring buffers, shared-nothing per-shard workers.
- Async double-buffered Top-K with background nth_element pass.
- mmap-backed arena allocator with SSTable-style snapshot format.
- Optional AVX-512 `VPOPCNTDQ` filter path; ARM scalar default.

### Mergeable summaries
- Every primitive supports deterministic, associative merge — gives
  persistence (snapshot + merge on recovery, no WAL), distribution
  (cross-node combine without consensus), and time-window rollups.

### Bindings
- Python package with dual backend (pure-Python via numpy / native via FFI),
  unified API: `TopK`, `HeavyHitters`, `Cardinality`, `Filter`.
- Rust crate over the C ABI.
- C ABI (`libstratum.{dylib,so}`) for any FFI consumer.

### SQL bridge
- `stratum.sql.to_arrow(primitive)` → `pyarrow.Table`.
- `stratum.sql.register(conn, name, primitive)` → DuckDB virtual table.
- Demo covers JOINs, window aggregates via merged HLLs, head-to-head vs
  DuckDB-only.

### Single-binary HTTP dashboard
- `stratum_server` — hand-rolled HTTP/1.1 + SSE in ~400 lines.
- Endpoints: `/`, `/topk`, `/ingest`, `/stream`, `/metrics`, `/healthz`.
- Live browser dashboard with delta-encoded SSE updates (~30 bytes / tick
  steady-state).

### Measured (Apple M-series, single thread, scalar parity)
| Operation                | Latency  |
|--------------------------|----------|
| EVT membrane check       | 0.26 ns  |
| Galois filter contains() | 5.94 ns  |
| Filter build             | 4.1 M keys/s |
| HLL accuracy at p=14     | 0.03% over 1M keys |
| HLL merge accuracy       | 1.36% over 750k union |
| FP rate (Galois, measured)| 0.76% (predicted 0.78%) |
