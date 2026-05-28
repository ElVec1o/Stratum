# Deployment

## Build

```bash
./scripts/setup_venv.sh   # python deps
./scripts/build.sh        # CMake → libstratum.{dylib,so} + native tests
```

Outputs:
- `code/build/libstratum.{dylib,so}` — shared library for FFI consumers
- `code/build/test_basic` — C++ smoke test

## Linux production checklist

1. **Pin cores.** Use `taskset` or `pthread_setaffinity_np` to isolate each
   pipeline worker on a dedicated physical core. Reserve 1 sibling core per
   worker for the background Top-K thread.
2. **Huge pages.** Mount `hugetlbfs` and use `MAP_HUGETLB` for the arena.
   Reduces TLB pressure by 512×.
3. **CPU governor.** `cpupower frequency-set -g performance`.
4. **Interrupts.** Move NIC IRQs off worker cores (`/proc/irq/N/smp_affinity`).
5. **Kernel bypass** (optional, recommended at >1 Gpps): DPDK, AF_XDP, or
   Solarflare ef_vi.
6. **AVX-512 swap.** Replace the scalar parity loop in
   `galois_filter.hpp::check_block` with the `VPOPCNTDQ` intrinsic on
   Ice Lake+ silicon (Sapphire Rapids gives the best results). Roughly 3×
   filter throughput.

## macOS / Apple Silicon

The scalar parity loop is already optimal — the M-series silicon's per-cycle
XOR throughput beats any vectorized alternative for 8 words. No code change
needed.

## Multi-tenant filter loading

If a fleet of workers all need the same Galois filter, build it once and write
to a shared file (`save()`). Workers `from_file(path)` it read-only. The kernel
backs every process's mapping with the same physical pages — N workers, 1×
RAM.

## Observability

Each `AsyncTopK` exposes:

- `current_threshold()` — current EVT cutoff
- `snapshot()` — full local Top-K

The `GlobalMerger` exposes `generation()` (increments per merge pass) which
your monitoring should sample to verify forward progress.

Recommended dashboard signals:
- merge generations / sec (should track `merge_interval`)
- per-shard queue depth high-water mark
- threshold trajectory over time (drift indicates non-stationary stream)
