# Architecture

```
                  ┌────────────────────────────────────────────┐
                  │              Producers (NIC, App)          │
                  └─────────────────┬──────────────────────────┘
                                    │
                ┌───────────────────┴───────────────────┐
                │     Sharded by key % N (or affinity)   │
                └───┬──────────┬──────────┬──────────┬──┘
                    ▼          ▼          ▼          ▼
            ┌───────────┐┌───────────┐┌───────────┐┌───────────┐
            │  SPSC 0   ││  SPSC 1   ││  SPSC 2   ││  SPSC 3   │
            └─────┬─────┘└─────┬─────┘└─────┬─────┘└─────┬─────┘
                  ▼            ▼            ▼            ▼
           ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐
           │ Worker 0 │ │ Worker 1 │ │ Worker 2 │ │ Worker 3 │
           │          │ │          │ │          │ │          │
           │ Membrane │ │ Membrane │ │ Membrane │ │ Membrane │
           │   │ 99.9%│ │   │      │ │   │      │ │   │      │
           │   ▼      │ │   ▼      │ │   ▼      │ │   ▼      │
           │ Galois F │ │ Galois F │ │ Galois F │ │ Galois F │
           │   │      │ │   │      │ │   │      │ │   │      │
           │   ▼      │ │   ▼      │ │   ▼      │ │   ▼      │
           │ AsyncTopK│ │ AsyncTopK│ │ AsyncTopK│ │ AsyncTopK│
           └────┬─────┘ └────┬─────┘ └────┬─────┘ └────┬─────┘
                │            │            │            │
                └────────────┴─────┬──────┴────────────┘
                                   ▼
                          ┌─────────────────┐
                          │  GlobalMerger   │
                          │  (every 50ms)   │
                          └────────┬────────┘
                                   ▼
                            Consumer snapshot
                          (REST / IPC / shm)
```

## Threading model

| Thread                   | Role                                          | Pinned to        |
|--------------------------|-----------------------------------------------|------------------|
| Producer N               | Push to SPSC N                                | NIC RX queue N   |
| Worker N                 | Pop SPSC N → membrane → filter → topk         | Core N           |
| Topk BG N                | nth_element when buffer fills                 | Companion core   |
| GlobalMerger             | Periodic merge across N cores                 | Housekeeping     |

Workers never touch each other's state. Each worker's `AsyncTopK` is read by
the `GlobalMerger` via the snapshot mutex — but that read is rare (default
20 Hz), uncontended, and never blocks the hot loop because the topk's
internal mutex is only acquired around buffer swaps.

## Memory layout

- **SPSC**: head and tail on separate cache lines. Buffer storage on a third.
- **AsyncTopK**: threshold on its own cache line. Active/flush buffers are
  paired vectors swapped by pointer.
- **Galois filter**: SoA. Payload words and seeds in separate arrays so a
  query touches one 64-byte payload line + (if hot) the seeds line.
- **v0.2 Arena**: file-backed mmap lets the filter share physical pages
  across processes (e.g. one mmap'd index, many query workers).
