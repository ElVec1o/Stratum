# API Reference

## C++ (header-only)

```cpp
#include "stratum/pipeline.hpp"

stratum::PipelineConfig cfg;
cfg.shards = 4;
cfg.local_k = 1024;
stratum::Pipeline p(cfg);

p.ingest(/*shard=*/0, /*value=*/0xdeadbeefULL);
auto top = p.global_topk();
```

### `PipelineConfig`

| Field              | Default     | Notes                                     |
|--------------------|-------------|-------------------------------------------|
| `shards`           | 4           | Independent cores                         |
| `queue_size`       | 16384       | Per-shard SPSC capacity (power of 2)      |
| `expected_keys`    | 1,000,000   | Sizes the Galois filter                   |
| `local_k`          | 1024        | Per-shard Top-K                           |
| `global_k`         | 1024        | Final merged Top-K                        |
| `topk_buffer`      | 4096        | Active/flush buffer size                  |
| `merge_interval`   | 50ms        | GlobalMerger cadence                      |

## C ABI (`stratum_c_api.cpp`)

```c
stratum_pipeline_t* stratum_pipeline_new(const stratum_config_t*);
void                stratum_pipeline_free(stratum_pipeline_t*);
int                 stratum_ingest(stratum_pipeline_t*, uint32_t shard, uint64_t v);
uint64_t            stratum_ingest_bulk(stratum_pipeline_t*, const uint64_t*, uint64_t n, int32_t shard_hint);
uint64_t            stratum_global_topk(stratum_pipeline_t*, uint64_t* out, uint64_t cap);
uint64_t            stratum_merge_generation(stratum_pipeline_t*);
uint64_t            stratum_shards(stratum_pipeline_t*);
const char*         stratum_version(void);
```

`shard_hint = -1` in `ingest_bulk` partitions by `value % shards`.

## Python

```python
from stratum import Pipeline, PipelineConfig
import numpy as np

cfg = PipelineConfig(shards=4, local_k=1024, merge_interval_ms=50)
with Pipeline(cfg) as p:
    data = np.random.randint(0, 2**63, size=1_000_000, dtype=np.uint64)
    accepted = p.ingest_bulk(data, shard_hint=-1)
    top = p.global_topk()
```

The `Pipeline` is a context manager. `ingest_bulk` accepts numpy uint64 arrays
(zero-copy via `ctypes.data_as`) or any Python sequence (copied through a
ctypes array).

## Standalone filter

```cpp
// Build
auto f = stratum::ShardedGaloisFilter::in_memory(/*expected_keys=*/1'000'000,
                                                  /*shards=*/4);
auto stats = f.build_shard(/*shard=*/0, keys_ptr, n);
assert(stats.ok);            // unbuildable_blocks == 0

// Query
bool present = f.contains(0, key);

// Persist + zero-copy reload in another process
f.save("filter.sst");
auto g = stratum::ShardedGaloisFilter::from_file("filter.sst");
```

The on-disk file format uses an `STRT` magic + version byte for forward compat.

## Rust

```rust
use stratum::{Pipeline, PipelineConfig, Filter};

let p = Pipeline::new(PipelineConfig::default()).unwrap();
p.ingest_bulk(&[1, 2, 3], -1);
let top = p.global_topk();

let f = Filter::new(1_000_000, 1).unwrap();
f.build_shard(0, &keys);
f.save("filter.sst")?;
```

Set `STRATUM_LIB_DIR` to point at the directory containing `libstratum.{dylib,so}`,
or rely on the default (`../../code/build` from the crate root).
