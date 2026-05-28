// stratum_c_api.cpp — C ABI exposed to Python (ctypes) and Rust (FFI).
//
// Standalone Filter handle: build / save /
// load / query — independent of the streaming pipeline.
#include "stratum/pipeline.hpp"
#include "stratum/galois_filter.hpp"
#include "stratum/misra_gries.hpp"
#include "stratum/hll.hpp"
#include <cstdint>
#include <cstring>
#include <new>
#include <memory>

using namespace stratum;

extern "C" {

// ====================================================================
//  Pipeline
// ====================================================================

struct stratum_pipeline_t;

struct stratum_config_t {
    uint64_t shards;
    uint64_t queue_size;
    uint64_t expected_keys;
    uint64_t local_k;
    uint64_t global_k;
    uint64_t topk_buffer;
    uint64_t merge_interval_ms;
};

stratum_pipeline_t* stratum_pipeline_new(const stratum_config_t* cfg) {
    PipelineConfig c;
    c.shards = cfg->shards;
    c.queue_size = cfg->queue_size;
    c.expected_keys = cfg->expected_keys;
    c.local_k = cfg->local_k;
    c.global_k = cfg->global_k;
    c.topk_buffer = cfg->topk_buffer;
    c.merge_interval = std::chrono::milliseconds(cfg->merge_interval_ms);
    try {
        return reinterpret_cast<stratum_pipeline_t*>(new Pipeline(c));
    } catch (...) {
        return nullptr;
    }
}

void stratum_pipeline_free(stratum_pipeline_t* p) {
    delete reinterpret_cast<Pipeline*>(p);
}

int stratum_ingest(stratum_pipeline_t* p, uint32_t shard, uint64_t value) {
    return reinterpret_cast<Pipeline*>(p)->ingest(shard, value) ? 1 : 0;
}

uint64_t stratum_ingest_bulk(stratum_pipeline_t* p, const uint64_t* values,
                             uint64_t n, int32_t shard_hint) {
    auto* pipe = reinterpret_cast<Pipeline*>(p);
    const uint32_t S = static_cast<uint32_t>(pipe->shards());
    uint64_t ok = 0;
    if (shard_hint >= 0) {
        const uint32_t sh = static_cast<uint32_t>(shard_hint);
        for (uint64_t i = 0; i < n; ++i)
            ok += pipe->ingest(sh, values[i]) ? 1 : 0;
    } else {
        for (uint64_t i = 0; i < n; ++i)
            ok += pipe->ingest(static_cast<uint32_t>(values[i] % S), values[i]) ? 1 : 0;
    }
    return ok;
}

uint64_t stratum_global_topk(stratum_pipeline_t* p, uint64_t* out, uint64_t capacity) {
    auto snap = reinterpret_cast<Pipeline*>(p)->global_topk();
    const uint64_t n = snap.size() < capacity ? snap.size() : capacity;
    std::memcpy(out, snap.data(), n * sizeof(uint64_t));
    return n;
}

void stratum_drain(stratum_pipeline_t* p, uint64_t timeout_ms) {
    reinterpret_cast<Pipeline*>(p)->drain(std::chrono::milliseconds(timeout_ms));
}

uint64_t stratum_merge_generation(stratum_pipeline_t* p) {
    return reinterpret_cast<Pipeline*>(p)->merge_generation();
}

uint64_t stratum_shards(stratum_pipeline_t* p) {
    return reinterpret_cast<Pipeline*>(p)->shards();
}

// ====================================================================
//  Standalone Galois filter
// ====================================================================

struct stratum_filter_t;

stratum_filter_t* stratum_filter_new(uint64_t expected_keys, uint64_t shards) {
    try {
        auto* f = new ShardedGaloisFilter(
            ShardedGaloisFilter::in_memory(expected_keys, shards));
        return reinterpret_cast<stratum_filter_t*>(f);
    } catch (...) { return nullptr; }
}

stratum_filter_t* stratum_filter_load(const char* path) {
    try {
        auto* f = new ShardedGaloisFilter(
            ShardedGaloisFilter::from_file(path, /*writable=*/false));
        return reinterpret_cast<stratum_filter_t*>(f);
    } catch (...) { return nullptr; }
}

void stratum_filter_free(stratum_filter_t* f) {
    delete reinterpret_cast<ShardedGaloisFilter*>(f);
}

// Returns 0 on success, nonzero = number of unbuildable blocks.
uint64_t stratum_filter_build_shard(stratum_filter_t* f, uint32_t shard,
                                    const uint64_t* keys, uint64_t n) {
    auto stats = reinterpret_cast<ShardedGaloisFilter*>(f)->build_shard(shard, keys, n);
    return stats.unbuildable_blocks;
}

int stratum_filter_contains(stratum_filter_t* f, uint32_t shard, uint64_t key) {
    return reinterpret_cast<ShardedGaloisFilter*>(f)->contains(shard, key) ? 1 : 0;
}

int stratum_filter_save(stratum_filter_t* f, const char* path) {
    try {
        reinterpret_cast<ShardedGaloisFilter*>(f)->save(path);
        return 0;
    } catch (...) { return -1; }
}

uint64_t stratum_filter_shards(stratum_filter_t* f) {
    return reinterpret_cast<ShardedGaloisFilter*>(f)->shards();
}
uint64_t stratum_filter_blocks_per_shard(stratum_filter_t* f) {
    return reinterpret_cast<ShardedGaloisFilter*>(f)->blocks_per_shard();
}
uint64_t stratum_filter_footprint_bytes(stratum_filter_t* f) {
    return reinterpret_cast<ShardedGaloisFilter*>(f)->footprint_bytes();
}

// ====================================================================
//  Build-info
// ====================================================================

// ====================================================================
//  Misra-Gries heavy hitters
// ====================================================================

struct stratum_hh_t;

stratum_hh_t* stratum_hh_new(uint64_t k) {
    try { return reinterpret_cast<stratum_hh_t*>(new MisraGries(k)); }
    catch (...) { return nullptr; }
}

void stratum_hh_free(stratum_hh_t* h) { delete reinterpret_cast<MisraGries*>(h); }

void stratum_hh_add(stratum_hh_t* h, uint64_t key) {
    reinterpret_cast<MisraGries*>(h)->add(key);
}

void stratum_hh_add_bulk(stratum_hh_t* h, const uint64_t* keys, uint64_t n) {
    auto* mg = reinterpret_cast<MisraGries*>(h);
    for (uint64_t i = 0; i < n; ++i) mg->add(keys[i]);
}

// Writes up to `capacity` (key, count) pairs into out (interleaved).
// Returns number of pairs written.
uint64_t stratum_hh_top(stratum_hh_t* h, uint64_t n, uint64_t* out_keys,
                       uint64_t* out_counts, uint64_t capacity) {
    auto top = reinterpret_cast<MisraGries*>(h)->top(n);
    const uint64_t cnt = std::min<uint64_t>(top.size(), capacity);
    for (uint64_t i = 0; i < cnt; ++i) {
        out_keys[i] = top[i].first;
        out_counts[i] = top[i].second;
    }
    return cnt;
}

uint64_t stratum_hh_k(stratum_hh_t* h) {
    return reinterpret_cast<MisraGries*>(h)->k();
}
uint64_t stratum_hh_live(stratum_hh_t* h) {
    return reinterpret_cast<MisraGries*>(h)->live();
}
uint64_t stratum_hh_total(stratum_hh_t* h) {
    return reinterpret_cast<MisraGries*>(h)->total_events();
}

int stratum_hh_save(stratum_hh_t* h, const char* path) {
    try { reinterpret_cast<MisraGries*>(h)->save(path); return 0; }
    catch (...) { return -1; }
}

stratum_hh_t* stratum_hh_load(const char* path) {
    try {
        return reinterpret_cast<stratum_hh_t*>(
            new MisraGries(MisraGries::load(path)));
    } catch (...) { return nullptr; }
}

// Mergeable summary: returns a new handle holding merge(a, b).
stratum_hh_t* stratum_hh_merge(stratum_hh_t* a, stratum_hh_t* b) {
    try {
        return reinterpret_cast<stratum_hh_t*>(new MisraGries(
            MisraGries::merge(*reinterpret_cast<MisraGries*>(a),
                              *reinterpret_cast<MisraGries*>(b))));
    } catch (...) { return nullptr; }
}

// ====================================================================
//  HyperLogLog — mergeable cardinality estimator
// ====================================================================

struct stratum_hll_t;

stratum_hll_t* stratum_hll_new(uint8_t precision) {
    try { return reinterpret_cast<stratum_hll_t*>(new HyperLogLog(precision)); }
    catch (...) { return nullptr; }
}

void stratum_hll_free(stratum_hll_t* h) {
    delete reinterpret_cast<HyperLogLog*>(h);
}

void stratum_hll_add(stratum_hll_t* h, uint64_t key) {
    reinterpret_cast<HyperLogLog*>(h)->add(key);
}

void stratum_hll_add_bulk(stratum_hll_t* h, const uint64_t* keys, uint64_t n) {
    auto* hll = reinterpret_cast<HyperLogLog*>(h);
    for (uint64_t i = 0; i < n; ++i) hll->add(keys[i]);
}

double stratum_hll_cardinality(stratum_hll_t* h) {
    return reinterpret_cast<HyperLogLog*>(h)->cardinality();
}

uint64_t stratum_hll_registers(stratum_hll_t* h) {
    return reinterpret_cast<HyperLogLog*>(h)->registers();
}

uint8_t stratum_hll_precision(stratum_hll_t* h) {
    return reinterpret_cast<HyperLogLog*>(h)->precision();
}

// Copy the m registers (uint8 each) into `out`.
void stratum_hll_dump(stratum_hll_t* h, uint8_t* out) {
    const auto& r = reinterpret_cast<HyperLogLog*>(h)->registers_ref();
    std::memcpy(out, r.data(), r.size());
}

int stratum_hll_save(stratum_hll_t* h, const char* path) {
    try { reinterpret_cast<HyperLogLog*>(h)->save(path); return 0; }
    catch (...) { return -1; }
}

stratum_hll_t* stratum_hll_load(const char* path) {
    try {
        return reinterpret_cast<stratum_hll_t*>(
            new HyperLogLog(HyperLogLog::load(path)));
    } catch (...) { return nullptr; }
}

stratum_hll_t* stratum_hll_merge(stratum_hll_t* a, stratum_hll_t* b) {
    try {
        return reinterpret_cast<stratum_hll_t*>(new HyperLogLog(
            HyperLogLog::merge(*reinterpret_cast<HyperLogLog*>(a),
                               *reinterpret_cast<HyperLogLog*>(b))));
    } catch (...) { return nullptr; }
}

const char* stratum_version() { return "0.7.0"; }

// Bit 0: AVX-512 VPOPCNTDQ filter path compiled in.
uint64_t stratum_build_flags() {
#if STRATUM_HAVE_AVX512_VPOPCNT
    return 1;
#else
    return 0;
#endif
}

} // extern "C"
