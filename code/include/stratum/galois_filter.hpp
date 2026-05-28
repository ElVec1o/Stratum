// stratum/galois_filter.hpp — sharded Galois (GF(2)) bipartite filter.
//
// Layout (Structure of Arrays):
//   P_flat: array of `blocks` payload rows, each row is 8 × uint64_t (64 bytes).
//   seeds:  array of `blocks` × uint8_t.
//   Per block: 65 bytes; ~60 keys/block at load → 8.67 bits/key.
#pragma once
#include "common.hpp"
#include "arena.hpp"
#include "gf2_solve.hpp"
#include <cstring>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>
#include <algorithm>

#if defined(__AVX512VPOPCNTDQ__) && defined(__AVX512F__)
#  include <immintrin.h>
#  define STRATUM_HAVE_AVX512_VPOPCNT 1
#else
#  define STRATUM_HAVE_AVX512_VPOPCNT 0
#endif

namespace stratum {

struct FilterFileHeader {
    char     magic[4];          // "STRT"
    uint32_t version;           // monotonic; bump on layout change
    uint64_t blocks_per_shard;
    uint64_t shards;
    uint64_t total_keys;        // informational
    uint64_t flags;             // bit 0: AVX-512-built (informational)
    uint64_t reserved[3];
};
static_assert(sizeof(FilterFileHeader) == 64, "header must be one cache line");

struct BuildStats {
    bool   ok = false;
    std::size_t blocks_processed = 0;
    std::size_t reseed_attempts = 0;
    std::size_t unbuildable_blocks = 0;
};

class ShardedGaloisFilter {
public:
    static constexpr uint32_t FILE_VERSION = 1;

    // load_factor = expected keys per block. The per-block cap is 60 (the GF(2)
    // system has 64 unknowns; 60 leaves headroom for solvability). Two-choice
    // assignment lifts the max-load tail above the mean, so default to 50.
    //
    // Bits/key:
    //   load=60  →  8.67  (matches v0.1 asymptotic claim; needs reseed budget)
    //   load=50  → 10.40  (reliable bulk build; default)
    //   load=40  → 13.00  (very safe; use for adversarial inputs)
    static ShardedGaloisFilter in_memory(std::size_t expected_keys,
                                         std::size_t shards,
                                         std::size_t load_factor = 50) {
        if (load_factor == 0 || load_factor > 60) load_factor = 50;
        const std::size_t blocks_per_shard =
            (expected_keys / load_factor) / shards + 1;
        return make_anonymous(blocks_per_shard, shards);
    }

    static ShardedGaloisFilter from_file(const std::string& path, bool writable = false) {
        auto arena = std::make_shared<MmapArena>(MmapArena::from_file(path, writable));
        if (arena->size() < sizeof(FilterFileHeader))
            throw std::runtime_error("filter file too small");
        const auto* hdr = static_cast<const FilterFileHeader*>(arena->data());
        if (std::memcmp(hdr->magic, "STRT", 4) != 0)
            throw std::runtime_error("filter file: bad magic");
        if (hdr->version != FILE_VERSION)
            throw std::runtime_error("filter file: unsupported version");
        const std::size_t bps = hdr->blocks_per_shard;
        const std::size_t shards = hdr->shards;
        const std::size_t payload_bytes = bps * shards * 8 * sizeof(uint64_t);
        return ShardedGaloisFilter(std::move(arena), bps, shards, payload_bytes,
                                   /*header_offset=*/sizeof(FilterFileHeader));
    }

    void save(const std::string& path) const {
        const std::size_t total_blocks = blocks_per_shard_ * shards_;
        const std::size_t payload_bytes = total_blocks * 8 * sizeof(uint64_t);
        const std::size_t seed_bytes = total_blocks;
        const std::size_t hdr_sz = sizeof(FilterFileHeader);
        auto out = MmapArena::create_file(path, hdr_sz + payload_bytes + seed_bytes);
        auto* hdr = static_cast<FilterFileHeader*>(out.data());
        std::memset(hdr, 0, sizeof(*hdr));
        std::memcpy(hdr->magic, "STRT", 4);
        hdr->version = FILE_VERSION;
        hdr->blocks_per_shard = blocks_per_shard_;
        hdr->shards = shards_;
        hdr->total_keys = total_keys_;
        hdr->flags = STRATUM_HAVE_AVX512_VPOPCNT ? 1 : 0;
        std::memcpy(static_cast<char*>(out.data()) + hdr_sz, P_, payload_bytes);
        std::memcpy(static_cast<char*>(out.data()) + hdr_sz + payload_bytes,
                    seeds_, seed_bytes);
        out.sync();
    }

    inline __attribute__((always_inline))
    bool contains(uint32_t shard_id, uint64_t key) const noexcept {
        const std::size_t offset = static_cast<std::size_t>(shard_id) * blocks_per_shard_;
        const uint32_t h1 = static_cast<uint32_t>(offset + (fast_hash(key, 0) % blocks_per_shard_));
        const uint32_t h2 = static_cast<uint32_t>(offset + (fast_hash(key, 1) % blocks_per_shard_));
        return check_block(h1, key) || check_block(h2, key);
    }

    // Bulk builder. Two-choice load balancing → per-block GF(2) solve.
    // Returns success + diagnostics. On failure, the filter is left in an
    // unspecified state for the affected shard; rebuild with more blocks.
    BuildStats build_shard(uint32_t shard_id, const uint64_t* keys, std::size_t n,
                           int max_seeds = 256) {
        BuildStats st;
        const std::size_t bps = blocks_per_shard_;
        const std::size_t shard_offset = static_cast<std::size_t>(shard_id) * bps;

        // 1) Two-choice assignment.
        std::vector<std::vector<uint64_t>> block_keys(bps);
        std::vector<std::size_t> load(bps, 0);
        for (std::size_t i = 0; i < n; ++i) {
            const uint64_t k = keys[i];
            const std::size_t a = fast_hash(k, 0) % bps;
            const std::size_t b = fast_hash(k, 1) % bps;
            const std::size_t chosen = (load[a] <= load[b]) ? a : b;
            block_keys[chosen].push_back(k);
            load[chosen]++;
        }

        // 2) Per-block GF(2) build with seed retry.
        std::vector<uint64_t> V;
        std::vector<uint8_t>  F;
        for (std::size_t b = 0; b < bps; ++b) {
            const auto& bk = block_keys[b];
            const std::size_t m = bk.size();
            uint64_t* P = &P_[(shard_offset + b) * 8];
            std::memset(P, 0, 8 * sizeof(uint64_t));
            if (m == 0) { seeds_[shard_offset + b] = 0; ++st.blocks_processed; continue; }
            if (m > 60) { ++st.unbuildable_blocks; ++st.blocks_processed; continue; }

            V.resize(m);
            F.resize(m);
            bool placed = false;
            for (int s = 0; s < max_seeds; ++s) {
                const uint8_t seed = static_cast<uint8_t>(s);
                for (std::size_t i = 0; i < m; ++i) {
                    const uint64_t h = fast_hash(bk[i], seed);
                    V[i] = fast_hash(h, 1);
                    F[i] = static_cast<uint8_t>(fast_hash(h, 2) & 0xFF);
                }
                uint64_t p[8];
                if (solve_gf2_8way(V.data(), F.data(), m, p)) {
                    seeds_[shard_offset + b] = seed;
                    for (int j = 0; j < 8; ++j) P[j] = p[j];
                    placed = true;
                    break;
                }
                ++st.reseed_attempts;
            }
            if (!placed) ++st.unbuildable_blocks;
            ++st.blocks_processed;
        }
        total_keys_ += n;
        st.ok = (st.unbuildable_blocks == 0);
        return st;
    }

    std::size_t blocks_per_shard() const noexcept { return blocks_per_shard_; }
    std::size_t shards() const noexcept { return shards_; }
    std::size_t total_keys() const noexcept { return total_keys_; }
    std::size_t footprint_bytes() const noexcept {
        return blocks_per_shard_ * shards_ * 65;
    }

private:
    static ShardedGaloisFilter make_anonymous(std::size_t bps, std::size_t shards) {
        const std::size_t total_blocks = bps * shards;
        const std::size_t payload_bytes = total_blocks * 8 * sizeof(uint64_t);
        const std::size_t seed_bytes = total_blocks * sizeof(uint8_t);
        auto arena = std::make_shared<MmapArena>(
            MmapArena::anonymous(payload_bytes + seed_bytes));
        return ShardedGaloisFilter(std::move(arena), bps, shards, payload_bytes);
    }

    ShardedGaloisFilter(std::shared_ptr<MmapArena> arena,
                        std::size_t bps, std::size_t shards,
                        std::size_t payload_bytes,
                        std::size_t header_offset = 0)
        : arena_(std::move(arena)),
          blocks_per_shard_(bps),
          shards_(shards) {
        char* base = static_cast<char*>(arena_->data()) + header_offset;
        P_ = reinterpret_cast<uint64_t*>(base);
        seeds_ = reinterpret_cast<uint8_t*>(base + payload_bytes);
    }

#if STRATUM_HAVE_AVX512_VPOPCNT
    inline __attribute__((always_inline))
    bool check_block(uint32_t b, uint64_t key) const noexcept {
        const uint8_t seed = seeds_[b];
        const uint64_t h = fast_hash(key, seed);
        const uint64_t v = fast_hash(h, 1);
        const uint8_t expected_f = static_cast<uint8_t>(fast_hash(h, 2) & 0xFF);

        const __m512i P_vec = _mm512_loadu_si512(
            reinterpret_cast<const void*>(&P_[static_cast<std::size_t>(b) * 8]));
        const __m512i v_vec = _mm512_set1_epi64(static_cast<long long>(v));
        const __m512i masked = _mm512_and_si512(v_vec, P_vec);
        const __m512i pc = _mm512_popcnt_epi64(masked);
        // bit j of `parities` = popcount(masked[j]) & 1.
        const __mmask8 parities = _mm512_test_epi64_mask(
            pc, _mm512_set1_epi64(1));
        return static_cast<uint8_t>(parities) == expected_f;
    }
#else
    inline __attribute__((always_inline))
    bool check_block(uint32_t b, uint64_t key) const noexcept {
        const uint8_t seed = seeds_[b];
        const uint64_t h = fast_hash(key, seed);
        const uint64_t v = fast_hash(h, 1);
        const uint8_t expected_f = static_cast<uint8_t>(fast_hash(h, 2) & 0xFF);
        uint8_t actual_f = 0;
        const uint64_t* P = &P_[static_cast<std::size_t>(b) * 8];
        for (int j = 0; j < 8; ++j) {
            actual_f |= static_cast<uint8_t>(__builtin_parityll(v & P[j]) << j);
        }
        return actual_f == expected_f;
    }
#endif

    std::shared_ptr<MmapArena> arena_;
    std::size_t blocks_per_shard_;
    std::size_t shards_;
    std::size_t total_keys_ = 0;
    uint64_t* P_;
    uint8_t*  seeds_;
};

} // namespace stratum
