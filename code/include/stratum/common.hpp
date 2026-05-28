// stratum/common.hpp — shared constants and the hash primitive.
#pragma once
#include <cstdint>
#include <cstddef>

namespace stratum {

constexpr std::size_t CACHE_LINE = 64;

// SplitMix64-style finalizer with seed injection. Used everywhere a hash is needed.
inline uint64_t fast_hash(uint64_t x, uint64_t seed) noexcept {
    x ^= seed;
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ULL;
    x ^= x >> 33;
    return x;
}

} // namespace stratum
