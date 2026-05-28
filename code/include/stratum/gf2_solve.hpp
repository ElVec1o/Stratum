// stratum/gf2_solve.hpp — Gaussian elimination over GF(2), 64 unknowns.
//
// Solves V · p_j = f_j for all 8 j simultaneously. Each V row is a uint64_t
// (the v_i fingerprint), each f row is a uint8_t holding 8 RHS bits.
// Elimination XORs both halves in lock-step, so we pay a single pivot pass
// instead of 8 independent solves.
//
// Returns false iff the augmented system is inconsistent (caller should reseed).
#pragma once
#include <cstdint>
#include <cstddef>
#include <utility>

namespace stratum {

inline bool solve_gf2_8way(uint64_t* V, uint8_t* f, std::size_t m,
                           uint64_t p_out[8]) noexcept {
    int pivot_of_col[64];
    for (int i = 0; i < 64; ++i) pivot_of_col[i] = -1;

    std::size_t pr = 0;
    for (int col = 0; col < 64 && pr < m; ++col) {
        std::size_t k = pr;
        while (k < m && !(V[k] & (1ULL << col))) ++k;
        if (k == m) continue;  // free column — no pivot here
        std::swap(V[pr], V[k]);
        std::swap(f[pr], f[k]);
        // Eliminate this column from every other row (full RREF).
        for (std::size_t r = 0; r < m; ++r) {
            if (r != pr && (V[r] & (1ULL << col))) {
                V[r] ^= V[pr];
                f[r] ^= f[pr];
            }
        }
        pivot_of_col[col] = static_cast<int>(pr);
        ++pr;
    }
    // Consistency: any row reduced to all-zero V must have all-zero f.
    for (std::size_t r = pr; r < m; ++r) if (f[r] != 0) return false;

    for (int j = 0; j < 8; ++j) p_out[j] = 0;
    // Back-substitute. Free columns implicitly take value 0; pivot columns
    // take the RHS bit of their pivot row (since RREF cleared everything else).
    for (int col = 0; col < 64; ++col) {
        if (pivot_of_col[col] >= 0) {
            const uint8_t bits = f[pivot_of_col[col]];
            for (int j = 0; j < 8; ++j)
                if (bits & (1u << j)) p_out[j] |= (1ULL << col);
        }
    }
    return true;
}

} // namespace stratum
