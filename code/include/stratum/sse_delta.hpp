// stratum/sse_delta.hpp — compute Top-K deltas between two snapshots.
//
// SSE clients only care about *changes* to the Top-K, not the full set on
// every tick. We diff the previous snapshot against the new one and emit:
//   - `entered`: items in new \ old
//   - `exited`:  items in old \ new
// The full set is sent only once at connection time as the "hello" event.
//
// Cost: O(K log K) for the sort, O(K) for the two-pointer merge. K is small
// (typically ≤ 1024), so this runs in microseconds on the housekeeping thread.
#pragma once
#include <cstdint>
#include <vector>
#include <algorithm>

namespace stratum {

struct TopKDelta {
    std::vector<uint64_t> entered;
    std::vector<uint64_t> exited;
};

inline TopKDelta diff_topk(const std::vector<uint64_t>& prev_sorted,
                           const std::vector<uint64_t>& next_sorted) {
    // Inputs assumed sorted ascending. Two-pointer set difference.
    TopKDelta d;
    std::size_t i = 0, j = 0;
    while (i < prev_sorted.size() && j < next_sorted.size()) {
        if (prev_sorted[i] < next_sorted[j]) { d.exited.push_back(prev_sorted[i++]); }
        else if (prev_sorted[i] > next_sorted[j]) { d.entered.push_back(next_sorted[j++]); }
        else { ++i; ++j; }
    }
    while (i < prev_sorted.size()) d.exited.push_back(prev_sorted[i++]);
    while (j < next_sorted.size()) d.entered.push_back(next_sorted[j++]);
    return d;
}

inline std::vector<uint64_t> sorted_copy(const std::vector<uint64_t>& v) {
    std::vector<uint64_t> r = v;
    std::sort(r.begin(), r.end());
    return r;
}

} // namespace stratum
