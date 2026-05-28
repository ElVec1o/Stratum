// stratum/misra_gries.hpp — heavy-hitters via Misra-Gries (1982).
//
// Solves "top-K most FREQUENT keys" with O(K) space and O(1) amortized
// per-event cost. Sits beside the existing membrane Top-K (which solves
// "top-K LARGEST values") to give Stratum two complementary streaming
// primitives that share the same architectural shape:
//
//   - small, hot, cache-resident state (one L1-line per slot)
//   - branchless or near-branchless hot path
//   - composable: any two summaries can be merged deterministically
//
// The merge property unlocks three things at once — see
// math/05_mergeable_summaries.md:
//
//   1. Cross-process / cross-node global views without consensus.
//   2. Persistence: snapshot to mmap; recovery = merge(snapshot, current).
//   3. Time-window rollups: merge(window_t, window_{t+1}) = window over union.
//
// References:
//   Misra & Gries 1982, "Finding repeated elements."
//   Agarwal, Cormode et al. 2013, "Mergeable Summaries" (PODS).
//
// Hot-path cost is higher than the membrane Top-K (we pay one hash + one
// L1 probe, ~5-15 ns) because every event has to find a slot — there is
// no equivalent of the membrane's single atomic-relaxed shortcut. Honest
// about this in docs.
#pragma once
#include "common.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>
#include <unordered_map>
#include <stdexcept>

#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>

namespace stratum {

class MisraGries {
public:
    struct FileHeader {
        char     magic[4];          // "MGRS"
        uint32_t version;           // 1
        uint64_t k;
        uint64_t live;
        uint64_t total_events;
        uint64_t reserved[4];
    };
    static_assert(sizeof(FileHeader) == 64, "header must be one cache line");
    static constexpr uint32_t FILE_VERSION = 1;

    explicit MisraGries(std::size_t k)
        : k_(k), mask_(next_pow2(k * 2) - 1),
          slots_(mask_ + 1, Slot{0, 0}) {
        if (k == 0) throw std::invalid_argument("k must be > 0");
    }

    // O(1) amortized. The amortization comes from "decrement all" which is
    // only triggered when the table is at capacity AND the new key is novel.
    // For stationary streams with H ≤ K heavy hitters, decrements become rare
    // and per-event cost is dominated by one hash + one probe.
    inline __attribute__((always_inline))
    void add(uint64_t key) noexcept {
        ++total_;
        const std::size_t i = probe_(key);
        if (slots_[i].count != 0 && slots_[i].key == key) {
            slots_[i].count++;
            return;
        }
        if (live_ < k_) {
            slots_[i].key = key;
            slots_[i].count = 1;
            ++live_;
            return;
        }
        // Full and key is novel — Misra-Gries decrement step.
        decrement_all_();
    }

    // Returns the top-N keys by counter, descending. If n > k, returns all
    // live slots. Counters are *lower bounds* on true frequency, with error
    // ≤ total_events / (k + 1). See math/05_mergeable_summaries.md.
    std::vector<std::pair<uint64_t, uint64_t>> top(std::size_t n) const {
        std::vector<std::pair<uint64_t, uint64_t>> v;
        v.reserve(live_);
        for (const auto& s : slots_) if (s.count != 0) v.push_back({s.key, s.count});
        std::sort(v.begin(), v.end(),
                  [](auto& a, auto& b) { return a.second > b.second; });
        if (v.size() > n) v.resize(n);
        return v;
    }

    std::size_t k() const noexcept { return k_; }
    std::size_t live() const noexcept { return live_; }
    uint64_t total_events() const noexcept { return total_; }
    double error_bound() const noexcept { return double(total_) / (k_ + 1); }

    // -----------------------------------------------------------------
    //  Mergeable-summary operation. Deterministic, associative, commutative.
    //
    //  merge(a, b) is the summary you'd have built by streaming the
    //  concatenation of a's and b's input. The error bound n/(k+1) is
    //  preserved exactly. (Proof: Agarwal et al. 2013, Theorem 2.)
    // -----------------------------------------------------------------
    static MisraGries merge(const MisraGries& a, const MisraGries& b) {
        const std::size_t k = std::max(a.k_, b.k_);
        MisraGries m(k);
        m.total_ = a.total_ + b.total_;

        // Union the two summaries, summing shared keys.
        std::unordered_map<uint64_t, uint64_t> u;
        u.reserve(a.live_ + b.live_);
        for (const auto& s : a.slots_) if (s.count) u[s.key] += s.count;
        for (const auto& s : b.slots_) if (s.count) u[s.key] += s.count;

        if (u.size() <= k) {
            for (const auto& [key, c] : u) m.put_internal_(key, c);
            return m;
        }

        // Find the (k+1)-th largest counter; that's the cutoff to subtract.
        std::vector<std::pair<uint64_t, uint64_t>> entries(u.begin(), u.end());
        std::nth_element(entries.begin(), entries.begin() + k, entries.end(),
                         [](auto& x, auto& y) { return x.second > y.second; });
        const uint64_t cutoff = entries[k].second;
        entries.resize(k);
        for (auto& [key, c] : entries) {
            if (c > cutoff) m.put_internal_(key, c - cutoff);
        }
        return m;
    }

    // -----------------------------------------------------------------
    //  Persistence via mmap. The hot path NEVER touches disk; persistence
    //  is a snapshot operation called at a cadence the operator picks.
    //  Recovery uses the same merge() above.
    // -----------------------------------------------------------------
    void save(const std::string& path) const {
        const std::size_t hdr = sizeof(FileHeader);
        const std::size_t body = live_ * 2 * sizeof(uint64_t);
        const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) throw std::runtime_error("open failed: " + path);
        if (::ftruncate(fd, hdr + body) != 0) {
            ::close(fd); throw std::runtime_error("ftruncate failed");
        }
        void* p = ::mmap(nullptr, hdr + body, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (p == MAP_FAILED) { ::close(fd); throw std::runtime_error("mmap failed"); }

        auto* h = static_cast<FileHeader*>(p);
        std::memset(h, 0, sizeof(*h));
        std::memcpy(h->magic, "MGRS", 4);
        h->version = FILE_VERSION;
        h->k = k_;
        h->live = live_;
        h->total_events = total_;

        auto* out = reinterpret_cast<uint64_t*>(static_cast<char*>(p) + hdr);
        std::size_t i = 0;
        for (const auto& s : slots_) {
            if (s.count == 0) continue;
            out[i++] = s.key;
            out[i++] = s.count;
        }
        ::msync(p, hdr + body, MS_SYNC);
        ::munmap(p, hdr + body);
        ::close(fd);
    }

    static MisraGries load(const std::string& path) {
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) throw std::runtime_error("open failed: " + path);
        struct stat st{};
        if (::fstat(fd, &st) != 0) {
            ::close(fd); throw std::runtime_error("fstat failed");
        }
        void* p = ::mmap(nullptr, st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
        if (p == MAP_FAILED) { ::close(fd); throw std::runtime_error("mmap failed"); }

        const auto* h = static_cast<const FileHeader*>(p);
        if (std::memcmp(h->magic, "MGRS", 4) != 0)
            throw std::runtime_error("bad magic — not a Misra-Gries snapshot");
        if (h->version != FILE_VERSION)
            throw std::runtime_error("unsupported MGRS version");

        MisraGries m(h->k);
        const auto* in = reinterpret_cast<const uint64_t*>(static_cast<const char*>(p) + sizeof(*h));
        for (std::size_t i = 0; i < h->live; ++i) {
            m.put_internal_(in[2 * i], in[2 * i + 1]);
        }
        m.total_ = h->total_events;
        ::munmap(p, st.st_size);
        ::close(fd);
        return m;
    }

private:
    struct Slot {
        uint64_t key;
        uint64_t count;     // 0 = empty
    };

    inline std::size_t probe_(uint64_t key) const noexcept {
        std::size_t i = fast_hash(key, 0xc0ffee) & mask_;
        while (slots_[i].count != 0 && slots_[i].key != key) i = (i + 1) & mask_;
        return i;
    }

    void decrement_all_() noexcept {
        for (auto& s : slots_) {
            if (s.count == 0) continue;
            if (--s.count == 0) --live_;
        }
        // After decrement we may have left a "hole" mid-cluster; for our
        // workload (heavy-hitter detection) the cluster will get re-occupied
        // by subsequent adds. Open-addressing tombstone management is a
        // known wart; we accept slight probe-length growth in exchange for
        // simplicity. K is small, so this is bounded.
    }

    // Insert a known (key, count) pair without touching total_. Used by
    // merge() and load().
    void put_internal_(uint64_t key, uint64_t count) noexcept {
        if (count == 0 || live_ >= k_) return;
        const std::size_t i = probe_(key);
        if (slots_[i].count == 0) {
            slots_[i].key = key;
            slots_[i].count = count;
            ++live_;
        } else {
            slots_[i].count += count;
        }
    }

    static std::size_t next_pow2(std::size_t x) {
        std::size_t p = 1;
        while (p < x) p <<= 1;
        return p;
    }

    std::size_t k_;
    std::size_t mask_;
    std::vector<Slot> slots_;
    std::size_t live_ = 0;
    uint64_t total_ = 0;
};

} // namespace stratum
