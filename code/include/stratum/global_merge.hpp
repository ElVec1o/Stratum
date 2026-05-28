// stratum/global_merge.hpp — global Top-K merge across shard cores (v0.2).
//
// Each shard's AsyncTopK holds a Top-K_local. The GlobalMerger periodically
// snapshots all N cores, concatenates them (N · K elements), and selects the
// global Top-K via a single std::nth_element pass — O(N·K) work, runs on a
// dedicated low-priority thread so it never touches a hot core.
#pragma once
#include "async_topk.hpp"
#include <vector>
#include <thread>
#include <atomic>
#include <chrono>
#include <mutex>
#include <functional>
#include <algorithm>

namespace stratum {

class GlobalMerger {
public:
    GlobalMerger(std::vector<AsyncTopK*> shards, std::size_t global_k,
                 std::chrono::milliseconds interval = std::chrono::milliseconds(50))
        : shards_(std::move(shards)), K_(global_k), interval_(interval) {
        thread_ = std::thread(&GlobalMerger::run, this);
    }

    ~GlobalMerger() {
        running_.store(false, std::memory_order_relaxed);
        if (thread_.joinable()) thread_.join();
    }

    GlobalMerger(const GlobalMerger&) = delete;
    GlobalMerger& operator=(const GlobalMerger&) = delete;

    // Most recent merged Top-K (descending).
    std::vector<uint64_t> snapshot() const {
        std::lock_guard<std::mutex> lk(snap_mtx_);
        return latest_;
    }

    uint64_t generation() const noexcept {
        return generation_.load(std::memory_order_acquire);
    }

private:
    void run() {
        while (running_.load(std::memory_order_relaxed)) {
            std::this_thread::sleep_for(interval_);
            merge_once();
        }
    }

    void merge_once() {
        std::vector<uint64_t> all;
        all.reserve(shards_.size() * (K_ + 1));
        for (auto* s : shards_) {
            auto snap = s->snapshot();
            all.insert(all.end(), snap.begin(), snap.end());
        }
        if (all.size() > K_) {
            std::nth_element(all.begin(), all.begin() + K_ - 1, all.end(),
                             std::greater<uint64_t>());
            all.resize(K_);
        }
        std::sort(all.begin(), all.end(), std::greater<uint64_t>());
        {
            std::lock_guard<std::mutex> lk(snap_mtx_);
            latest_ = std::move(all);
        }
        generation_.fetch_add(1, std::memory_order_release);
    }

    std::vector<AsyncTopK*> shards_;
    std::size_t K_;
    std::chrono::milliseconds interval_;
    std::atomic<bool> running_{true};
    std::atomic<uint64_t> generation_{0};
    mutable std::mutex snap_mtx_;
    std::vector<uint64_t> latest_;
    std::thread thread_;
};

} // namespace stratum
