// stratum/async_topk.hpp — async double-buffered EVT membrane Top-K.
//
// Hot path: one atomic-relaxed load (threshold), one comparison. ~0.27ns.
// When the active buffer fills, pointers swap and a background thread runs
// std::nth_element over (core ∪ flush_buffer). The threshold is then atomically
// updated. Critical-path readers may observe a slightly stale threshold (eventual
// consistency) — this *leaks* items into the buffer but never loses correctness:
// the background pass is the source of truth.
#pragma once
#include "common.hpp"
#include <atomic>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <vector>
#include <algorithm>
#include <functional>

namespace stratum {

class AsyncTopK {
public:
    AsyncTopK(std::size_t k, std::size_t buffer_size = 4096)
        : K_(k), B_(buffer_size) {
        bufA_.resize(B_);
        bufB_.resize(B_);
        active_ = &bufA_;
        flush_  = &bufB_;
        core_.reserve(K_ + B_);
        bg_ = std::thread(&AsyncTopK::background_worker, this);
    }

    ~AsyncTopK() {
        {
            std::lock_guard<std::mutex> lk(mtx_);
            shutdown_ = true;
        }
        cv_.notify_one();
        if (bg_.joinable()) bg_.join();
    }

    AsyncTopK(const AsyncTopK&) = delete;
    AsyncTopK& operator=(const AsyncTopK&) = delete;

    // Stage 1 — the membrane. Hot path.
    inline __attribute__((always_inline))
    bool breaches_membrane(uint64_t val) const noexcept {
        return val > threshold_.load(std::memory_order_relaxed);
    }

    // Stage 3 — write survivor. Single-producer contract.
    inline __attribute__((always_inline))
    void push_force(uint64_t val) noexcept {
        (*active_)[active_size_++] = val;
        if (active_size_ == B_) flush_and_swap();
    }

    uint64_t current_threshold() const noexcept {
        return threshold_.load(std::memory_order_relaxed);
    }

    // Ask the worker (single producer) to flush its partial active buffer to
    // core_ on its next idle tick. Safe to call from any thread.
    void request_flush() noexcept {
        flush_requested_.store(true, std::memory_order_relaxed);
    }

    // Called by the worker thread only. If a flush was requested and there
    // is anything in the active buffer, swap it out so the background pass
    // can merge it into core_.
    inline void poll_flush_request() noexcept {
        if (flush_requested_.load(std::memory_order_relaxed)) {
            flush_requested_.store(false, std::memory_order_relaxed);
            if (active_size_ > 0) flush_and_swap();
        }
    }

    // True iff a flush has been requested but not yet acted on.
    bool flush_pending() const noexcept {
        return flush_requested_.load(std::memory_order_relaxed);
    }

    // Snapshot the current core — blocks until any in-flight background pass finishes.
    std::vector<uint64_t> snapshot() {
        std::unique_lock<std::mutex> lk(mtx_);
        cv_done_.wait(lk, [this] { return !work_pending_; });
        return core_;
    }

private:
    void flush_and_swap() noexcept {
        std::swap(active_, flush_);
        flush_size_ = active_size_;
        active_size_ = 0;
        {
            std::lock_guard<std::mutex> lk(mtx_);
            work_pending_ = true;
        }
        cv_.notify_one();
    }

    void background_worker() {
        while (true) {
            std::unique_lock<std::mutex> lk(mtx_);
            cv_.wait(lk, [this] { return work_pending_ || shutdown_; });
            if (shutdown_ && !work_pending_) break;

            core_.insert(core_.end(), flush_->begin(), flush_->begin() + flush_size_);
            if (core_.size() > K_) {
                std::nth_element(core_.begin(), core_.begin() + K_ - 1, core_.end(),
                                 std::greater<uint64_t>());
                core_.resize(K_);
            }
            if (!core_.empty()) {
                // After nth_element with greater<>, position K-1 holds the K-th largest.
                threshold_.store(core_[K_ - 1], std::memory_order_relaxed);
            }
            work_pending_ = false;
            cv_done_.notify_all();
        }
    }

    const std::size_t K_, B_;
    alignas(CACHE_LINE) std::atomic<uint64_t> threshold_{0};

    std::atomic<bool> flush_requested_{false};
    std::vector<uint64_t> bufA_, bufB_;
    std::vector<uint64_t>* active_;
    std::vector<uint64_t>* flush_;
    std::size_t active_size_ = 0;
    std::size_t flush_size_ = 0;

    std::vector<uint64_t> core_;
    std::thread bg_;
    std::mutex mtx_;
    std::condition_variable cv_, cv_done_;
    bool work_pending_ = false;
    bool shutdown_ = false;
};

} // namespace stratum
