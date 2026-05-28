// stratum/spsc_queue.hpp — single-producer / single-consumer ring buffer.
//
// Cache-line padded head/tail. Power-of-two capacity so modulo is a mask AND.
#pragma once
#include "common.hpp"
#include <atomic>
#include <cassert>

namespace stratum {

template <typename T>
class SPSCQueue {
public:
    explicit SPSCQueue(std::size_t size)
        : mask_(size - 1), buffer_(new T[size]) {
        assert((size & (size - 1)) == 0 && "SPSCQueue size must be power of 2");
    }
    ~SPSCQueue() { delete[] buffer_; }

    SPSCQueue(const SPSCQueue&) = delete;
    SPSCQueue& operator=(const SPSCQueue&) = delete;

    inline __attribute__((always_inline))
    bool push(const T& val) noexcept {
        const std::size_t h = head_.load(std::memory_order_relaxed);
        if (h - tail_.load(std::memory_order_acquire) == mask_ + 1) return false;
        buffer_[h & mask_] = val;
        head_.store(h + 1, std::memory_order_release);
        return true;
    }

    inline __attribute__((always_inline))
    bool pop(T& val) noexcept {
        const std::size_t t = tail_.load(std::memory_order_relaxed);
        if (t == head_.load(std::memory_order_acquire)) return false;
        val = buffer_[t & mask_];
        tail_.store(t + 1, std::memory_order_release);
        return true;
    }

    std::size_t capacity() const noexcept { return mask_ + 1; }

private:
    alignas(CACHE_LINE) const std::size_t mask_;
    alignas(CACHE_LINE) T* const buffer_;
    alignas(CACHE_LINE) std::atomic<std::size_t> head_{0}; // producer
    alignas(CACHE_LINE) std::atomic<std::size_t> tail_{0}; // consumer
};

} // namespace stratum
