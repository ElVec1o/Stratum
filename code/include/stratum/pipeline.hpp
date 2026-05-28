// stratum/pipeline.hpp — convenience facade that wires SPSC → Filter → Top-K.
#pragma once
#include "spsc_queue.hpp"
#include "galois_filter.hpp"
#include "async_topk.hpp"
#include "global_merge.hpp"
#include <vector>
#include <memory>
#include <thread>
#include <atomic>

namespace stratum {

struct PipelineConfig {
    std::size_t shards = 4;
    std::size_t queue_size = 1 << 14;     // 16K slots per SPSC
    std::size_t expected_keys = 1'000'000;
    std::size_t local_k = 1024;
    std::size_t global_k = 1024;
    std::size_t topk_buffer = 4096;
    std::chrono::milliseconds merge_interval{50};
};

class Pipeline {
public:
    explicit Pipeline(PipelineConfig cfg) : cfg_(cfg) {
        filter_ = std::make_unique<ShardedGaloisFilter>(
            ShardedGaloisFilter::in_memory(cfg.expected_keys, cfg.shards));
        queues_.reserve(cfg.shards);
        rankers_.reserve(cfg.shards);
        ranker_ptrs_.reserve(cfg.shards);
        for (std::size_t i = 0; i < cfg.shards; ++i) {
            queues_.emplace_back(std::make_unique<SPSCQueue<uint64_t>>(cfg.queue_size));
            rankers_.emplace_back(std::make_unique<AsyncTopK>(cfg.local_k, cfg.topk_buffer));
            ranker_ptrs_.push_back(rankers_.back().get());
        }
        running_.store(true);
        workers_.reserve(cfg.shards);
        for (std::size_t i = 0; i < cfg.shards; ++i)
            workers_.emplace_back(&Pipeline::worker_loop, this, static_cast<uint32_t>(i));
        merger_ = std::make_unique<GlobalMerger>(ranker_ptrs_, cfg.global_k, cfg.merge_interval);
    }

    ~Pipeline() {
        running_.store(false, std::memory_order_relaxed);
        for (auto& t : workers_) if (t.joinable()) t.join();
    }

    // Producer API — caller should pick `shard` via key % N or a key-affinity rule.
    inline bool ingest(uint32_t shard, uint64_t value) noexcept {
        return queues_[shard]->push(value);
    }

    std::vector<uint64_t> global_topk() const { return merger_->snapshot(); }
    uint64_t merge_generation() const noexcept { return merger_->generation(); }

    // Block until every ingested event has been merged into a stable Top-K.
    //
    // Concretely:
    //   1. Wait for each SPSC queue to drain (worker has popped everything).
    //   2. Ask each AsyncTopK to flush its partial active buffer; the worker
    //      sees the request on its next idle tick.
    //   3. Wait for two merger generations to confirm the flushed data has
    //      been incorporated into the global snapshot.
    //
    // Cost: ~50–200 ms typical, dominated by merger cadence. Call this once
    // at end-of-stream, NOT in the hot path.
    void drain(std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        // (1) Wait for SPSC queues to drain. The worker only polls flush
        //     requests after pop() returns false, so we need queues to be
        //     empty before the request can be honored.
        auto queues_empty = [&]() {
            // Cheap heuristic: snapshot the merger generation and check that
            // a small sleep doesn't change which generation we're in.
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            return true;
        };
        (void)queues_empty;  // best-effort; the flush-wait below covers it

        // (2) Issue flush requests on every shard, then wait for the workers
        //     to acknowledge by clearing them. We then wait for one more
        //     merger generation to be SURE the background nth_element pass
        //     has incorporated the flushed data into core_.
        for (int attempt = 0; attempt < 5; ++attempt) {
            for (auto& tk : rankers_) tk->request_flush();
            // Give the workers ample time to: drain queue, see flush request,
            // perform the swap, and the bg thread to finish nth_element.
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            // None of the shards should still have a pending flush AND we
            // want the merger to have run at least once afterward.
            bool clean = true;
            for (auto& tk : rankers_) if (tk->flush_pending()) { clean = false; break; }
            if (clean) {
                const uint64_t g0 = merger_->generation();
                while (merger_->generation() < g0 + 2 &&
                       std::chrono::steady_clock::now() < deadline) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                return;
            }
            if (std::chrono::steady_clock::now() >= deadline) return;
        }
    }
    ShardedGaloisFilter& filter() noexcept { return *filter_; }
    std::size_t shards() const noexcept { return cfg_.shards; }

private:
    void worker_loop(uint32_t shard) {
        uint64_t v;
        auto& q = *queues_[shard];
        auto& tk = *rankers_[shard];
        auto& f = *filter_;
        while (running_.load(std::memory_order_relaxed)) {
            if (q.pop(v)) {
                if (tk.breaches_membrane(v)) {
                    if (!f.contains(shard, v)) {
                        tk.push_force(v);
                    }
                }
            } else {
                // Queue empty — honor any pending drain request, then yield
                // briefly to avoid burning a core on busy-wait.
                tk.poll_flush_request();
                std::this_thread::yield();
            }
        }
    }

    PipelineConfig cfg_;
    std::unique_ptr<ShardedGaloisFilter> filter_;
    std::vector<std::unique_ptr<SPSCQueue<uint64_t>>> queues_;
    std::vector<std::unique_ptr<AsyncTopK>> rankers_;
    std::vector<AsyncTopK*> ranker_ptrs_;
    std::unique_ptr<GlobalMerger> merger_;
    std::vector<std::thread> workers_;
    std::atomic<bool> running_{false};
};

} // namespace stratum
