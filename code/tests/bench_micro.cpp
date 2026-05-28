// bench_micro.cpp — single-thread microbenchmarks of the hot path.
//
// We measure: (1) membrane check throughput, (2) filter contains() throughput,
// (3) full worker loop (membrane → filter → topk push) throughput.
// No threading, no SPSC — those are measured in 02_throughput_bench.py.
#include "stratum/galois_filter.hpp"
#include "stratum/async_topk.hpp"
#include <chrono>
#include <cstdio>
#include <random>
#include <vector>

using namespace stratum;
using clk = std::chrono::steady_clock;

static double seconds(clk::time_point a, clk::time_point b) {
    return std::chrono::duration<double>(b - a).count();
}

int main() {
    const std::size_t N_KEYS = 100'000;
    const std::size_t N_PROBES = 50'000'000;

    auto f = ShardedGaloisFilter::in_memory(N_KEYS, 1);
    std::mt19937_64 rng(1);
    std::vector<uint64_t> keys(N_KEYS);
    for (auto& k : keys) k = rng();
    auto build_t0 = clk::now();
    auto stats = f.build_shard(0, keys.data(), keys.size());
    auto build_dt = seconds(build_t0, clk::now());
    printf("build:    %zu keys in %.3f ms (%.1f Mkeys/s), unbuildable=%zu\n",
           N_KEYS, build_dt * 1000, N_KEYS / build_dt / 1e6, stats.unbuildable_blocks);
    printf("memory:   %.2f bits/key (%.1f KB total)\n",
           f.footprint_bytes() * 8.0 / N_KEYS, f.footprint_bytes() / 1024.0);

    // Microbench: filter.contains()
    {
        std::vector<uint64_t> probes(N_PROBES);
        for (auto& v : probes) v = rng();
        auto t0 = clk::now();
        std::size_t hits = 0;
        for (auto v : probes) hits += f.contains(0, v);
        auto dt = seconds(t0, clk::now());
        printf("contains: %.2f ns/op  (%.1f M ops/s, %zu hits)\n",
               dt * 1e9 / N_PROBES, N_PROBES / dt / 1e6, hits);
    }

    // Microbench: AsyncTopK membrane check
    {
        AsyncTopK tk(1024, 4096);
        // Warm threshold to ~mid so most checks are FALSE.
        for (int i = 0; i < 10000; ++i) {
            uint64_t v = rng();
            if (tk.breaches_membrane(v)) tk.push_force(v);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));

        std::vector<uint64_t> probes(N_PROBES);
        for (auto& v : probes) v = rng();
        auto t0 = clk::now();
        std::size_t breaches = 0;
        for (auto v : probes) breaches += tk.breaches_membrane(v);
        auto dt = seconds(t0, clk::now());
        printf("membrane: %.2f ns/op  (%.1f M ops/s, %zu breaches)\n",
               dt * 1e9 / N_PROBES, N_PROBES / dt / 1e6, breaches);
    }

    return 0;
}
