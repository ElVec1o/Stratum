// test_basic.cpp — smoke tests. Exits non-zero on failure.
#include "stratum/spsc_queue.hpp"
#include "stratum/async_topk.hpp"
#include "stratum/galois_filter.hpp"
#include "stratum/gf2_solve.hpp"
#include "stratum/pipeline.hpp"
#include "stratum/sse_delta.hpp"
#include "stratum/misra_gries.hpp"
#include "stratum/hll.hpp"
#include <cassert>
#include <cstdio>
#include <random>
#include <thread>
#include <chrono>
#include <vector>
#include <unordered_set>
#include <cstring>

using namespace stratum;

static int failures = 0;
#define CHECK(cond) do { if(!(cond)) { fprintf(stderr, "FAIL %s:%d %s\n", __FILE__, __LINE__, #cond); ++failures; } } while(0)

static void test_spsc() {
    SPSCQueue<uint64_t> q(1024);
    for (uint64_t i = 0; i < 1024; ++i) CHECK(q.push(i));
    CHECK(!q.push(9999));
    uint64_t v;
    for (uint64_t i = 0; i < 1024; ++i) { CHECK(q.pop(v)); CHECK(v == i); }
    CHECK(!q.pop(v));
}

static void test_topk() {
    AsyncTopK tk(8, 32);
    std::mt19937_64 rng(42);
    for (int i = 0; i < 100000; ++i) {
        uint64_t v = rng();
        if (tk.breaches_membrane(v)) tk.push_force(v);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    auto snap = tk.snapshot();
    CHECK(snap.size() == 8);
    uint64_t min_seen = ~uint64_t(0);
    for (auto v : snap) min_seen = v < min_seen ? v : min_seen;
    CHECK(tk.current_threshold() == min_seen);
}

static void test_gf2_solve() {
    // Construct a known-solvable 5×64 system.
    uint64_t V[5] = {0x1, 0x2, 0x4, 0x8, 0x10};       // basis vectors e_0..e_4
    const uint8_t F_orig[5] = {0xAA, 0x55, 0x11, 0x22, 0x44};
    uint8_t F[5]; std::memcpy(F, F_orig, sizeof(F));
    uint64_t p[8];
    CHECK(solve_gf2_8way(V, F, 5, p));
    // Reconstruct: with V_i = e_i, parity(e_i & p_j) = bit i of p_j.
    // Constraint: bit i of p_j = bit j of F_orig[i].
    for (int j = 0; j < 8; ++j) {
        uint64_t expect = 0;
        for (int i = 0; i < 5; ++i)
            if ((F_orig[i] >> j) & 1) expect |= (1ULL << i);
        CHECK((p[j] & 0x1F) == (expect & 0x1F));
    }
    // Inconsistent system: two rows say different RHS for the same LHS.
    uint64_t V2[2] = {0x1, 0x1};
    uint8_t  F2[2] = {0x0, 0x1};
    uint64_t p2[8];
    CHECK(!solve_gf2_8way(V2, F2, 2, p2));
}

static void test_filter_membership() {
    // Build a filter with 5000 keys; require zero false negatives.
    const std::size_t N = 5000;
    auto f = ShardedGaloisFilter::in_memory(N, 1);
    std::mt19937_64 rng(123);
    std::vector<uint64_t> keys;
    keys.reserve(N);
    std::unordered_set<uint64_t> key_set;
    for (std::size_t i = 0; i < N; ++i) {
        uint64_t k = rng();
        if (key_set.insert(k).second) keys.push_back(k);
    }
    auto stats = f.build_shard(0, keys.data(), keys.size());
    CHECK(stats.ok);
    CHECK(stats.unbuildable_blocks == 0);

    // Zero false negatives.
    for (uint64_t k : keys) CHECK(f.contains(0, k));

    // False-positive rate ~ 1/256 = 0.39%. Probe 50k non-members; allow up to 2%.
    std::size_t fp = 0, probes = 50000;
    for (std::size_t i = 0; i < probes; ++i) {
        uint64_t k = rng();
        if (key_set.count(k)) continue;
        if (f.contains(0, k)) ++fp;
    }
    const double rate = static_cast<double>(fp) / probes;
    fprintf(stderr, "  filter FP rate: %.4f (target ~0.0039)\n", rate);
    CHECK(rate < 0.02);
}

static void test_filter_save_load() {
    const std::size_t N = 500;
    auto f = ShardedGaloisFilter::in_memory(N, 1);
    std::mt19937_64 rng(7);
    std::vector<uint64_t> keys;
    for (std::size_t i = 0; i < N; ++i) keys.push_back(rng());
    f.build_shard(0, keys.data(), keys.size());
    const char* path = "/tmp/stratum_test_filter.sst";
    f.save(path);

    auto g = ShardedGaloisFilter::from_file(path);
    for (uint64_t k : keys) CHECK(g.contains(0, k));
    CHECK(g.shards() == f.shards());
    CHECK(g.blocks_per_shard() == f.blocks_per_shard());
}

static void test_pipeline() {
    PipelineConfig c;
    c.shards = 2; c.queue_size = 1024; c.expected_keys = 10000;
    c.local_k = 16; c.global_k = 16; c.topk_buffer = 64;
    c.merge_interval = std::chrono::milliseconds(20);
    Pipeline pipe(c);
    std::mt19937_64 rng(7);
    for (int i = 0; i < 50000; ++i) {
        uint64_t v = rng();
        while (!pipe.ingest(static_cast<uint32_t>(v % c.shards), v))
            std::this_thread::yield();
    }
    uint64_t g0 = pipe.merge_generation();
    while (pipe.merge_generation() == g0)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    auto top = pipe.global_topk();
    CHECK(!top.empty());
    CHECK(top.size() <= 16);
    for (std::size_t i = 1; i < top.size(); ++i) CHECK(top[i] <= top[i-1]);
}

static void test_sse_delta() {
    // prev = [10,20,30,40], next = [10,25,30,50]
    // → entered = {25, 50}, exited = {20, 40}
    std::vector<uint64_t> prev = {10, 20, 30, 40};
    std::vector<uint64_t> next = {10, 25, 30, 50};
    auto d = diff_topk(prev, next);
    CHECK(d.entered.size() == 2);
    CHECK(d.exited.size() == 2);
    CHECK(d.entered[0] == 25 && d.entered[1] == 50);
    CHECK(d.exited[0]  == 20 && d.exited[1]  == 40);

    // Identical → empty delta.
    auto d2 = diff_topk(prev, prev);
    CHECK(d2.entered.empty() && d2.exited.empty());
}

static void test_misra_gries_guarantee() {
    // Build a stream where 4 keys are clear heavy hitters: each appearing
    // > N/(K+1) times. MG must catch all 4.
    const std::size_t K = 16, N = 100000;
    MisraGries mg(K);
    std::mt19937_64 rng(42);

    // 4 hot keys, ~10% of stream each = 10000 occurrences > 100000/17 = 5882
    const std::vector<uint64_t> hot = {111, 222, 333, 444};
    const std::size_t per_hot = N / 10;
    std::vector<uint64_t> stream;
    for (auto h : hot)
        for (std::size_t i = 0; i < per_hot; ++i) stream.push_back(h);
    while (stream.size() < N) stream.push_back(1000 + (rng() % 50000));
    std::shuffle(stream.begin(), stream.end(), rng);

    for (auto k : stream) mg.add(k);
    auto top = mg.top(K);

    std::unordered_set<uint64_t> in_top;
    for (auto& [k, c] : top) in_top.insert(k);
    for (auto h : hot) CHECK(in_top.count(h) == 1);
    CHECK(mg.total_events() == N);
}

static void test_misra_gries_merge_property() {
    // The killer property: merge(MG(a), MG(b)) ≡ MG(a ++ b), up to error bound.
    // Concretely: a key that's heavy in (a ++ b) is heavy in the merged summary.
    std::mt19937_64 rng(7);
    const std::size_t K = 64;
    std::vector<uint64_t> A, B;
    // Hot keys appear in both halves.
    for (int i = 0; i < 5000; ++i) { A.push_back(101); A.push_back(102); }
    for (int i = 0; i < 5000; ++i) { B.push_back(101); B.push_back(103); }
    // Plus noise unique to each.
    for (int i = 0; i < 30000; ++i) A.push_back(rng());
    for (int i = 0; i < 30000; ++i) B.push_back(rng());
    std::shuffle(A.begin(), A.end(), rng);
    std::shuffle(B.begin(), B.end(), rng);

    MisraGries mg_a(K), mg_b(K), mg_full(K);
    for (auto k : A) mg_a.add(k);
    for (auto k : B) mg_b.add(k);
    for (auto k : A) mg_full.add(k);
    for (auto k : B) mg_full.add(k);

    auto merged = MisraGries::merge(mg_a, mg_b);
    CHECK(merged.total_events() == A.size() + B.size());

    // 101 is in BOTH halves with 5000 occurrences each → 10000 total.
    // 102 is in A with 5000. 103 is in B with 5000.
    // All three must appear in the merged top.
    std::unordered_set<uint64_t> in_top;
    for (auto& [k, c] : merged.top(K)) in_top.insert(k);
    CHECK(in_top.count(101) == 1);
    CHECK(in_top.count(102) == 1);
    CHECK(in_top.count(103) == 1);

    // And the single-pass and the merged should agree on which keys are hot.
    std::unordered_set<uint64_t> in_full;
    for (auto& [k, c] : mg_full.top(K)) in_full.insert(k);
    CHECK(in_full.count(101) == 1);
    CHECK(in_full.count(102) == 1);
    CHECK(in_full.count(103) == 1);
}

static void test_misra_gries_persistence() {
    MisraGries mg(32);
    for (uint64_t i = 0; i < 50000; ++i) mg.add(i % 7);   // 7 heavy hitters
    const char* path = "/tmp/stratum_test_mg.bin";
    mg.save(path);
    auto loaded = MisraGries::load(path);
    CHECK(loaded.total_events() == 50000);
    CHECK(loaded.live() == mg.live());
    // Top-K must be byte-identical after roundtrip.
    auto t1 = mg.top(7);
    auto t2 = loaded.top(7);
    CHECK(t1.size() == t2.size());
    for (std::size_t i = 0; i < t1.size(); ++i) {
        CHECK(t1[i].first == t2[i].first);
        CHECK(t1[i].second == t2[i].second);
    }
}

static void test_hll_accuracy() {
    HyperLogLog h(14);   // 16K registers; std err ~0.81%
    const std::size_t N = 1'000'000;
    for (uint64_t i = 0; i < N; ++i) h.add(i);
    const double est = h.cardinality();
    const double err = std::abs(est - N) / N;
    fprintf(stderr, "  HLL: true=%zu est=%.0f err=%.2f%%\n", N, est, err * 100);
    CHECK(err < 0.03);   // 3% — generous; typical is <1%
}

static void test_hll_merge() {
    HyperLogLog a(12), b(12);
    for (uint64_t i = 0;       i < 500'000; ++i) a.add(i);
    for (uint64_t i = 250'000; i < 750'000; ++i) b.add(i);
    // True union cardinality = 750'000.
    HyperLogLog m = HyperLogLog::merge(a, b);
    const double est = m.cardinality();
    const double err = std::abs(est - 750'000) / 750'000.0;
    fprintf(stderr, "  HLL merge: true=750000 est=%.0f err=%.2f%%\n", est, err * 100);
    CHECK(err < 0.05);
}

static void test_hll_persistence() {
    HyperLogLog h(8);
    for (uint64_t i = 0; i < 10000; ++i) h.add(i * 31);
    const double e1 = h.cardinality();
    const char* path = "/tmp/stratum_test_hll.bin";
    h.save(path);
    auto g = HyperLogLog::load(path);
    CHECK(g.precision() == 8);
    CHECK(std::abs(g.cardinality() - e1) < 1e-6);
}

int main() {
    test_spsc();
    test_sse_delta();
    test_misra_gries_guarantee();
    test_misra_gries_merge_property();
    test_misra_gries_persistence();
    test_hll_accuracy();
    test_hll_merge();
    test_hll_persistence();
    test_topk();
    test_gf2_solve();
    test_filter_membership();
    test_filter_save_load();
    test_pipeline();
    if (failures) { fprintf(stderr, "%d failures\n", failures); return 1; }
    printf("all tests passed\n");
    return 0;
}
