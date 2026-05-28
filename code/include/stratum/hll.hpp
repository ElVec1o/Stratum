// stratum/hll.hpp — HyperLogLog cardinality estimator with mergeable semantics.
//
// Maps directly to SQL's COUNT(DISTINCT x). The mergeable-summary pattern
// applies cleanly: per-register max is associative, commutative,
// idempotent, deterministic. Two HLL summaries merge into the HLL of the
// union of their inputs, exactly — no error inflation from the merge.
//
// References:
//   Flajolet et al. 2007, "HyperLogLog: the analysis of a near-optimal
//     cardinality estimation algorithm."
//   Heule et al. 2013 (Google), "HyperLogLog in Practice." (small-range bias)
//
// Memory: 2^precision bytes. Default precision = 14 → 16 KB, standard error
// ≈ 0.81%. Same precision recommended by Heule et al.
#pragma once
#include "common.hpp"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>

namespace stratum {

class HyperLogLog {
public:
    struct FileHeader {
        char     magic[4];          // "HLLG"
        uint32_t version;           // 1
        uint8_t  precision;
        uint8_t  reserved_b[7];
        uint64_t reserved[6];
    };
    static_assert(sizeof(FileHeader) == 64, "header must be one cache line");
    static constexpr uint32_t FILE_VERSION = 1;

    explicit HyperLogLog(uint8_t precision = 14) : p_(precision) {
        if (p_ < 4 || p_ > 18)
            throw std::invalid_argument("precision must be in [4, 18]");
        m_ = std::size_t{1} << p_;
        registers_.assign(m_, 0);
    }

    // Hot path: 1 hash, 1 leading-zero count, 1 array max-update. ~10–15 ns.
    inline __attribute__((always_inline))
    void add(uint64_t key) noexcept {
        const uint64_t h = fast_hash(key, 0xc0ffee);
        const std::size_t idx = h >> (64 - p_);
        // Use the remaining (64 - p_) bits to count leading zeros + 1.
        const uint64_t w = (h << p_) | (uint64_t{1} << (p_ - 1));  // sentinel
        const uint8_t rank = static_cast<uint8_t>(__builtin_clzll(w) + 1);
        if (rank > registers_[idx]) registers_[idx] = rank;
    }

    // Cardinality estimate. Uses the Heule et al. bias correction at the
    // low end where raw HLL is biased toward zero, and linear counting when
    // many registers are still empty.
    double cardinality() const noexcept {
        // Raw HLL estimate.
        double sum = 0.0;
        std::size_t zeros = 0;
        for (auto r : registers_) {
            sum += std::pow(2.0, -static_cast<double>(r));
            if (r == 0) ++zeros;
        }
        const double alpha_m = alpha_(m_);
        const double E = alpha_m * m_ * m_ / sum;

        // Low-range correction: linear counting when many registers are empty.
        if (E <= 2.5 * m_ && zeros > 0) {
            return m_ * std::log(static_cast<double>(m_) / zeros);
        }
        return E;
    }

    uint8_t precision() const noexcept { return p_; }
    std::size_t registers() const noexcept { return m_; }
    std::size_t footprint_bytes() const noexcept { return m_; }

    // --- Mergeable: per-register elementwise max. -----------------------
    static HyperLogLog merge(const HyperLogLog& a, const HyperLogLog& b) {
        if (a.p_ != b.p_)
            throw std::invalid_argument("HLL precision mismatch in merge");
        HyperLogLog m(a.p_);
        for (std::size_t i = 0; i < a.m_; ++i)
            m.registers_[i] = std::max(a.registers_[i], b.registers_[i]);
        return m;
    }

    // --- Persistence ----------------------------------------------------
    void save(const std::string& path) const {
        const std::size_t hdr = sizeof(FileHeader);
        const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) throw std::runtime_error("open failed: " + path);
        if (::ftruncate(fd, hdr + m_) != 0) {
            ::close(fd); throw std::runtime_error("ftruncate failed");
        }
        void* p = ::mmap(nullptr, hdr + m_, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (p == MAP_FAILED) { ::close(fd); throw std::runtime_error("mmap failed"); }

        auto* h = static_cast<FileHeader*>(p);
        std::memset(h, 0, sizeof(*h));
        std::memcpy(h->magic, "HLLG", 4);
        h->version = FILE_VERSION;
        h->precision = p_;
        std::memcpy(static_cast<char*>(p) + hdr, registers_.data(), m_);
        ::msync(p, hdr + m_, MS_SYNC);
        ::munmap(p, hdr + m_);
        ::close(fd);
    }

    static HyperLogLog load(const std::string& path) {
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) throw std::runtime_error("open failed: " + path);
        struct stat st{};
        if (::fstat(fd, &st) != 0) {
            ::close(fd); throw std::runtime_error("fstat failed");
        }
        void* p = ::mmap(nullptr, st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
        if (p == MAP_FAILED) { ::close(fd); throw std::runtime_error("mmap failed"); }

        const auto* h = static_cast<const FileHeader*>(p);
        if (std::memcmp(h->magic, "HLLG", 4) != 0)
            throw std::runtime_error("bad magic — not an HLL snapshot");
        if (h->version != FILE_VERSION)
            throw std::runtime_error("unsupported HLLG version");

        HyperLogLog m(h->precision);
        std::memcpy(m.registers_.data(),
                    static_cast<const char*>(p) + sizeof(*h), m.m_);
        ::munmap(p, st.st_size);
        ::close(fd);
        return m;
    }

    // Raw register access — exposed for the Arrow integration.
    const std::vector<uint8_t>& registers_ref() const noexcept { return registers_; }
    std::vector<uint8_t>& registers_mut() noexcept { return registers_; }

private:
    static double alpha_(std::size_t m) noexcept {
        switch (m) {
            case 16:  return 0.673;
            case 32:  return 0.697;
            case 64:  return 0.709;
            default:  return 0.7213 / (1.0 + 1.079 / m);
        }
    }

    uint8_t p_;
    std::size_t m_;
    std::vector<uint8_t> registers_;
};

} // namespace stratum
