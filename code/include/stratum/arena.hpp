// stratum/arena.hpp — mmap-backed zero-copy arena allocator (v0.2).
//
// Two modes:
//   1. Anonymous (in-memory) — pages reserved via MAP_ANON.
//   2. File-backed (SSTable style) — pages loaded directly from disk; the filter
//      addresses bytes inside the mapping without any std::vector copy.
//
// Page-aligned and 64-byte aligned for cache hygiene. Read-only file mode allows
// the kernel to share the same physical pages across processes (multi-tenant inference).
#pragma once
#include "common.hpp"
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <cstring>
#include <stdexcept>
#include <string>

namespace stratum {

class MmapArena {
public:
    enum class Mode { Anonymous, ReadOnlyFile, ReadWriteFile };

    static MmapArena anonymous(std::size_t bytes) {
        void* p = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANON, -1, 0);
        if (p == MAP_FAILED) throw std::runtime_error("mmap anonymous failed");
        std::memset(p, 0, bytes);
        return MmapArena(p, bytes, -1, Mode::Anonymous);
    }

    static MmapArena from_file(const std::string& path, bool writable = false) {
        int flags = writable ? O_RDWR : O_RDONLY;
        int fd = ::open(path.c_str(), flags);
        if (fd < 0) throw std::runtime_error("open failed: " + path);
        struct stat st{};
        if (::fstat(fd, &st) != 0) { ::close(fd); throw std::runtime_error("fstat failed"); }
        int prot = writable ? (PROT_READ | PROT_WRITE) : PROT_READ;
        void* p = ::mmap(nullptr, st.st_size, prot, MAP_SHARED, fd, 0);
        if (p == MAP_FAILED) { ::close(fd); throw std::runtime_error("mmap file failed"); }
        return MmapArena(p, st.st_size, fd,
                         writable ? Mode::ReadWriteFile : Mode::ReadOnlyFile);
    }

    // Create a writable file of exact size — used by the filter to materialize
    // the SoA payload once, then re-open read-only across processes.
    static MmapArena create_file(const std::string& path, std::size_t bytes) {
        int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) throw std::runtime_error("open(create) failed: " + path);
        if (::ftruncate(fd, bytes) != 0) {
            ::close(fd); throw std::runtime_error("ftruncate failed");
        }
        void* p = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (p == MAP_FAILED) { ::close(fd); throw std::runtime_error("mmap create failed"); }
        return MmapArena(p, bytes, fd, Mode::ReadWriteFile);
    }

    ~MmapArena() {
        if (base_) ::munmap(base_, size_);
        if (fd_ >= 0) ::close(fd_);
    }

    MmapArena(MmapArena&& o) noexcept
        : base_(o.base_), size_(o.size_), fd_(o.fd_), mode_(o.mode_) {
        o.base_ = nullptr; o.fd_ = -1; o.size_ = 0;
    }
    MmapArena& operator=(MmapArena&&) = delete;
    MmapArena(const MmapArena&) = delete;
    MmapArena& operator=(const MmapArena&) = delete;

    void* data() const noexcept { return base_; }
    std::size_t size() const noexcept { return size_; }
    Mode mode() const noexcept { return mode_; }

    // Persist dirty pages back to disk (writable file mode only).
    void sync() const {
        if (mode_ == Mode::ReadWriteFile && base_)
            ::msync(base_, size_, MS_SYNC);
    }

    // Hint that we'll access sequentially / randomly — lets the kernel prefetch.
    void advise_sequential() const { if (base_) ::madvise(base_, size_, MADV_SEQUENTIAL); }
    void advise_random()     const { if (base_) ::madvise(base_, size_, MADV_RANDOM); }

private:
    MmapArena(void* p, std::size_t s, int fd, Mode m)
        : base_(p), size_(s), fd_(fd), mode_(m) {}

    void* base_;
    std::size_t size_;
    int fd_;
    Mode mode_;
};

} // namespace stratum
