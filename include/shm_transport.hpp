#pragma once

#include "backoff.hpp"
#include "platform.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <stdexcept>
#include <string>
#include <type_traits>

#if defined(_WIN32)
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  include <windows.h>
#elif defined(__linux__) || defined(__APPLE__)
#  include <fcntl.h>
#  include <sys/mman.h>
#  include <sys/stat.h>
#  include <unistd.h>
#endif

namespace lfq {

// Offset-free, pointer-free SPSC ring buffer safe to place directly inside
// cross-process shared memory (POSIX shm_open+mmap / Win32 CreateFileMapping).
// Uses co-located per-slot sequence counters (1 coherence hop per message, zero CAS).
template <typename T, std::size_t Capacity, std::size_t AlignBytes = kCacheLineSize>
struct ShmSpscRingBuffer {
    static_assert(std::is_trivially_copyable_v<T>,
                  "Shared-memory ring buffer T must be trivially copyable");
    static_assert(std::is_standard_layout_v<T>,
                  "Shared-memory ring buffer T must be standard-layout");
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "Capacity must be a power of two >= 2");
    static_assert(AlignBytes >= kCacheLineSize && (AlignBytes & (AlignBytes - 1)) == 0,
                  "AlignBytes must be a power of two >= 64");

    static constexpr std::uint64_t kMagic = 0x4C46515F53484D31ULL; // "LFQ_SHM1"
    static constexpr std::uint32_t kVersion = 1;
    static constexpr std::size_t kMask = Capacity - 1;

    struct alignas(AlignBytes) Header {
        std::atomic<std::uint64_t> magic{0};
        std::uint32_t version = 0;
        std::uint32_t elem_size = 0;
        std::uint64_t capacity_val = 0;
        std::atomic<std::uint32_t> consumer_ready{0};
        std::atomic<std::uint32_t> producer_done{0};
    };

    struct alignas(AlignBytes) Cell {
        std::atomic<std::size_t> sequence{0};
        alignas(T) std::byte storage[sizeof(T)];

        T* ptr() noexcept {
            return std::launder(reinterpret_cast<T*>(storage));
        }
    };

    struct alignas(AlignBytes) PaddedIndex {
        std::atomic<std::size_t> value{0};
    };

    Header header{};
    PaddedIndex head{};
    PaddedIndex tail{};
    Cell cells[Capacity]{};

    // Called once by the creator process before signaling/launching consumers.
    void init_creator() noexcept {
        header.magic.store(0, std::memory_order_relaxed);
        header.version = kVersion;
        header.elem_size = static_cast<std::uint32_t>(sizeof(T));
        header.capacity_val = static_cast<std::uint64_t>(Capacity);
        header.consumer_ready.store(0, std::memory_order_relaxed);
        header.producer_done.store(0, std::memory_order_relaxed);
        head.value.store(0, std::memory_order_relaxed);
        tail.value.store(0, std::memory_order_relaxed);
        for (std::size_t i = 0; i < Capacity; ++i) {
            cells[i].sequence.store(i, std::memory_order_relaxed);
        }
        // Release publishes the entire initialized ring before peers observe magic.
        header.magic.store(kMagic, std::memory_order_release);
    }

    bool validate_peer() const noexcept {
        if (header.magic.load(std::memory_order_acquire) != kMagic) return false;
        return header.version == kVersion &&
               header.elem_size == sizeof(T) &&
               header.capacity_val == Capacity;
    }

    bool try_push(const T& item) noexcept {
        const std::size_t h = head.value.load(std::memory_order_relaxed);
        Cell& cell = cells[h & kMask];
        if (cell.sequence.load(std::memory_order_acquire) != h) {
            return false;
        }
        std::memcpy(cell.storage, &item, sizeof(T));
        cell.sequence.store(h + 1, std::memory_order_release);
        head.value.store(h + 1, std::memory_order_relaxed);
        return true;
    }

    bool try_pop(T& out) noexcept {
        const std::size_t t = tail.value.load(std::memory_order_relaxed);
        Cell& cell = cells[t & kMask];
        if (cell.sequence.load(std::memory_order_acquire) != t + 1) {
            return false;
        }
        std::memcpy(&out, cell.storage, sizeof(T));
        cell.sequence.store(t + Capacity, std::memory_order_release);
        tail.value.store(t + 1, std::memory_order_relaxed);
        return true;
    }

    template <typename Backoff = PauseBackoff>
    void push_spin(const T& item, Backoff backoff = {}) noexcept {
        while (!try_push(item)) backoff();
    }

    template <typename Backoff = PauseBackoff>
    void pop_spin(T& out, Backoff backoff = {}) noexcept {
        while (!try_pop(out)) backoff();
    }
};

// Cross-platform RAII shared-memory mapping hosting a `ShmSpscRingBuffer`.
template <typename Ring>
class SharedMemoryRegion {
public:
    static SharedMemoryRegion create(const std::string& name, bool try_lock_pages = true) {
        SharedMemoryRegion r;
        r.name_ = name;
        r.is_owner_ = true;
        const std::size_t bytes = sizeof(Ring);

#if defined(_WIN32)
        const std::string win_name = "Local\\" + name;
        r.handle_ = CreateFileMappingA(
            INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE,
            static_cast<DWORD>(bytes >> 32),
            static_cast<DWORD>(bytes & 0xFFFFFFFFULL),
            win_name.c_str());
        if (!r.handle_) {
            throw std::runtime_error("CreateFileMappingA failed");
        }
        r.ptr_ = MapViewOfFile(r.handle_, FILE_MAP_ALL_ACCESS, 0, 0, bytes);
        if (!r.ptr_) {
            CloseHandle(r.handle_);
            r.handle_ = nullptr;
            throw std::runtime_error("MapViewOfFile failed");
        }
        if (try_lock_pages) {
            (void)VirtualLock(r.ptr_, bytes); // Best effort (may require working-set privilege).
        }
#elif defined(__linux__) || defined(__APPLE__)
        const std::string posix_name = (name.empty() || name[0] == '/') ? name : ("/" + name);
        r.name_ = posix_name;
        shm_unlink(posix_name.c_str());
        r.fd_ = shm_open(posix_name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
        if (r.fd_ < 0) {
            throw std::runtime_error("shm_open(create) failed");
        }
        if (ftruncate(r.fd_, static_cast<off_t>(bytes)) != 0) {
            close(r.fd_);
            shm_unlink(posix_name.c_str());
            r.fd_ = -1;
            throw std::runtime_error("ftruncate failed");
        }
        int mmap_flags = MAP_SHARED;
#  if defined(__linux__)
        mmap_flags |= MAP_POPULATE;
#  endif
        void* p = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, mmap_flags, r.fd_, 0);
        if (p == MAP_FAILED) {
            close(r.fd_);
            shm_unlink(posix_name.c_str());
            r.fd_ = -1;
            throw std::runtime_error("mmap failed");
        }
        r.ptr_ = p;
        if (try_lock_pages) {
            (void)mlock(r.ptr_, bytes); // Best effort (requires RLIMIT_MEMLOCK / CAP_IPC_LOCK).
        }
#endif
        r.size_ = bytes;
        Ring* ring = static_cast<Ring*>(r.ptr_);
        new (ring) Ring();
        ring->init_creator();
        return r;
    }

    static SharedMemoryRegion open(const std::string& name) {
        SharedMemoryRegion r;
        r.name_ = name;
        r.is_owner_ = false;
        const std::size_t bytes = sizeof(Ring);

#if defined(_WIN32)
        const std::string win_name = "Local\\" + name;
        r.handle_ = OpenFileMappingA(FILE_MAP_ALL_ACCESS, FALSE, win_name.c_str());
        if (!r.handle_) {
            throw std::runtime_error("OpenFileMappingA failed");
        }
        r.ptr_ = MapViewOfFile(r.handle_, FILE_MAP_ALL_ACCESS, 0, 0, bytes);
        if (!r.ptr_) {
            CloseHandle(r.handle_);
            r.handle_ = nullptr;
            throw std::runtime_error("MapViewOfFile failed");
        }
#elif defined(__linux__) || defined(__APPLE__)
        const std::string posix_name = (name.empty() || name[0] == '/') ? name : ("/" + name);
        r.name_ = posix_name;
        r.fd_ = shm_open(posix_name.c_str(), O_RDWR, 0600);
        if (r.fd_ < 0) {
            throw std::runtime_error("shm_open(open) failed");
        }
        void* p = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, r.fd_, 0);
        if (p == MAP_FAILED) {
            close(r.fd_);
            r.fd_ = -1;
            throw std::runtime_error("mmap failed");
        }
        r.ptr_ = p;
#endif
        r.size_ = bytes;
        if (!static_cast<Ring*>(r.ptr_)->validate_peer()) {
            r.cleanup();
            throw std::runtime_error("Shared-memory ring header mismatch");
        }
        return r;
    }

    ~SharedMemoryRegion() { cleanup(); }

    SharedMemoryRegion(const SharedMemoryRegion&) = delete;
    SharedMemoryRegion& operator=(const SharedMemoryRegion&) = delete;

    SharedMemoryRegion(SharedMemoryRegion&& other) noexcept
        : ptr_(other.ptr_), size_(other.size_), name_(std::move(other.name_)),
          is_owner_(other.is_owner_)
#if defined(_WIN32)
          , handle_(other.handle_)
#elif defined(__linux__) || defined(__APPLE__)
          , fd_(other.fd_)
#endif
    {
        other.ptr_ = nullptr;
        other.size_ = 0;
        other.is_owner_ = false;
#if defined(_WIN32)
        other.handle_ = nullptr;
#elif defined(__linux__) || defined(__APPLE__)
        other.fd_ = -1;
#endif
    }

    Ring* get() noexcept { return static_cast<Ring*>(ptr_); }
    const Ring* get() const noexcept { return static_cast<const Ring*>(ptr_); }

private:
    SharedMemoryRegion() = default;

    void cleanup() noexcept {
#if defined(_WIN32)
        if (ptr_) {
            UnmapViewOfFile(ptr_);
            ptr_ = nullptr;
        }
        if (handle_) {
            CloseHandle(handle_);
            handle_ = nullptr;
        }
#elif defined(__linux__) || defined(__APPLE__)
        if (ptr_) {
            munmap(ptr_, size_);
            ptr_ = nullptr;
        }
        if (fd_ >= 0) {
            close(fd_);
            fd_ = -1;
        }
        if (is_owner_ && !name_.empty()) {
            shm_unlink(name_.c_str());
        }
#endif
        size_ = 0;
    }

    void* ptr_ = nullptr;
    std::size_t size_ = 0;
    std::string name_;
    bool is_owner_ = false;
#if defined(_WIN32)
    HANDLE handle_ = nullptr;
#elif defined(__linux__) || defined(__APPLE__)
    int fd_ = -1;
#endif
};

} // namespace lfq
