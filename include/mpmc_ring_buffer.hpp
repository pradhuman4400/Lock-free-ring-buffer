#pragma once

#include "backoff.hpp"
#include "platform.hpp"
#include "spsc_ring_buffer.hpp" // detail::allocate_aligned_array, deallocate_aligned_array

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace lfq {

namespace detail {

template <typename T, bool PadCells, std::size_t AlignBytes>
struct MpmcCell;

// Padded cell isolates each slot's sequence atomic + payload on its own `AlignBytes`-byte
// boundary (64B cache line or 128B for Intel L2 spatial-prefetcher pairs).
template <typename T, std::size_t AlignBytes>
struct alignas(AlignBytes) MpmcCell<T, true, AlignBytes> {
    std::atomic<std::size_t> sequence{0};
    alignas(T) std::byte storage[sizeof(T)];

    T* ptr() noexcept {
        return std::launder(reinterpret_cast<T*>(storage));
    }
};

template <typename T, std::size_t AlignBytes>
struct MpmcCell<T, false, AlignBytes> {
    std::atomic<std::size_t> sequence{0};
    alignas(T) std::byte storage[sizeof(T)];

    T* ptr() noexcept {
        return std::launder(reinterpret_cast<T*>(storage));
    }
};

} // namespace detail

// Bounded lock-free Multi-Producer Multi-Consumer (MPMC) ring buffer
// based on Dmitry Vyukov's per-slot sequence-number algorithm.
//
// Strict acquire/release/relaxed memory ordering (zero `seq_cst`).
// Supports configurable `AlignBytes` (64B vs 128B) to evaluate adjacent-line prefetching.
template <typename T,
          std::size_t Capacity,
          bool PadCells = true,
          std::size_t AlignBytes = kCacheLineSize>
class MpmcRingBuffer {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "MpmcRingBuffer Capacity must be a power of two >= 2");
    static_assert(AlignBytes >= kCacheLineSize && (AlignBytes & (AlignBytes - 1)) == 0,
                  "AlignBytes must be a power of two >= 64");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "T must be nothrow destructible");

    using Cell = detail::MpmcCell<T, PadCells, AlignBytes>;
    static constexpr std::size_t kMask = Capacity - 1;

public:
    MpmcRingBuffer()
        : cells_(detail::allocate_aligned_array<Cell>(Capacity, AlignBytes)) {
        for (std::size_t i = 0; i < Capacity; ++i) {
            std::construct_at(&cells_[i]);
            cells_[i].sequence.store(i, std::memory_order_relaxed);
        }
    }

    ~MpmcRingBuffer() {
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::size_t pos = dequeue_pos_.value.load(std::memory_order_relaxed);
            const std::size_t end = enqueue_pos_.value.load(std::memory_order_relaxed);
            while (static_cast<std::ptrdiff_t>(end - pos) > 0) {
                Cell& cell = cells_[pos & kMask];
                const std::size_t seq = cell.sequence.load(std::memory_order_relaxed);
                if (static_cast<std::ptrdiff_t>(seq - (pos + 1)) == 0) {
                    std::destroy_at(cell.ptr());
                }
                ++pos;
            }
        }
        for (std::size_t i = 0; i < Capacity; ++i) {
            std::destroy_at(&cells_[i]);
        }
        detail::deallocate_aligned_array(cells_, AlignBytes);
    }

    MpmcRingBuffer(const MpmcRingBuffer&) = delete;
    MpmcRingBuffer& operator=(const MpmcRingBuffer&) = delete;
    MpmcRingBuffer(MpmcRingBuffer&&) = delete;
    MpmcRingBuffer& operator=(MpmcRingBuffer&&) = delete;

    static constexpr std::size_t capacity() noexcept { return Capacity; }

    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>) {
        std::size_t pos = enqueue_pos_.value.load(std::memory_order_relaxed);
        for (;;) {
            Cell& cell = cells_[pos & kMask];
            const std::size_t seq = cell.sequence.load(std::memory_order_acquire);
            const std::ptrdiff_t dif = static_cast<std::ptrdiff_t>(seq - pos);

            if (dif == 0) {
                if (enqueue_pos_.value.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_relaxed,
                        std::memory_order_relaxed)) {
                    std::construct_at(cell.ptr(), std::forward<Args>(args)...);
                    cell.sequence.store(pos + 1, std::memory_order_release);
                    return true;
                }
            } else if (dif < 0) {
                return false; // full
            } else {
                pos = enqueue_pos_.value.load(std::memory_order_relaxed);
            }
        }
    }

    bool try_push(const T& item) noexcept(std::is_nothrow_copy_constructible_v<T>) {
        return try_emplace(item);
    }

    bool try_push(T&& item) noexcept(std::is_nothrow_move_constructible_v<T>) {
        return try_emplace(std::move(item));
    }

    bool try_pop(T& out) noexcept(std::is_nothrow_move_assignable_v<T>) {
        std::size_t pos = dequeue_pos_.value.load(std::memory_order_relaxed);
        for (;;) {
            Cell& cell = cells_[pos & kMask];
            const std::size_t seq = cell.sequence.load(std::memory_order_acquire);
            const std::ptrdiff_t dif = static_cast<std::ptrdiff_t>(seq - (pos + 1));

            if (dif == 0) {
                if (dequeue_pos_.value.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_relaxed,
                        std::memory_order_relaxed)) {
                    out = std::move(*cell.ptr());
                    if constexpr (!std::is_trivially_destructible_v<T>) {
                        std::destroy_at(cell.ptr());
                    }
                    cell.sequence.store(pos + Capacity, std::memory_order_release);
                    return true;
                }
            } else if (dif < 0) {
                return false; // empty
            } else {
                pos = dequeue_pos_.value.load(std::memory_order_relaxed);
            }
        }
    }

    template <typename Backoff = PauseBackoff>
    void push_spin(const T& item, Backoff backoff = {}) noexcept(
        std::is_nothrow_copy_constructible_v<T>) {
        while (!try_push(item)) {
            backoff();
        }
    }

    template <typename Backoff = PauseBackoff>
    void push_spin(T&& item, Backoff backoff = {}) noexcept(
        std::is_nothrow_move_constructible_v<T>) {
        while (!try_push(std::move(item))) {
            backoff();
        }
    }

    template <typename Backoff = PauseBackoff>
    void pop_spin(T& out, Backoff backoff = {}) noexcept(
        std::is_nothrow_move_assignable_v<T>) {
        while (!try_pop(out)) {
            backoff();
        }
    }

    std::size_t size_approx() const noexcept {
        const std::size_t enq = enqueue_pos_.value.load(std::memory_order_relaxed);
        const std::size_t deq = dequeue_pos_.value.load(std::memory_order_relaxed);
        const std::ptrdiff_t diff = static_cast<std::ptrdiff_t>(enq - deq);
        return diff > 0 ? static_cast<std::size_t>(diff) : 0;
    }

    bool empty_approx() const noexcept { return size_approx() == 0; }

private:
    struct alignas(AlignBytes) PaddedAtomic {
        std::atomic<std::size_t> value{0};
    };

    Cell* cells_ = nullptr;
    PaddedAtomic enqueue_pos_{};
    PaddedAtomic dequeue_pos_{};
};

} // namespace lfq
