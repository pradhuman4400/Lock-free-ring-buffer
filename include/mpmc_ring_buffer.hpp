#pragma once

#include "platform.hpp"
#include "spsc_ring_buffer.hpp" // detail::allocate_aligned_array, etc.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace lfq {

namespace detail {

template <typename T, bool PadCells>
struct MpmcCell;

// Padded cell isolates each slot's sequence atomic + payload on its own 64B cache line
// (or multiple of 64B for large T) to prevent inter-slot false sharing across threads.
template <typename T>
struct alignas(kCacheLineSize) MpmcCell<T, true> {
    std::atomic<std::size_t> sequence{0};
    alignas(T) std::byte storage[sizeof(T)];

    T* ptr() noexcept {
        return std::launder(reinterpret_cast<T*>(storage));
    }
};

template <typename T>
struct MpmcCell<T, false> {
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
// Properties:
// - Power-of-two capacity with bitmask indexing (`pos & (Capacity - 1)`).
// - Per-slot `sequence` counter coordinates ownership without locks or ABA hazards.
// - Strict acquire/release/relaxed memory ordering (zero `seq_cst`).
// - `enqueue_pos_` and `dequeue_pos_` isolated on separate 64-byte cache lines.
// - Optional `PadCells` isolates adjacent slots from inter-slot false sharing.
//
// Note on progress: Lock-free (wait-free per-step progress under uncontended CAS),
// not wait-free; under heavy contention producers/consumers compete via CAS on
// enqueue_pos_ / dequeue_pos_.
template <typename T, std::size_t Capacity, bool PadCells = true>
class MpmcRingBuffer {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "MpmcRingBuffer Capacity must be a power of two >= 2");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "T must be nothrow destructible");

    using Cell = detail::MpmcCell<T, PadCells>;
    static constexpr std::size_t kMask = Capacity - 1;

public:
    MpmcRingBuffer()
        : cells_(detail::allocate_aligned_array<Cell>(Capacity)) {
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
        detail::deallocate_aligned_array(cells_);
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
            // Acquire pairs with the consumer's release store `pos + Capacity`,
            // ensuring the previous occupant's read/destroy completes before reuse.
            const std::size_t seq = cell.sequence.load(std::memory_order_acquire);
            const std::ptrdiff_t dif = static_cast<std::ptrdiff_t>(seq - pos);

            if (dif == 0) {
                // Claim slot `pos`. Relaxed suffices because sequence acquire/release
                // establishes the happens-before edge for slot data visibility.
                if (enqueue_pos_.value.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_relaxed,
                        std::memory_order_relaxed)) {
                    std::construct_at(cell.ptr(), std::forward<Args>(args)...);
                    // Release publishes the constructed item to the consumer waiting for pos + 1.
                    cell.sequence.store(pos + 1, std::memory_order_release);
                    return true;
                }
            } else if (dif < 0) {
                return false; // Queue is full (slot still awaits consumer).
            } else {
                // Another producer advanced enqueue_pos_; refresh and retry.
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
            // Acquire pairs with the producer's release store `pos + 1`,
            // ensuring the producer's slot construction is visible before we read.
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
                    // Release marks this slot ready for the producer on lap `pos + Capacity`.
                    cell.sequence.store(pos + Capacity, std::memory_order_release);
                    return true;
                }
            } else if (dif < 0) {
                return false; // Queue is empty (slot not yet published by producer).
            } else {
                // Another consumer advanced dequeue_pos_; refresh and retry.
                pos = dequeue_pos_.value.load(std::memory_order_relaxed);
            }
        }
    }

    void push_spin(const T& item) noexcept(std::is_nothrow_copy_constructible_v<T>) {
        while (!try_push(item)) {
            cpu_relax();
        }
    }

    void push_spin(T&& item) noexcept(std::is_nothrow_move_constructible_v<T>) {
        while (!try_push(std::move(item))) {
            cpu_relax();
        }
    }

    void pop_spin(T& out) noexcept(std::is_nothrow_move_assignable_v<T>) {
        while (!try_pop(out)) {
            cpu_relax();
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
    struct alignas(kCacheLineSize) PaddedAtomic {
        std::atomic<std::size_t> value{0};
    };

    Cell* cells_ = nullptr;
    PaddedAtomic enqueue_pos_{};
    PaddedAtomic dequeue_pos_{};
};

} // namespace lfq
