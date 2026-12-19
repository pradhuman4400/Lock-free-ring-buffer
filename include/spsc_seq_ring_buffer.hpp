#pragma once

#include "platform.hpp"
#include "spsc_ring_buffer.hpp" // detail::allocate_aligned_array, deallocate_aligned_array

#include <atomic>
#include <cstddef>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace lfq {

// Wait-free SPSC ring buffer with cache-line co-located per-slot sequence counters.
//
// Motivation (vs. classic head/tail SpscRingBuffer):
// - Classic SPSC places `head_`, `tail_`, and `slots_[i]` on separate cache lines.
//   In ping-pong, each message triggers 2 cross-core cache-line transfers (index + payload).
//   In streaming, the producer continuously dirties the single `head_` cache line that
//   the consumer polls on empty, amplifying coherency bounces.
// - Co-locating `sequence` and the payload `T` inside each 64-byte `Cell` reduces
//   ping-pong to 1 cross-core cache-line transfer per hop and eliminates the shared
//   `head_` / `tail_` coherency hotspot — with zero CAS instructions and zero batching.
//
// Strict acquire/release/relaxed memory ordering (zero `seq_cst`).
template <typename T, std::size_t Capacity>
class SpscSeqRingBuffer {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "SpscSeqRingBuffer Capacity must be a power of two >= 2");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "T must be nothrow destructible");

    struct alignas(kCacheLineSize) Cell {
        std::atomic<std::size_t> sequence{0};
        alignas(T) std::byte storage[sizeof(T)];

        T* ptr() noexcept {
            return std::launder(reinterpret_cast<T*>(storage));
        }
    };

    struct alignas(kCacheLineSize) PaddedIndex {
        std::atomic<std::size_t> value{0};
    };

    static constexpr std::size_t kMask = Capacity - 1;

public:
    SpscSeqRingBuffer()
        : cells_(detail::allocate_aligned_array<Cell>(Capacity)) {
        for (std::size_t i = 0; i < Capacity; ++i) {
            std::construct_at(&cells_[i]);
            cells_[i].sequence.store(i, std::memory_order_relaxed);
        }
    }

    ~SpscSeqRingBuffer() {
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::size_t pos = tail_.value.load(std::memory_order_relaxed);
            const std::size_t end = head_.value.load(std::memory_order_relaxed);
            while (static_cast<std::ptrdiff_t>(end - pos) > 0) {
                Cell& cell = cells_[pos & kMask];
                if (cell.sequence.load(std::memory_order_relaxed) == pos + 1) {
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

    SpscSeqRingBuffer(const SpscSeqRingBuffer&) = delete;
    SpscSeqRingBuffer& operator=(const SpscSeqRingBuffer&) = delete;
    SpscSeqRingBuffer(SpscSeqRingBuffer&&) = delete;
    SpscSeqRingBuffer& operator=(SpscSeqRingBuffer&&) = delete;

    static constexpr std::size_t capacity() noexcept { return Capacity; }

    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>) {
        // Only the producer modifies head_, so relaxed load is exact and local.
        const std::size_t head = head_.value.load(std::memory_order_relaxed);
        Cell& cell = cells_[head & kMask];
        // Acquire pairs with the consumer's release store `head` (= prev_tail + Capacity).
        if (cell.sequence.load(std::memory_order_acquire) != head) {
            return false;
        }
        std::construct_at(cell.ptr(), std::forward<Args>(args)...);
        // Release publishes both the payload and slot ownership on the SAME cache line.
        cell.sequence.store(head + 1, std::memory_order_release);
        head_.value.store(head + 1, std::memory_order_relaxed);
        return true;
    }

    bool try_push(const T& item) noexcept(std::is_nothrow_copy_constructible_v<T>) {
        return try_emplace(item);
    }

    bool try_push(T&& item) noexcept(std::is_nothrow_move_constructible_v<T>) {
        return try_emplace(std::move(item));
    }

    bool try_pop(T& out) noexcept(std::is_nothrow_move_assignable_v<T>) {
        // Only the consumer modifies tail_, so relaxed load is exact and local.
        const std::size_t tail = tail_.value.load(std::memory_order_relaxed);
        Cell& cell = cells_[tail & kMask];
        // Acquire pairs with the producer's release store `tail + 1`.
        if (cell.sequence.load(std::memory_order_acquire) != tail + 1) {
            return false;
        }
        out = std::move(*cell.ptr());
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::destroy_at(cell.ptr());
        }
        // Release frees the slot for the producer on lap `tail + Capacity`.
        cell.sequence.store(tail + Capacity, std::memory_order_release);
        tail_.value.store(tail + 1, std::memory_order_relaxed);
        return true;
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
        const std::size_t h = head_.value.load(std::memory_order_relaxed);
        const std::size_t t = tail_.value.load(std::memory_order_relaxed);
        const std::ptrdiff_t diff = static_cast<std::ptrdiff_t>(h - t);
        return diff > 0 ? static_cast<std::size_t>(diff) : 0;
    }

    bool empty_approx() const noexcept { return size_approx() == 0; }

private:
    Cell* cells_ = nullptr;
    PaddedIndex head_{};
    PaddedIndex tail_{};
};

} // namespace lfq
