#pragma once

#include "backoff.hpp"
#include "platform.hpp"
#include "spsc_ring_buffer.hpp" // detail::ArrayStorage

#include <atomic>
#include <cstddef>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace lfq {

// Wait-free SPSC ring buffer with cache-line co-located per-slot sequence counters.
//
// Co-locating `sequence` and payload `T` inside each `AlignBytes`-aligned `Cell`
// reduces ping-pong to 1 cross-core cache-line transfer per hop and eliminates the
// shared `head_` / `tail_` coherency hotspot — with zero CAS and zero batching.
//
// Strict acquire/release/relaxed memory ordering (zero `seq_cst`).
template <typename T,
          std::size_t Capacity,
          std::size_t AlignBytes = kCacheLineSize,
          bool InlineStorage = false>
class SpscSeqRingBuffer {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "SpscSeqRingBuffer Capacity must be a power of two >= 2");
    static_assert(AlignBytes >= kCacheLineSize && (AlignBytes & (AlignBytes - 1)) == 0,
                  "AlignBytes must be a power of two >= 64");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "T must be nothrow destructible");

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

    static constexpr std::size_t kMask = Capacity - 1;

public:
    SpscSeqRingBuffer() {
        for (std::size_t i = 0; i < Capacity; ++i) {
            if constexpr (!InlineStorage) {
                std::construct_at(&cells_[i]);
            }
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
        if constexpr (!InlineStorage) {
            for (std::size_t i = 0; i < Capacity; ++i) {
                std::destroy_at(&cells_[i]);
            }
        }
    }

    SpscSeqRingBuffer(const SpscSeqRingBuffer&) = delete;
    SpscSeqRingBuffer& operator=(const SpscSeqRingBuffer&) = delete;
    SpscSeqRingBuffer(SpscSeqRingBuffer&&) = delete;
    SpscSeqRingBuffer& operator=(SpscSeqRingBuffer&&) = delete;

    static constexpr std::size_t capacity() noexcept { return Capacity; }

    // --- Zero-copy producer API (single producer thread only) ---
    T* try_reserve() noexcept
        requires(std::is_trivially_copyable_v<T> && std::is_default_constructible_v<T>) {
        const std::size_t head = head_.value.load(std::memory_order_relaxed);
        Cell& cell = cells_[head & kMask];
        if (cell.sequence.load(std::memory_order_acquire) != head) {
            return nullptr;
        }
        return std::construct_at(cell.ptr());
    }

    void commit() noexcept {
        const std::size_t head = head_.value.load(std::memory_order_relaxed);
        Cell& cell = cells_[head & kMask];
        cell.sequence.store(head + 1, std::memory_order_release);
        head_.value.store(head + 1, std::memory_order_relaxed);
    }

    // --- Standard producer API ---
    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>) {
        const std::size_t head = head_.value.load(std::memory_order_relaxed);
        Cell& cell = cells_[head & kMask];
        if (cell.sequence.load(std::memory_order_acquire) != head) {
            return false;
        }
        std::construct_at(cell.ptr(), std::forward<Args>(args)...);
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

    // --- Zero-copy consumer API (single consumer thread only) ---
    T* try_peek() noexcept {
        const std::size_t tail = tail_.value.load(std::memory_order_relaxed);
        Cell& cell = cells_[tail & kMask];
        if (cell.sequence.load(std::memory_order_acquire) != tail + 1) {
            return nullptr;
        }
        return cell.ptr();
    }

    void consume() noexcept {
        const std::size_t tail = tail_.value.load(std::memory_order_relaxed);
        Cell& cell = cells_[tail & kMask];
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::destroy_at(cell.ptr());
        }
        cell.sequence.store(tail + Capacity, std::memory_order_release);
        tail_.value.store(tail + 1, std::memory_order_relaxed);
    }

    // --- Standard consumer API ---
    bool try_pop(T& out) noexcept(std::is_nothrow_move_assignable_v<T>) {
        T* slot_ptr = try_peek();
        if (!slot_ptr) {
            return false;
        }
        out = std::move(*slot_ptr);
        consume();
        return true;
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
        const std::size_t h = head_.value.load(std::memory_order_relaxed);
        const std::size_t t = tail_.value.load(std::memory_order_relaxed);
        const std::ptrdiff_t diff = static_cast<std::ptrdiff_t>(h - t);
        return diff > 0 ? static_cast<std::size_t>(diff) : 0;
    }

    bool empty_approx() const noexcept { return size_approx() == 0; }

private:
    detail::ArrayStorage<Cell, Capacity, InlineStorage, AlignBytes> cells_{};
    PaddedIndex head_{};
    PaddedIndex tail_{};
};

} // namespace lfq
