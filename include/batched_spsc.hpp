#pragma once

#include "backoff.hpp"
#include "platform.hpp"
#include "spsc_ring_buffer.hpp" // detail::ArrayStorage, RawSlot

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <memory>
#include <type_traits>
#include <utility>

namespace lfq {

// Batched classic SPSC ring buffer trading publish/tail latency for lower
// cross-core coherence traffic on `head_` / `tail_`.
//
// - Producer advances a thread-local `local_head` and publishes `head_` with
//   `memory_order_release` only every `BatchSize` items (or on `flush_producer()`).
// - Consumer advances a thread-local `local_tail` and publishes `tail_` with
//   `memory_order_release` only every `BatchSize` items (or on `flush_consumer()`).
// - Also provides bulk `try_push_batch` / `try_pop_batch` helpers.
//
// Strict acquire/release/relaxed memory ordering (zero `seq_cst`).
template <typename T,
          std::size_t Capacity,
          std::size_t BatchSize = 64,
          std::size_t AlignBytes = kCacheLineSize,
          bool InlineStorage = false>
class BatchedSpscRingBuffer {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "Capacity must be a power of two >= 2");
    static_assert(BatchSize >= 1 && (BatchSize & (BatchSize - 1)) == 0 &&
                      BatchSize <= Capacity,
                  "BatchSize must be a power of two in [1, Capacity]");
    static_assert(AlignBytes >= kCacheLineSize && (AlignBytes & (AlignBytes - 1)) == 0,
                  "AlignBytes must be a power of two >= 64");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "T must be nothrow destructible");

    using Slot = detail::RawSlot<T>;
    static constexpr std::size_t kMask = Capacity - 1;
    static constexpr std::size_t kBatchMask = BatchSize - 1;

public:
    BatchedSpscRingBuffer() = default;

    ~BatchedSpscRingBuffer() {
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::size_t tail = cons_.tail.load(std::memory_order_relaxed);
            const std::size_t head = prod_.head.load(std::memory_order_relaxed);
            while (tail != head) {
                std::destroy_at(slots_[tail & kMask].ptr());
                ++tail;
            }
        }
    }

    BatchedSpscRingBuffer(const BatchedSpscRingBuffer&) = delete;
    BatchedSpscRingBuffer& operator=(const BatchedSpscRingBuffer&) = delete;
    BatchedSpscRingBuffer(BatchedSpscRingBuffer&&) = delete;
    BatchedSpscRingBuffer& operator=(BatchedSpscRingBuffer&&) = delete;

    static constexpr std::size_t capacity() noexcept { return Capacity; }
    static constexpr std::size_t batch_size() noexcept { return BatchSize; }

    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>) {
        const std::size_t h = prod_.local_head;
        if (h - prod_.cached_tail == Capacity) {
            prod_.cached_tail = cons_.tail.load(std::memory_order_acquire);
            if (h - prod_.cached_tail == Capacity) {
                // Flush pending items so a slow/empty consumer can make progress.
                flush_producer();
                return false;
            }
        }
        std::construct_at(slots_[h & kMask].ptr(), std::forward<Args>(args)...);
        const std::size_t next = h + 1;
        prod_.local_head = next;
        if ((next & kBatchMask) == 0) {
            prod_.head.store(next, std::memory_order_release);
        }
        return true;
    }

    bool try_push(const T& item) noexcept(std::is_nothrow_copy_constructible_v<T>) {
        return try_emplace(item);
    }

    bool try_push(T&& item) noexcept(std::is_nothrow_move_constructible_v<T>) {
        return try_emplace(std::move(item));
    }

    // Publishes any unflushed producer writes. Must be called when a burst ends.
    void flush_producer() noexcept {
        if (prod_.head.load(std::memory_order_relaxed) != prod_.local_head) {
            prod_.head.store(prod_.local_head, std::memory_order_release);
        }
    }

    bool try_pop(T& out) noexcept(std::is_nothrow_move_assignable_v<T>) {
        const std::size_t t = cons_.local_tail;
        if (t == cons_.cached_head) {
            cons_.cached_head = prod_.head.load(std::memory_order_acquire);
            if (t == cons_.cached_head) {
                flush_consumer();
                return false;
            }
        }
        T* slot_ptr = slots_[t & kMask].ptr();
        out = std::move(*slot_ptr);
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::destroy_at(slot_ptr);
        }
        const std::size_t next = t + 1;
        cons_.local_tail = next;
        if ((next & kBatchMask) == 0) {
            cons_.tail.store(next, std::memory_order_release);
        }
        return true;
    }

    // Publishes any unflushed consumer frees so the producer can reclaim slots.
    void flush_consumer() noexcept {
        if (cons_.tail.load(std::memory_order_relaxed) != cons_.local_tail) {
            cons_.tail.store(cons_.local_tail, std::memory_order_release);
        }
    }

    // Bulk push: publishes once after writing up to `count` contiguous elements.
    std::size_t try_push_batch(const T* items, std::size_t count) noexcept(
        std::is_nothrow_copy_constructible_v<T>) {
        if (count == 0) return 0;
        const std::size_t h = prod_.local_head;
        std::size_t free_slots = Capacity - (h - prod_.cached_tail);
        if (free_slots == 0) {
            prod_.cached_tail = cons_.tail.load(std::memory_order_acquire);
            free_slots = Capacity - (h - prod_.cached_tail);
            if (free_slots == 0) return 0;
        }
        const std::size_t n = std::min(count, free_slots);
        for (std::size_t i = 0; i < n; ++i) {
            std::construct_at(slots_[(h + i) & kMask].ptr(), items[i]);
        }
        prod_.local_head = h + n;
        prod_.head.store(prod_.local_head, std::memory_order_release);
        return n;
    }

    // Bulk pop: releases once after reading up to `max_count` elements.
    std::size_t try_pop_batch(T* out, std::size_t max_count) noexcept(
        std::is_nothrow_move_assignable_v<T>) {
        if (max_count == 0) return 0;
        const std::size_t t = cons_.local_tail;
        std::size_t avail = cons_.cached_head - t;
        if (avail == 0) {
            cons_.cached_head = prod_.head.load(std::memory_order_acquire);
            avail = cons_.cached_head - t;
            if (avail == 0) return 0;
        }
        const std::size_t n = std::min(max_count, avail);
        for (std::size_t i = 0; i < n; ++i) {
            T* slot_ptr = slots_[(t + i) & kMask].ptr();
            out[i] = std::move(*slot_ptr);
            if constexpr (!std::is_trivially_destructible_v<T>) {
                std::destroy_at(slot_ptr);
            }
        }
        cons_.local_tail = t + n;
        cons_.tail.store(cons_.local_tail, std::memory_order_release);
        return n;
    }

    template <typename Backoff = PauseBackoff>
    void push_spin(const T& item, Backoff backoff = {}) noexcept(
        std::is_nothrow_copy_constructible_v<T>) {
        while (!try_push(item)) {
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
        return prod_.head.load(std::memory_order_relaxed) -
               cons_.tail.load(std::memory_order_relaxed);
    }

    bool empty_approx() const noexcept { return size_approx() == 0; }

private:
    struct alignas(AlignBytes) ProducerState {
        std::atomic<std::size_t> head{0};
        std::size_t local_head{0};
        std::size_t cached_tail{0};
    };

    struct alignas(AlignBytes) ConsumerState {
        std::atomic<std::size_t> tail{0};
        std::size_t local_tail{0};
        std::size_t cached_head{0};
    };

    detail::ArrayStorage<Slot, Capacity, InlineStorage, AlignBytes> slots_{};
    ProducerState prod_{};
    ConsumerState cons_{};
};

} // namespace lfq
