#pragma once

#include "backoff.hpp"
#include "platform.hpp"
#include "spsc_ring_buffer.hpp" // detail::ArrayStorage, RawSlot

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <memory>
#include <type_traits>
#include <utility>

namespace lfq {

// Disruptor-style wait-free Single-Producer Multi-Consumer (SPMC) broadcast ring buffer.
//
// Every consumer receives EVERY published item in strict FIFO order without copying
// items N times: all consumers read the same shared immutable slot until the slowest
// consumer advances past it.
//
// Backpressure: producer tracks `cached_min_tail_` and reloads all consumers' `tail_`
// cursors (`memory_order_acquire`) only when `head - cached_min_tail_ == Capacity`.
// Strict acquire/release/relaxed memory ordering (zero `seq_cst`).
template <typename T,
          std::size_t Capacity,
          std::size_t NumConsumers,
          std::size_t AlignBytes = kCacheLineSize>
class SpmcBroadcastBuffer {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "Capacity must be a power of two >= 2");
    static_assert(NumConsumers >= 1, "NumConsumers must be >= 1");
    static_assert(AlignBytes >= kCacheLineSize && (AlignBytes & (AlignBytes - 1)) == 0,
                  "AlignBytes must be a power of two >= 64");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "T must be nothrow destructible");
    static_assert(std::is_copy_constructible_v<T> || std::is_trivially_copyable_v<T>,
                  "Broadcast readers share immutable slot contents; T must be copyable");

    using Slot = detail::RawSlot<T>;
    static constexpr std::size_t kMask = Capacity - 1;

public:
    SpmcBroadcastBuffer() = default;

    ~SpmcBroadcastBuffer() {
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::size_t tail = min_consumer_tail_relaxed();
            const std::size_t head = prod_.head.load(std::memory_order_relaxed);
            while (tail != head) {
                std::destroy_at(slots_[tail & kMask].ptr());
                ++tail;
            }
        }
    }

    SpmcBroadcastBuffer(const SpmcBroadcastBuffer&) = delete;
    SpmcBroadcastBuffer& operator=(const SpmcBroadcastBuffer&) = delete;
    SpmcBroadcastBuffer(SpmcBroadcastBuffer&&) = delete;
    SpmcBroadcastBuffer& operator=(SpmcBroadcastBuffer&&) = delete;

    static constexpr std::size_t capacity() noexcept { return Capacity; }
    static constexpr std::size_t consumer_count() noexcept { return NumConsumers; }

    // --- Zero-copy producer API ---
    T* try_reserve() noexcept
        requires(std::is_trivially_copyable_v<T> && std::is_default_constructible_v<T>) {
        const std::size_t head = prod_.head.load(std::memory_order_relaxed);
        if (!has_space(head)) {
            return nullptr;
        }
        return std::construct_at(slots_[head & kMask].ptr());
    }

    void commit() noexcept {
        const std::size_t head = prod_.head.load(std::memory_order_relaxed);
        prod_.head.store(head + 1, std::memory_order_release);
    }

    // --- Standard producer API ---
    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>) {
        const std::size_t head = prod_.head.load(std::memory_order_relaxed);
        if (!has_space(head)) {
            return false;
        }
        T* slot_ptr = slots_[head & kMask].ptr();
        if constexpr (!std::is_trivially_destructible_v<T>) {
            if (head >= Capacity) {
                // Destroy the previous occupant only after all consumers passed it.
                std::destroy_at(slot_ptr);
            }
        }
        std::construct_at(slot_ptr, std::forward<Args>(args)...);
        prod_.head.store(head + 1, std::memory_order_release);
        return true;
    }

    bool try_push(const T& item) noexcept(std::is_nothrow_copy_constructible_v<T>) {
        return try_emplace(item);
    }

    // --- Zero-copy consumer API (each consumer thread uses its unique id in [0, NumConsumers)) ---
    const T* try_peek(std::size_t consumer_id) noexcept {
        ConsumerCursor& c = consumers_[consumer_id];
        const std::size_t tail = c.tail.load(std::memory_order_relaxed);
        if (tail == c.cached_head) {
            c.cached_head = prod_.head.load(std::memory_order_acquire);
            if (tail == c.cached_head) {
                return nullptr;
            }
        }
        return slots_[tail & kMask].ptr();
    }

    void consume(std::size_t consumer_id) noexcept {
        ConsumerCursor& c = consumers_[consumer_id];
        const std::size_t tail = c.tail.load(std::memory_order_relaxed);
        c.tail.store(tail + 1, std::memory_order_release);
    }

    bool try_pop(std::size_t consumer_id, T& out) noexcept(
        std::is_nothrow_copy_assignable_v<T>) {
        const T* slot_ptr = try_peek(consumer_id);
        if (!slot_ptr) {
            return false;
        }
        out = *slot_ptr;
        consume(consumer_id);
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
    void pop_spin(std::size_t consumer_id, T& out, Backoff backoff = {}) noexcept(
        std::is_nothrow_copy_assignable_v<T>) {
        while (!try_pop(consumer_id, out)) {
            backoff();
        }
    }

    std::size_t size_approx(std::size_t consumer_id) const noexcept {
        return prod_.head.load(std::memory_order_relaxed) -
               consumers_[consumer_id].tail.load(std::memory_order_relaxed);
    }

private:
    bool has_space(std::size_t head) noexcept {
        if (head - prod_.cached_min_tail == Capacity) {
            std::size_t min_t = consumers_[0].tail.load(std::memory_order_acquire);
            for (std::size_t i = 1; i < NumConsumers; ++i) {
                const std::size_t t = consumers_[i].tail.load(std::memory_order_acquire);
                // Unsigned wraparound-safe min relative to `head`.
                if (head - t > head - min_t) {
                    min_t = t;
                }
            }
            prod_.cached_min_tail = min_t;
            if (head - min_t == Capacity) {
                return false;
            }
        }
        return true;
    }

    std::size_t min_consumer_tail_relaxed() const noexcept {
        const std::size_t head = prod_.head.load(std::memory_order_relaxed);
        std::size_t min_t = consumers_[0].tail.load(std::memory_order_relaxed);
        for (std::size_t i = 1; i < NumConsumers; ++i) {
            const std::size_t t = consumers_[i].tail.load(std::memory_order_relaxed);
            if (head - t > head - min_t) {
                min_t = t;
            }
        }
        return min_t;
    }

    struct alignas(AlignBytes) ProducerState {
        std::atomic<std::size_t> head{0};
        std::size_t cached_min_tail{0};
    };

    struct alignas(AlignBytes) ConsumerCursor {
        std::atomic<std::size_t> tail{0};
        std::size_t cached_head{0};
    };

    detail::ArrayStorage<Slot, Capacity, false, AlignBytes> slots_{};
    ProducerState prod_{};
    std::array<ConsumerCursor, NumConsumers> consumers_{};
};

} // namespace lfq
