#pragma once

#include "platform.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace lfq {

namespace detail {

// Cache-line layout selector for ablation benchmarks:
// - PadIndices == true:  separates producer-written and consumer-written state
//                        onto distinct 64-byte cache lines (eliminates false sharing).
// - PadIndices == false: packs head/tail tightly together on the same cache line
//                        to expose coherency-traffic / false-sharing penalties.
template <bool PadIndices>
struct SpscIndexStorage;

template <>
struct SpscIndexStorage<true> {
    struct alignas(kCacheLineSize) ProducerState {
        std::atomic<std::size_t> head{0};
        // Local shadow of tail_ (only accessed by producer; conservative lower bound).
        std::size_t cached_tail{0};
    };

    struct alignas(kCacheLineSize) ConsumerState {
        std::atomic<std::size_t> tail{0};
        // Local shadow of head_ (only accessed by consumer; conservative lower bound).
        std::size_t cached_head{0};
    };

    ProducerState prod{};
    ConsumerState cons{};
};

template <>
struct SpscIndexStorage<false> {
    struct ProducerState {
        std::atomic<std::size_t> head{0};
    };
    struct ConsumerState {
        std::atomic<std::size_t> tail{0};
    };

    // Deliberately adjacent (no alignas(64) padding) for false-sharing comparison.
    ProducerState prod{};
    ConsumerState cons{};
    std::size_t cached_tail{0};
    std::size_t cached_head{0};
};

// Raw aligned storage slot so T need not be default-constructible.
template <typename T>
struct alignas(T) RawSlot {
    std::byte storage[sizeof(T)];

    T* ptr() noexcept {
        return std::launder(reinterpret_cast<T*>(storage));
    }
    const T* ptr() const noexcept {
        return std::launder(reinterpret_cast<const T*>(storage));
    }
};

template <typename T>
T* allocate_aligned_array(std::size_t count) {
    const std::size_t align = std::max(kCacheLineSize, alignof(T));
    void* mem = ::operator new(sizeof(T) * count, std::align_val_t{align});
    return static_cast<T*>(mem);
}

template <typename T>
void deallocate_aligned_array(T* ptr) noexcept {
    if (!ptr) return;
    const std::size_t align = std::max(kCacheLineSize, alignof(T));
    ::operator delete(ptr, std::align_val_t{align});
}

} // namespace detail

// Bounded wait-free Single-Producer Single-Consumer (SPSC) ring buffer.
//
// Properties:
// - Power-of-two capacity with bitmask wrap (`idx & (Capacity - 1)`).
// - Monotonic free-running indices (all `Capacity` slots usable; no wasted sentinel).
// - Strict acquire/release/relaxed memory ordering (zero `seq_cst`).
// - Optional `alignas(64)` separation of producer and consumer cache lines.
// - Optional cached local shadows of the opposite index to avoid cross-core
//   cache-line reads on every push/pop.
// - Backing buffer is allocated once at construction (64B-aligned) to support
//   large capacities without overflowing thread stacks; hot path is allocation-free.
template <typename T,
          std::size_t Capacity,
          bool PadIndices = true,
          bool UseCachedShadows = true>
class SpscRingBuffer {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "SpscRingBuffer Capacity must be a power of two >= 2");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "T must be nothrow destructible");

    using Slot = detail::RawSlot<T>;
    using IndexStorage = detail::SpscIndexStorage<PadIndices>;

    static constexpr std::size_t kMask = Capacity - 1;

public:
    SpscRingBuffer()
        : slots_(detail::allocate_aligned_array<Slot>(Capacity)) {
        if constexpr (PadIndices) {
            static_assert(sizeof(typename IndexStorage::ProducerState) >= kCacheLineSize,
                          "ProducerState must occupy its own cache line");
            static_assert(sizeof(typename IndexStorage::ConsumerState) >= kCacheLineSize,
                          "ConsumerState must occupy its own cache line");
        }
    }

    ~SpscRingBuffer() {
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::size_t tail = idx_.cons.tail.load(std::memory_order_relaxed);
            const std::size_t head = idx_.prod.head.load(std::memory_order_relaxed);
            while (tail != head) {
                std::destroy_at(slots_[tail & kMask].ptr());
                ++tail;
            }
        }
        detail::deallocate_aligned_array(slots_);
    }

    SpscRingBuffer(const SpscRingBuffer&) = delete;
    SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;
    SpscRingBuffer(SpscRingBuffer&&) = delete;
    SpscRingBuffer& operator=(SpscRingBuffer&&) = delete;

    static constexpr std::size_t capacity() noexcept { return Capacity; }

    // Producer thread only. Constructs T in-place if space is available.
    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>) {
        // Only the producer modifies head_, so relaxed load is exact and local.
        const std::size_t head = idx_.prod.head.load(std::memory_order_relaxed);

        if constexpr (UseCachedShadows) {
            std::size_t& cached_tail = producer_cached_tail();
            if (head - cached_tail == Capacity) {
                // Reload consumer's tail_ with acquire to observe its prior slot reads/destroys.
                cached_tail = idx_.cons.tail.load(std::memory_order_acquire);
                if (head - cached_tail == Capacity) {
                    return false;
                }
            }
        } else {
            const std::size_t tail = idx_.cons.tail.load(std::memory_order_acquire);
            if (head - tail == Capacity) {
                return false;
            }
        }

        std::construct_at(slots_[head & kMask].ptr(), std::forward<Args>(args)...);

        // Release publishes both the constructed slot contents and the new head_.
        idx_.prod.head.store(head + 1, std::memory_order_release);
        return true;
    }

    bool try_push(const T& item) noexcept(std::is_nothrow_copy_constructible_v<T>) {
        return try_emplace(item);
    }

    bool try_push(T&& item) noexcept(std::is_nothrow_move_constructible_v<T>) {
        return try_emplace(std::move(item));
    }

    // Consumer thread only. Moves oldest item into `out` if non-empty.
    bool try_pop(T& out) noexcept(std::is_nothrow_move_assignable_v<T>) {
        // Only the consumer modifies tail_, so relaxed load is exact and local.
        const std::size_t tail = idx_.cons.tail.load(std::memory_order_relaxed);

        if constexpr (UseCachedShadows) {
            std::size_t& cached_head = consumer_cached_head();
            if (tail == cached_head) {
                // Reload producer's head_ with acquire to observe its prior slot writes.
                cached_head = idx_.prod.head.load(std::memory_order_acquire);
                if (tail == cached_head) {
                    return false;
                }
            }
        } else {
            const std::size_t head = idx_.prod.head.load(std::memory_order_acquire);
            if (tail == head) {
                return false;
            }
        }

        T* slot_ptr = slots_[tail & kMask].ptr();
        out = std::move(*slot_ptr);
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::destroy_at(slot_ptr);
        }

        // Release ensures slot read/destroy happens-before producer reuses this slot.
        idx_.cons.tail.store(tail + 1, std::memory_order_release);
        return true;
    }

    // Convenience spinning helpers (producer/consumer threads only).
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

    // Approximate telemetry snapshot (non-linearizable across threads).
    std::size_t size_approx() const noexcept {
        const std::size_t head = idx_.prod.head.load(std::memory_order_relaxed);
        const std::size_t tail = idx_.cons.tail.load(std::memory_order_relaxed);
        return head - tail;
    }

    bool empty_approx() const noexcept { return size_approx() == 0; }

private:
    std::size_t& producer_cached_tail() noexcept {
        if constexpr (PadIndices) {
            return idx_.prod.cached_tail;
        } else {
            return idx_.cached_tail;
        }
    }

    std::size_t& consumer_cached_head() noexcept {
        if constexpr (PadIndices) {
            return idx_.cons.cached_head;
        } else {
            return idx_.cached_head;
        }
    }

    // Immutable after construction; kept on its own cache line when padded so
    // neither producer nor consumer index writes invalidate the base pointer line.
    Slot* slots_ = nullptr;
    IndexStorage idx_{};
};

} // namespace lfq
