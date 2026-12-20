#pragma once

#include "backoff.hpp"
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
//                        onto distinct `AlignBytes`-byte boundaries (64B or 128B).
// - PadIndices == false: packs head/tail tightly together on the same cache line
//                        to expose coherency-traffic / false-sharing penalties.
template <bool PadIndices, std::size_t AlignBytes>
struct SpscIndexStorage;

template <std::size_t AlignBytes>
struct SpscIndexStorage<true, AlignBytes> {
    struct alignas(AlignBytes) ProducerState {
        std::atomic<std::size_t> head{0};
        // Local shadow of tail_ (only accessed by producer; conservative lower bound).
        std::size_t cached_tail{0};
    };

    struct alignas(AlignBytes) ConsumerState {
        std::atomic<std::size_t> tail{0};
        // Local shadow of head_ (only accessed by consumer; conservative lower bound).
        std::size_t cached_head{0};
    };

    ProducerState prod{};
    ConsumerState cons{};
};

template <std::size_t AlignBytes>
struct SpscIndexStorage<false, AlignBytes> {
    struct ProducerState {
        std::atomic<std::size_t> head{0};
    };
    struct ConsumerState {
        std::atomic<std::size_t> tail{0};
    };

    // Deliberately adjacent (no padding) for false-sharing comparison.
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
T* allocate_aligned_array(std::size_t count, std::size_t align_bytes = kCacheLineSize) {
    const std::size_t align = std::max(align_bytes, alignof(T));
    void* mem = ::operator new(sizeof(T) * count, std::align_val_t{align});
    return static_cast<T*>(mem);
}

template <typename T>
void deallocate_aligned_array(T* ptr, std::size_t align_bytes = kCacheLineSize) noexcept {
    if (!ptr) return;
    const std::size_t align = std::max(align_bytes, alignof(T));
    ::operator delete(ptr, std::align_val_t{align});
}

// Backing storage abstraction: heap-allocated once at ctor (default, stack-safe
// for large capacities) or inline inside the queue object (zero pointer indirection).
template <typename Elem, std::size_t Capacity, bool InlineStorage, std::size_t AlignBytes>
class ArrayStorage;

template <typename Elem, std::size_t Capacity, std::size_t AlignBytes>
class ArrayStorage<Elem, Capacity, false, AlignBytes> {
public:
    ArrayStorage() : data_(allocate_aligned_array<Elem>(Capacity, AlignBytes)) {}
    ~ArrayStorage() { deallocate_aligned_array(data_, AlignBytes); }

    ArrayStorage(const ArrayStorage&) = delete;
    ArrayStorage& operator=(const ArrayStorage&) = delete;

    Elem* data() noexcept { return data_; }
    const Elem* data() const noexcept { return data_; }
    Elem& operator[](std::size_t i) noexcept { return data_[i]; }
    const Elem& operator[](std::size_t i) const noexcept { return data_[i]; }

private:
    Elem* data_ = nullptr;
};

template <typename Elem, std::size_t Capacity, std::size_t AlignBytes>
class ArrayStorage<Elem, Capacity, true, AlignBytes> {
public:
    Elem* data() noexcept { return data_; }
    const Elem* data() const noexcept { return data_; }
    Elem& operator[](std::size_t i) noexcept { return data_[i]; }
    const Elem& operator[](std::size_t i) const noexcept { return data_[i]; }

private:
    alignas(AlignBytes) Elem data_[Capacity]{};
};

} // namespace detail

// Bounded wait-free Single-Producer Single-Consumer (SPSC) ring buffer.
//
// Properties:
// - Power-of-two capacity with bitmask wrap (`idx & (Capacity - 1)`).
// - Monotonic free-running indices (all `Capacity` slots usable; no wasted sentinel).
// - Strict acquire/release/relaxed memory ordering (zero `seq_cst`).
// - Configurable `AlignBytes` (64B standard cache line or 128B for Intel L2 prefetcher pairs).
// - Optional cached local shadows of the opposite index.
// - Optional zero-copy `try_reserve()`/`commit()` and `try_peek()`/`consume()` API.
// - Optional `InlineStorage` to avoid one pointer indirection on small stack/static rings.
template <typename T,
          std::size_t Capacity,
          bool PadIndices = true,
          bool UseCachedShadows = true,
          std::size_t AlignBytes = kCacheLineSize,
          bool InlineStorage = false>
class SpscRingBuffer {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "SpscRingBuffer Capacity must be a power of two >= 2");
    static_assert(AlignBytes >= kCacheLineSize && (AlignBytes & (AlignBytes - 1)) == 0,
                  "AlignBytes must be a power of two >= 64");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "T must be nothrow destructible");

    using Slot = detail::RawSlot<T>;
    using IndexStorage = detail::SpscIndexStorage<PadIndices, AlignBytes>;

    static constexpr std::size_t kMask = Capacity - 1;

public:
    SpscRingBuffer() {
        if constexpr (PadIndices) {
            static_assert(sizeof(typename IndexStorage::ProducerState) >= AlignBytes,
                          "ProducerState must occupy its own alignment region");
            static_assert(sizeof(typename IndexStorage::ConsumerState) >= AlignBytes,
                          "ConsumerState must occupy its own alignment region");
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
    }

    SpscRingBuffer(const SpscRingBuffer&) = delete;
    SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;
    SpscRingBuffer(SpscRingBuffer&&) = delete;
    SpscRingBuffer& operator=(SpscRingBuffer&&) = delete;

    static constexpr std::size_t capacity() noexcept { return Capacity; }

    // --- Zero-copy producer API (single producer thread only) ---
    // Reserves the next writable slot and starts object lifetime for trivially
    // copyable, default-constructible T. Returns nullptr if full. Must be paired
    // with `commit()` after writing payload fields.
    T* try_reserve() noexcept
        requires(std::is_trivially_copyable_v<T> && std::is_default_constructible_v<T>) {
        const std::size_t head = idx_.prod.head.load(std::memory_order_relaxed);
        if (!has_space(head)) {
            return nullptr;
        }
        return std::construct_at(slots_[head & kMask].ptr());
    }

    // Publishes the slot previously returned by `try_reserve()`.
    void commit() noexcept {
        const std::size_t head = idx_.prod.head.load(std::memory_order_relaxed);
        idx_.prod.head.store(head + 1, std::memory_order_release);
    }

    // --- Standard producer API ---
    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>) {
        const std::size_t head = idx_.prod.head.load(std::memory_order_relaxed);
        if (!has_space(head)) {
            return false;
        }
        std::construct_at(slots_[head & kMask].ptr(), std::forward<Args>(args)...);
        idx_.prod.head.store(head + 1, std::memory_order_release);
        return true;
    }

    bool try_push(const T& item) noexcept(std::is_nothrow_copy_constructible_v<T>) {
        return try_emplace(item);
    }

    bool try_push(T&& item) noexcept(std::is_nothrow_move_constructible_v<T>) {
        return try_emplace(std::move(item));
    }

    // --- Zero-copy consumer API (single consumer thread only) ---
    // Returns pointer to the oldest item without copying, or nullptr if empty.
    // Must be paired with `consume()` once reading is complete.
    T* try_peek() noexcept {
        const std::size_t tail = idx_.cons.tail.load(std::memory_order_relaxed);
        if (!has_item(tail)) {
            return nullptr;
        }
        return slots_[tail & kMask].ptr();
    }

    // Releases the slot previously returned by `try_peek()`.
    void consume() noexcept {
        const std::size_t tail = idx_.cons.tail.load(std::memory_order_relaxed);
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::destroy_at(slots_[tail & kMask].ptr());
        }
        idx_.cons.tail.store(tail + 1, std::memory_order_release);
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

    // --- Spinning helpers with pluggable backoff policy ---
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

    // Approximate telemetry snapshot (non-linearizable across threads).
    std::size_t size_approx() const noexcept {
        const std::size_t head = idx_.prod.head.load(std::memory_order_relaxed);
        const std::size_t tail = idx_.cons.tail.load(std::memory_order_relaxed);
        return head - tail;
    }

    bool empty_approx() const noexcept { return size_approx() == 0; }

private:
    bool has_space(std::size_t head) noexcept {
        if constexpr (UseCachedShadows) {
            std::size_t& cached_tail = producer_cached_tail();
            if (head - cached_tail == Capacity) {
                cached_tail = idx_.cons.tail.load(std::memory_order_acquire);
                if (head - cached_tail == Capacity) {
                    return false;
                }
            }
            return true;
        } else {
            const std::size_t tail = idx_.cons.tail.load(std::memory_order_acquire);
            return (head - tail) != Capacity;
        }
    }

    bool has_item(std::size_t tail) noexcept {
        if constexpr (UseCachedShadows) {
            std::size_t& cached_head = consumer_cached_head();
            if (tail == cached_head) {
                cached_head = idx_.prod.head.load(std::memory_order_acquire);
                if (tail == cached_head) {
                    return false;
                }
            }
            return true;
        } else {
            const std::size_t head = idx_.prod.head.load(std::memory_order_acquire);
            return tail != head;
        }
    }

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

    detail::ArrayStorage<Slot, Capacity, InlineStorage, AlignBytes> slots_{};
    IndexStorage idx_{};
};

} // namespace lfq
