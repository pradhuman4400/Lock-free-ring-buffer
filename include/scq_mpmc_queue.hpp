#pragma once

#include "backoff.hpp"
#include "platform.hpp"
#include "spsc_ring_buffer.hpp" // detail::allocate_aligned_array, deallocate_aligned_array, RawSlot

#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

namespace lfq {

namespace detail {

// Bounded lock-free FIFO index ring based on Ruslan Nikolaev's Scalable Circular Queue
// (SCQ, DISC 2019). Uses `fetch_add` (FAA) on `head_` and `tail_` rather than a retrying
// CAS loop on the shared cursor, substantially improving scalability under contention.
//
// Ring layout:
// - `RingSize = 2 * Capacity` (power of two >= 4).
// - Each 64-bit entry packs `[cycle (upper bits) | is_safe (1 bit) | index (kSlotBits)]`.
// - `kEmpty = RingSize - 1` is reserved as the empty sentinel (valid indices are 0..Capacity-1).
// - Starts `head_ = tail_ = RingSize` (cycle 1) so initial entries (cycle 0, safe 1, kEmpty)
//   are strictly older than the first operation.
//
// Strict acquire/release/acq_rel/relaxed memory ordering (zero `seq_cst`).
template <std::size_t Capacity, std::size_t AlignBytes>
class ScqIndexRing {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "Capacity must be a power of two >= 2");
    static_assert(Capacity <= (std::size_t{1} << 20),
                  "Capacity too large for packed 64-bit SCQ entry");

    static constexpr std::size_t kRingSize = Capacity * 2;
    static constexpr std::uint64_t kBottomMask = static_cast<std::uint64_t>(kRingSize - 1);
    static constexpr unsigned kSlotBits = static_cast<unsigned>(std::bit_width(kRingSize - 1));
    static constexpr std::uint64_t kSafeBit = std::uint64_t{1} << kSlotBits;
    static constexpr unsigned kCycleShift = kSlotBits + 1;
    static constexpr std::uint64_t kEmpty = kBottomMask;
    static constexpr std::int64_t kMaxThreshold = static_cast<std::int64_t>(3 * kRingSize - 1);

    struct alignas(AlignBytes) Entry {
        std::atomic<std::uint64_t> val{0};
    };

    struct alignas(AlignBytes) PaddedU64 {
        std::atomic<std::uint64_t> value{0};
    };

    struct alignas(AlignBytes) PaddedI64 {
        std::atomic<std::int64_t> value{0};
    };

    static constexpr std::uint64_t make_entry(std::uint64_t cycle,
                                              bool is_safe,
                                              std::uint64_t idx) noexcept {
        return (cycle << kCycleShift) | (is_safe ? kSafeBit : 0ULL) | idx;
    }

    static constexpr std::uint64_t entry_cycle(std::uint64_t e) noexcept {
        return e >> kCycleShift;
    }

    static constexpr bool entry_safe(std::uint64_t e) noexcept {
        return (e & kSafeBit) != 0;
    }

    static constexpr std::uint64_t entry_idx(std::uint64_t e) noexcept {
        return e & kBottomMask;
    }

public:
    explicit ScqIndexRing(bool prefill_empty)
        : entries_(allocate_aligned_array<Entry>(kRingSize, AlignBytes)) {
        const std::uint64_t init_ent = make_entry(0, true, kEmpty);
        for (std::size_t i = 0; i < kRingSize; ++i) {
            std::construct_at(&entries_[i]);
            entries_[i].val.store(init_ent, std::memory_order_relaxed);
        }
        head_.value.store(static_cast<std::uint64_t>(kRingSize), std::memory_order_relaxed);
        tail_.value.store(static_cast<std::uint64_t>(kRingSize), std::memory_order_relaxed);
        threshold_.value.store(prefill_empty ? -1 : kMaxThreshold, std::memory_order_relaxed);
    }

    ~ScqIndexRing() {
        for (std::size_t i = 0; i < kRingSize; ++i) {
            std::destroy_at(&entries_[i]);
        }
        deallocate_aligned_array(entries_, AlignBytes);
    }

    ScqIndexRing(const ScqIndexRing&) = delete;
    ScqIndexRing& operator=(const ScqIndexRing&) = delete;

    // Enqueues `idx` in [0, Capacity). Caller guarantees <= Capacity live indices exist
    // in this ring at any instant (enforced by pairing `free_q_` and `data_q_`).
    void enqueue(std::size_t idx) noexcept {
        const std::uint64_t idx64 = static_cast<std::uint64_t>(idx);
        for (;;) {
            const std::uint64_t t = tail_.value.fetch_add(1, std::memory_order_acq_rel);
            const std::uint64_t t_cycle = t >> kSlotBits;
            std::atomic<std::uint64_t>& ent_ref = entries_[t & kBottomMask].val;
            std::uint64_t ent = ent_ref.load(std::memory_order_acquire);

            for (;;) {
                const std::uint64_t e_cycle = entry_cycle(ent);
                const std::uint64_t e_idx = entry_idx(ent);
                const bool e_safe = entry_safe(ent);

                if (e_cycle < t_cycle && e_idx == kEmpty &&
                    (e_safe || head_.value.load(std::memory_order_acquire) <= t)) {
                    const std::uint64_t desired = make_entry(t_cycle, true, idx64);
                    if (ent_ref.compare_exchange_weak(
                            ent, desired, std::memory_order_release,
                            std::memory_order_acquire)) {
                        if (threshold_.value.load(std::memory_order_relaxed) != kMaxThreshold) {
                            threshold_.value.store(kMaxThreshold, std::memory_order_release);
                        }
                        return;
                    }
                } else {
                    break;
                }
            }
        }
    }

    // Attempts to dequeue one slot index into `out_idx`. Returns false if empty.
    bool try_dequeue(std::size_t& out_idx) noexcept {
        if (threshold_.value.load(std::memory_order_acquire) < 0) {
            return false;
        }
        for (;;) {
            const std::uint64_t h = head_.value.fetch_add(1, std::memory_order_acq_rel);
            const std::uint64_t h_cycle = h >> kSlotBits;
            std::atomic<std::uint64_t>& ent_ref = entries_[h & kBottomMask].val;
            std::uint64_t ent = ent_ref.load(std::memory_order_acquire);

            for (;;) {
                const std::uint64_t e_cycle = entry_cycle(ent);
                const std::uint64_t e_idx = entry_idx(ent);
                const bool e_safe = entry_safe(ent);

                if (e_cycle == h_cycle && e_idx != kEmpty) {
                    // Preserve cycle and safe bit while resetting index bits to kEmpty.
                    const std::uint64_t prev = ent_ref.fetch_or(kEmpty, std::memory_order_acq_rel);
                    const std::uint64_t prev_idx = entry_idx(prev);
                    if (prev_idx != kEmpty && entry_cycle(prev) == h_cycle) {
                        out_idx = static_cast<std::size_t>(prev_idx);
                        return true;
                    }
                    // Another consumer already cleared it (unreachable under unique h, defensive).
                    break;
                }

                if (e_cycle < h_cycle) {
                    const std::uint64_t desired = (e_idx == kEmpty)
                        ? make_entry(h_cycle, e_safe, kEmpty)
                        : make_entry(e_cycle, false, e_idx);
                    if (!ent_ref.compare_exchange_weak(
                            ent, desired, std::memory_order_release,
                            std::memory_order_acquire)) {
                        continue;
                    }
                }
                break;
            }

            const std::uint64_t t = tail_.value.load(std::memory_order_acquire);
            if (t <= h + 1) {
                catchup(t, h + 1);
                threshold_.value.fetch_sub(1, std::memory_order_relaxed);
                return false;
            }
            if (threshold_.value.fetch_sub(1, std::memory_order_relaxed) <= 0) {
                return false;
            }
        }
    }

    std::size_t size_approx() const noexcept {
        const std::uint64_t t = tail_.value.load(std::memory_order_relaxed);
        const std::uint64_t h = head_.value.load(std::memory_order_relaxed);
        return t > h ? static_cast<std::size_t>(t - h) : 0;
    }

private:
    void catchup(std::uint64_t t, std::uint64_t h) noexcept {
        while (!tail_.value.compare_exchange_weak(
            t, h, std::memory_order_acq_rel, std::memory_order_acquire)) {
            h = head_.value.load(std::memory_order_acquire);
            if (t >= h) {
                break;
            }
        }
    }

    Entry* entries_ = nullptr;
    PaddedU64 head_{};
    PaddedU64 tail_{};
    PaddedI64 threshold_{};
};

} // namespace detail

// Bounded lock-free FIFO MPMC queue built from two Nikolaev SCQ index rings
// (`free_q_` + `data_q_`) and a fixed slot pool of `Capacity` objects of type `T`.
//
// Properties:
// - Uses `fetch_add` on cursors instead of retrying CAS loops (improves scaling vs Vyukov).
// - Preserves strict global FIFO ordering across all producers and consumers.
// - Supports arbitrary (including non-default-constructible / move-only) `T`.
// - Strict acquire/release/acq_rel/relaxed memory ordering (zero `seq_cst`).
template <typename T,
          std::size_t Capacity,
          std::size_t AlignBytes = kCacheLineSize>
class ScqMpmcQueue {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "ScqMpmcQueue Capacity must be a power of two >= 2");
    static_assert(AlignBytes >= kCacheLineSize && (AlignBytes & (AlignBytes - 1)) == 0,
                  "AlignBytes must be a power of two >= 64");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "T must be nothrow destructible");

    using Slot = detail::RawSlot<T>;

public:
    ScqMpmcQueue()
        : slots_(detail::allocate_aligned_array<Slot>(Capacity, AlignBytes)),
          free_q_(/*prefill_empty=*/false),
          data_q_(/*prefill_empty=*/true) {
        for (std::size_t i = 0; i < Capacity; ++i) {
            free_q_.enqueue(i);
        }
    }

    ~ScqMpmcQueue() {
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::size_t idx = 0;
            while (data_q_.try_dequeue(idx)) {
                std::destroy_at(slots_[idx].ptr());
            }
        }
        detail::deallocate_aligned_array(slots_, AlignBytes);
    }

    ScqMpmcQueue(const ScqMpmcQueue&) = delete;
    ScqMpmcQueue& operator=(const ScqMpmcQueue&) = delete;
    ScqMpmcQueue(ScqMpmcQueue&&) = delete;
    ScqMpmcQueue& operator=(ScqMpmcQueue&&) = delete;

    static constexpr std::size_t capacity() noexcept { return Capacity; }

    template <typename... Args>
    bool try_emplace(Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>) {
        std::size_t idx = 0;
        if (!free_q_.try_dequeue(idx)) {
            return false;
        }
        std::construct_at(slots_[idx].ptr(), std::forward<Args>(args)...);
        data_q_.enqueue(idx);
        return true;
    }

    bool try_push(const T& item) noexcept(std::is_nothrow_copy_constructible_v<T>) {
        return try_emplace(item);
    }

    bool try_push(T&& item) noexcept(std::is_nothrow_move_constructible_v<T>) {
        return try_emplace(std::move(item));
    }

    bool try_pop(T& out) noexcept(std::is_nothrow_move_assignable_v<T>) {
        std::size_t idx = 0;
        if (!data_q_.try_dequeue(idx)) {
            return false;
        }
        T* slot_ptr = slots_[idx].ptr();
        out = std::move(*slot_ptr);
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::destroy_at(slot_ptr);
        }
        free_q_.enqueue(idx);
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
    void pop_spin(T& out, Backoff backoff = {}) noexcept(
        std::is_nothrow_move_assignable_v<T>) {
        while (!try_pop(out)) {
            backoff();
        }
    }

    std::size_t size_approx() const noexcept { return data_q_.size_approx(); }
    bool empty_approx() const noexcept { return size_approx() == 0; }

private:
    Slot* slots_ = nullptr;
    detail::ScqIndexRing<Capacity, AlignBytes> free_q_;
    detail::ScqIndexRing<Capacity, AlignBytes> data_q_;
};

} // namespace lfq
