#pragma once

#include "backoff.hpp"
#include "platform.hpp"
#include "spsc_seq_ring_buffer.hpp"

#include <array>
#include <cstddef>
#include <type_traits>
#include <utility>

namespace lfq {

// Zero-CAS sharded MPMC crossbar built from `MaxProducers x MaxConsumers`
// dedicated `SpscSeqRingBuffer` lanes.
//
// Ordering & trade-off:
// - Strictly wait-free on every lane, zero `lock cmpxchg` CAS instructions,
//   zero shared enqueue/dequeue cursors — scales nearly linearly across cores.
// - Relaxes *global* FIFO to *per-(producer, consumer)-lane* FIFO. When strict
//   global linearizable FIFO across all producers is required, use `MpmcRingBuffer`
//   (Vyukov) or `ScqMpmcQueue` (bounded FAA).
template <typename T,
          std::size_t LaneCapacity,
          std::size_t MaxProducers = 4,
          std::size_t MaxConsumers = 4,
          std::size_t AlignBytes = kCacheLineSize>
class ShardedMpmcQueue {
    static_assert(MaxProducers >= 1 && MaxConsumers >= 1,
                  "Producer/consumer bounds must be >= 1");

    using Lane = SpscSeqRingBuffer<T, LaneCapacity, AlignBytes, false>;

public:
    ShardedMpmcQueue() = default;

    ShardedMpmcQueue(const ShardedMpmcQueue&) = delete;
    ShardedMpmcQueue& operator=(const ShardedMpmcQueue&) = delete;
    ShardedMpmcQueue(ShardedMpmcQueue&&) = delete;
    ShardedMpmcQueue& operator=(ShardedMpmcQueue&&) = delete;

    static constexpr std::size_t capacity() noexcept {
        return LaneCapacity * MaxProducers * MaxConsumers;
    }

    // Producer `producer_id` in [0, MaxProducers) pushes round-robin across active consumers.
    bool try_push(std::size_t producer_id,
                  const T& item,
                  std::size_t active_consumers = MaxConsumers) noexcept(
        std::is_nothrow_copy_constructible_v<T>) {
        std::size_t& next = prod_rr_[producer_id].next;
        for (std::size_t attempt = 0; attempt < active_consumers; ++attempt) {
            const std::size_t c = (next + attempt) % active_consumers;
            if (lanes_[producer_id][c].try_push(item)) {
                next = (c + 1) % active_consumers;
                return true;
            }
        }
        return false;
    }

    // Consumer `consumer_id` in [0, MaxConsumers) drains round-robin across active producers.
    bool try_pop(std::size_t consumer_id,
                 T& out,
                 std::size_t active_producers = MaxProducers) noexcept(
        std::is_nothrow_move_assignable_v<T>) {
        std::size_t& next = cons_rr_[consumer_id].next;
        for (std::size_t attempt = 0; attempt < active_producers; ++attempt) {
            const std::size_t p = (next + attempt) % active_producers;
            if (lanes_[p][consumer_id].try_pop(out)) {
                next = (p + 1) % active_producers;
                return true;
            }
        }
        return false;
    }

    template <typename Backoff = PauseBackoff>
    void push_spin(std::size_t producer_id,
                   const T& item,
                   std::size_t active_consumers = MaxConsumers,
                   Backoff backoff = {}) noexcept(
        std::is_nothrow_copy_constructible_v<T>) {
        while (!try_push(producer_id, item, active_consumers)) {
            backoff();
        }
    }

    template <typename Backoff = PauseBackoff>
    void pop_spin(std::size_t consumer_id,
                  T& out,
                  std::size_t active_producers = MaxProducers,
                  Backoff backoff = {}) noexcept(
        std::is_nothrow_move_assignable_v<T>) {
        while (!try_pop(consumer_id, out, active_producers)) {
            backoff();
        }
    }

    bool empty_approx() const noexcept {
        for (std::size_t p = 0; p < MaxProducers; ++p) {
            for (std::size_t c = 0; c < MaxConsumers; ++c) {
                if (!lanes_[p][c].empty_approx()) return false;
            }
        }
        return true;
    }

private:
    struct alignas(AlignBytes) RoundRobinState {
        std::size_t next = 0;
    };

    std::array<std::array<Lane, MaxConsumers>, MaxProducers> lanes_{};
    std::array<RoundRobinState, MaxProducers> prod_rr_{};
    std::array<RoundRobinState, MaxConsumers> cons_rr_{};
};

} // namespace lfq
