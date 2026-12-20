#pragma once

#include "spsc_ring_buffer.hpp" // detail::RawSlot, allocate_aligned_array

#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

namespace lfq {

// Bounded circular-buffer baseline synchronized with std::mutex and
// std::condition_variable. Uses the same fixed capacity and slot layout as the
// lock-free queues for an apples-to-apples latency/throughput comparison.
template <typename T, std::size_t Capacity>
class MutexQueue {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                  "MutexQueue Capacity must be a power of two >= 2");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "T must be nothrow destructible");

    using Slot = detail::RawSlot<T>;
    static constexpr std::size_t kMask = Capacity - 1;

public:
    MutexQueue()
        : slots_(detail::allocate_aligned_array<Slot>(Capacity)) {}

    ~MutexQueue() {
        if constexpr (!std::is_trivially_destructible_v<T>) {
            while (tail_ != head_) {
                std::destroy_at(slots_[tail_ & kMask].ptr());
                ++tail_;
            }
        }
        detail::deallocate_aligned_array(slots_);
    }

    MutexQueue(const MutexQueue&) = delete;
    MutexQueue& operator=(const MutexQueue&) = delete;
    MutexQueue(MutexQueue&&) = delete;
    MutexQueue& operator=(MutexQueue&&) = delete;

    static constexpr std::size_t capacity() noexcept { return Capacity; }

    // Blocking push using mutex + condition_variable. Returns false if closed.
    bool push_blocking(const T& item) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_full_.wait(lock, [this] { return closed_ || (head_ - tail_ < Capacity); });
        if (closed_) return false;
        const bool was_empty = (head_ == tail_);
        std::construct_at(slots_[head_ & kMask].ptr(), item);
        ++head_;
        lock.unlock();
        if (was_empty) not_empty_.notify_one();
        return true;
    }

    bool push_blocking(T&& item) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_full_.wait(lock, [this] { return closed_ || (head_ - tail_ < Capacity); });
        if (closed_) return false;
        const bool was_empty = (head_ == tail_);
        std::construct_at(slots_[head_ & kMask].ptr(), std::move(item));
        ++head_;
        lock.unlock();
        if (was_empty) not_empty_.notify_one();
        return true;
    }

    // Blocking pop using mutex + condition_variable. Returns false if closed and drained.
    bool pop_blocking(T& out) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_empty_.wait(lock, [this] { return closed_ || (head_ != tail_); });
        if (head_ == tail_) return false;
        const bool was_full = (head_ - tail_ == Capacity);
        T* slot_ptr = slots_[tail_ & kMask].ptr();
        out = std::move(*slot_ptr);
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::destroy_at(slot_ptr);
        }
        ++tail_;
        lock.unlock();
        if (was_full) not_full_.notify_one();
        return true;
    }

    // Non-blocking try_push / try_pop (still protected by mutex).
    bool try_push(const T& item) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_ || (head_ - tail_ == Capacity)) return false;
        const bool was_empty = (head_ == tail_);
        std::construct_at(slots_[head_ & kMask].ptr(), item);
        ++head_;
        if (was_empty) not_empty_.notify_one();
        return true;
    }

    bool try_pop(T& out) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (head_ == tail_) return false;
        const bool was_full = (head_ - tail_ == Capacity);
        T* slot_ptr = slots_[tail_ & kMask].ptr();
        out = std::move(*slot_ptr);
        if constexpr (!std::is_trivially_destructible_v<T>) {
            std::destroy_at(slot_ptr);
        }
        ++tail_;
        if (was_full) not_full_.notify_one();
        return true;
    }

    void close() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closed_ = true;
        }
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    std::size_t size_locked() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return head_ - tail_;
    }

private:
    Slot* slots_ = nullptr;
    mutable std::mutex mutex_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
    std::size_t head_ = 0;
    std::size_t tail_ = 0;
    bool closed_ = false;
};

} // namespace lfq
