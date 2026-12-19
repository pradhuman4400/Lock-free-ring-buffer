#include "market_tick.hpp"
#include "mpmc_ring_buffer.hpp"
#include "mutex_queue.hpp"
#include "platform.hpp"
#include "spsc_ring_buffer.hpp"
#include "spsc_seq_ring_buffer.hpp"

#include <atomic>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

namespace {

int g_failures = 0;

void check(bool cond, const char* msg, int line) {
    if (!cond) {
        std::fprintf(stderr, "[FAIL] line %d: %s\n", line, msg);
        ++g_failures;
    }
}

#define CHECK(expr) check((expr), #expr, __LINE__)

// Non-default-constructible, move-only, non-trivially-destructible object
// that tracks live instances to verify placement-new / destroy_at hygiene.
struct TrackedObj {
    static inline std::atomic<std::int64_t> live{0};
    std::uint64_t id = 0;
    std::unique_ptr<std::uint64_t> token;

    explicit TrackedObj(std::uint64_t v)
        : id(v), token(std::make_unique<std::uint64_t>(v ^ 0xA5A55A5AF00DFACEULL)) {
        live.fetch_add(1, std::memory_order_relaxed);
    }

    TrackedObj(const TrackedObj&) = delete;
    TrackedObj& operator=(const TrackedObj&) = delete;

    TrackedObj(TrackedObj&& other) noexcept
        : id(other.id), token(std::move(other.token)) {
        other.id = ~0ULL;
        live.fetch_add(1, std::memory_order_relaxed);
    }

    TrackedObj& operator=(TrackedObj&& other) noexcept {
        if (this != &other) {
            id = other.id;
            token = std::move(other.token);
            other.id = ~0ULL;
        }
        return *this;
    }

    ~TrackedObj() {
        live.fetch_sub(1, std::memory_order_relaxed);
    }

    bool valid(std::uint64_t expected) const noexcept {
        return id == expected && token &&
               *token == (expected ^ 0xA5A55A5AF00DFACEULL);
    }
};

constexpr std::uint64_t encode_payload(std::uint64_t seq) noexcept {
    return (seq * 0x9E3779B97F4A7C15ULL) ^ 0xCAFEBABE12345678ULL;
}

template <typename Queue>
void test_single_threaded_wraparound(const char* name) {
    Queue q;
    constexpr std::size_t cap = Queue::capacity();
    CHECK(q.empty_approx());

    std::uint64_t out = 0;
    CHECK(!q.try_pop(out));

    // Confirm ALL `cap` slots are usable (monotonic index design wastes 0 slots).
    for (std::size_t i = 0; i < cap; ++i) {
        CHECK(q.try_push(static_cast<std::uint64_t>(i)));
    }
    CHECK(!q.try_push(999999));

    for (std::size_t i = 0; i < cap; ++i) {
        CHECK(q.try_pop(out));
        CHECK(out == i);
    }
    CHECK(!q.try_pop(out));

    // Stress wraparound over 50 full laps with mixed push/pop strides.
    std::uint64_t next_push = 0;
    std::uint64_t next_pop = 0;
    for (std::size_t lap = 0; lap < 50; ++lap) {
        for (std::size_t k = 0; k < cap - 1; ++k) {
            CHECK(q.try_push(next_push++));
        }
        for (std::size_t k = 0; k < cap - 1; ++k) {
            CHECK(q.try_pop(out));
            CHECK(out == next_pop++);
        }
    }
    CHECK(q.empty_approx());
    std::printf("[PASS] single-threaded wraparound: %s\n", name);
}

template <typename Queue>
void test_nontrivial_lifetime(const char* name) {
    TrackedObj::live.store(0, std::memory_order_relaxed);
    {
        Queue q;
        constexpr std::size_t cap = Queue::capacity();
        for (std::uint64_t i = 0; i < cap; ++i) {
            CHECK(q.try_emplace(i));
        }
        CHECK(TrackedObj::live.load() == static_cast<std::int64_t>(cap));

        TrackedObj out(0);
        for (std::uint64_t i = 0; i < cap / 2; ++i) {
            CHECK(q.try_pop(out));
            CHECK(out.valid(i));
        }
        // Push more to wrap around, then leave queue non-empty for destructor cleanup.
        for (std::uint64_t i = cap; i < cap + cap / 2; ++i) {
            CHECK(q.try_emplace(i));
        }
    }
    CHECK(TrackedObj::live.load() == 0);
    std::printf("[PASS] non-trivial lifetime & cleanup: %s\n", name);
}

template <typename Queue>
void test_spsc_stress(const char* name, std::uint64_t total_items, int c0, int c1) {
    Queue q;
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> bad_count{0};

    std::thread producer([&] {
        lfq::pin_current_thread(c0);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        for (std::uint64_t seq = 0; seq < total_items; ++seq) {
            lfq::MarketTick t{};
            t.seq = seq;
            t.ingest_tsc = encode_payload(seq);
            t.price_ticks = static_cast<std::int64_t>(seq * 3 + 17);
            t.quantity = static_cast<std::uint32_t>(seq & 0xFFFF);
            t.symbol_id = static_cast<std::uint16_t>(seq & 7);
            t.side = static_cast<std::uint8_t>(seq % 3);
            t.venue_id = static_cast<std::uint8_t>(seq & 3);
            q.push_spin(t);
        }
    });

    std::thread consumer([&] {
        lfq::pin_current_thread(c1);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        lfq::MarketTick t{};
        for (std::uint64_t seq = 0; seq < total_items; ++seq) {
            q.pop_spin(t);
            const bool ok =
                t.seq == seq &&
                t.ingest_tsc == encode_payload(seq) &&
                t.price_ticks == static_cast<std::int64_t>(seq * 3 + 17) &&
                t.quantity == static_cast<std::uint32_t>(seq & 0xFFFF) &&
                t.symbol_id == static_cast<std::uint16_t>(seq & 7) &&
                t.side == static_cast<std::uint8_t>(seq % 3) &&
                t.venue_id == static_cast<std::uint8_t>(seq & 3);
            if (!ok) {
                bad_count.fetch_add(1, std::memory_order_relaxed);
            }
        }
    });

    start.store(true, std::memory_order_release);
    producer.join();
    consumer.join();

    CHECK(bad_count.load() == 0);
    CHECK(q.empty_approx());
    std::printf("[PASS] SPSC stress (%llu msgs): %s\n",
                static_cast<unsigned long long>(total_items), name);
}

template <typename Queue>
void test_mpmc_stress(const char* name,
                      std::size_t num_producers,
                      std::size_t num_consumers,
                      std::uint64_t per_producer) {
    const std::uint64_t total = static_cast<std::uint64_t>(num_producers) * per_producer;
    Queue q;
    const auto cores = lfq::select_distinct_physical_cores(num_producers + num_consumers);

    // Track exact delivery count for every (producer_id, local_seq) pair.
    std::vector<std::atomic<std::uint8_t>> seen(static_cast<std::size_t>(total));
    for (auto& s : seen) s.store(0, std::memory_order_relaxed);

    std::atomic<std::uint64_t> consumed{0};
    std::atomic<std::uint64_t> bad_count{0};
    std::atomic<bool> start{false};

    std::vector<std::thread> producers;
    producers.reserve(num_producers);
    for (std::size_t p = 0; p < num_producers; ++p) {
        producers.emplace_back([&, p] {
            lfq::pin_current_thread(cores[p % cores.size()]);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            for (std::uint64_t i = 0; i < per_producer; ++i) {
                const std::uint64_t id = static_cast<std::uint64_t>(p) * per_producer + i;
                lfq::MarketTick t{};
                t.seq = id;
                t.ingest_tsc = encode_payload(id);
                t.symbol_id = static_cast<std::uint16_t>(p);
                q.push_spin(t);
            }
        });
    }

    std::vector<std::thread> consumers;
    consumers.reserve(num_consumers);
    for (std::size_t c = 0; c < num_consumers; ++c) {
        consumers.emplace_back([&, c] {
            lfq::pin_current_thread(cores[(num_producers + c) % cores.size()]);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            lfq::MarketTick t{};
            for (;;) {
                if (q.try_pop(t)) {
                    if (t.seq >= total || t.ingest_tsc != encode_payload(t.seq)) {
                        bad_count.fetch_add(1, std::memory_order_relaxed);
                    } else {
                        const auto prev = seen[static_cast<std::size_t>(t.seq)].fetch_add(
                            1, std::memory_order_relaxed);
                        if (prev != 0) {
                            bad_count.fetch_add(1, std::memory_order_relaxed);
                        }
                    }
                    if (consumed.fetch_add(1, std::memory_order_relaxed) + 1 >= total) {
                        return;
                    }
                } else {
                    if (consumed.load(std::memory_order_relaxed) >= total) {
                        return;
                    }
                    lfq::cpu_relax();
                }
            }
        });
    }

    start.store(true, std::memory_order_release);
    for (auto& th : producers) th.join();
    for (auto& th : consumers) th.join();

    std::uint64_t missing = 0;
    for (std::size_t i = 0; i < seen.size(); ++i) {
        if (seen[i].load(std::memory_order_relaxed) != 1) ++missing;
    }

    CHECK(bad_count.load() == 0);
    CHECK(missing == 0);
    CHECK(consumed.load() == total);
    CHECK(q.empty_approx());
    std::printf("[PASS] MPMC stress (%zuP%zuC, %llu msgs): %s\n",
                num_producers, num_consumers,
                static_cast<unsigned long long>(total), name);
}

void test_mutex_queue_blocking() {
    constexpr std::uint64_t kTotal = 200'000;
    lfq::MutexQueue<lfq::MarketTick, 1024> q;
    std::atomic<std::uint64_t> bad{0};
    std::atomic<std::uint64_t> got{0};

    std::thread producer([&] {
        for (std::uint64_t i = 0; i < kTotal; ++i) {
            lfq::MarketTick t{};
            t.seq = i;
            t.ingest_tsc = encode_payload(i);
            if (!q.push_blocking(t)) {
                bad.fetch_add(1, std::memory_order_relaxed);
            }
        }
        q.close();
    });

    std::thread consumer([&] {
        lfq::MarketTick t{};
        std::uint64_t expected = 0;
        while (q.pop_blocking(t)) {
            if (t.seq != expected || t.ingest_tsc != encode_payload(expected)) {
                bad.fetch_add(1, std::memory_order_relaxed);
            }
            ++expected;
            got.fetch_add(1, std::memory_order_relaxed);
        }
    });

    producer.join();
    consumer.join();
    CHECK(bad.load() == 0);
    CHECK(got.load() == kTotal);
    std::printf("[PASS] MutexQueue blocking FIFO + close (%llu msgs)\n",
                static_cast<unsigned long long>(kTotal));
}

void test_spsc_nontrivial_mt() {
    TrackedObj::live.store(0, std::memory_order_relaxed);
    constexpr std::uint64_t kTotal = 100'000;
    {
        lfq::SpscRingBuffer<TrackedObj, 256> q;
        std::atomic<std::uint64_t> bad{0};
        std::thread p([&] {
            for (std::uint64_t i = 0; i < kTotal; ++i) {
                while (!q.try_emplace(i)) lfq::cpu_relax();
            }
        });
        std::thread c([&] {
            TrackedObj out(0);
            for (std::uint64_t i = 0; i < kTotal; ++i) {
                while (!q.try_pop(out)) lfq::cpu_relax();
                if (!out.valid(i)) bad.fetch_add(1, std::memory_order_relaxed);
            }
        });
        p.join();
        c.join();
        CHECK(bad.load() == 0);
    }
    CHECK(TrackedObj::live.load() == 0);
    std::printf("[PASS] SPSC move-only TrackedObj MT (%llu msgs, live=0)\n",
                static_cast<unsigned long long>(kTotal));
}

void test_mpmc_nontrivial_mt() {
    TrackedObj::live.store(0, std::memory_order_relaxed);
    constexpr std::uint64_t kPerProd = 25'000;
    constexpr std::size_t kP = 2;
    constexpr std::size_t kC = 2;
    constexpr std::uint64_t kTotal = kP * kPerProd;
    {
        lfq::MpmcRingBuffer<TrackedObj, 256> q;
        std::atomic<std::uint64_t> sum_expected{0};
        std::atomic<std::uint64_t> sum_got{0};
        std::atomic<std::uint64_t> consumed{0};
        std::atomic<std::uint64_t> bad{0};

        std::vector<std::thread> threads;
        for (std::size_t p = 0; p < kP; ++p) {
            threads.emplace_back([&, p] {
                std::uint64_t local_sum = 0;
                for (std::uint64_t i = 0; i < kPerProd; ++i) {
                    const std::uint64_t id = p * kPerProd + i;
                    local_sum += id;
                    while (!q.try_emplace(id)) lfq::cpu_relax();
                }
                sum_expected.fetch_add(local_sum, std::memory_order_relaxed);
            });
        }
        for (std::size_t c = 0; c < kC; ++c) {
            threads.emplace_back([&] {
                TrackedObj out(0);
                std::uint64_t local_sum = 0;
                for (;;) {
                    if (q.try_pop(out)) {
                        if (!out.valid(out.id)) {
                            bad.fetch_add(1, std::memory_order_relaxed);
                        }
                        local_sum += out.id;
                        if (consumed.fetch_add(1, std::memory_order_relaxed) + 1 >= kTotal) {
                            break;
                        }
                    } else if (consumed.load(std::memory_order_relaxed) >= kTotal) {
                        break;
                    } else {
                        lfq::cpu_relax();
                    }
                }
                sum_got.fetch_add(local_sum, std::memory_order_relaxed);
            });
        }
        for (auto& th : threads) th.join();
        CHECK(bad.load() == 0);
        CHECK(consumed.load() == kTotal);
        CHECK(sum_got.load() == sum_expected.load());
    }
    CHECK(TrackedObj::live.load() == 0);
    std::printf("[PASS] MPMC move-only TrackedObj MT (2P2C, %llu msgs, live=0)\n",
                static_cast<unsigned long long>(kTotal));
}

} // namespace

int main() {
    const auto cores = lfq::select_distinct_physical_cores(2);
    std::printf("Running lock-free ring buffer test suite (logical CPUs=%d, pinned pair=%d,%d)\n",
                lfq::logical_core_count(), cores[0], cores[1]);

    // Ensure padded SPSC separates producer/consumer lines properly.
    static_assert(alignof(lfq::detail::SpscIndexStorage<true>::ProducerState) == 64);
    static_assert(alignof(lfq::detail::SpscIndexStorage<true>::ConsumerState) == 64);
    static_assert(sizeof(lfq::detail::SpscIndexStorage<true>) >= 128);
    static_assert(alignof(lfq::detail::MpmcCell<lfq::MarketTick, true>) == 64);

    // 1. Single-threaded edge cases & wraparound.
    test_single_threaded_wraparound<lfq::SpscRingBuffer<std::uint64_t, 64, true, true>>(
        "SPSC(pad=1,shadow=1,cap=64)");
    test_single_threaded_wraparound<lfq::SpscRingBuffer<std::uint64_t, 64, false, false>>(
        "SPSC(pad=0,shadow=0,cap=64)");
    test_single_threaded_wraparound<lfq::SpscSeqRingBuffer<std::uint64_t, 64>>(
        "SPSC-seq(cap=64)");
    test_single_threaded_wraparound<lfq::MpmcRingBuffer<std::uint64_t, 64, true>>(
        "MPMC(pad=1,cap=64)");
    test_single_threaded_wraparound<lfq::MpmcRingBuffer<std::uint64_t, 64, false>>(
        "MPMC(pad=0,cap=64)");

    // 2. Non-trivial lifetime & destructor cleanup.
    test_nontrivial_lifetime<lfq::SpscRingBuffer<TrackedObj, 32, true, true>>(
        "SPSC(pad=1,shadow=1)");
    test_nontrivial_lifetime<lfq::SpscSeqRingBuffer<TrackedObj, 32>>(
        "SPSC-seq");
    test_nontrivial_lifetime<lfq::MpmcRingBuffer<TrackedObj, 32, true>>(
        "MPMC(pad=1)");

    // 3. SPSC multi-threaded FIFO & integrity across all 4 ablation configs + per-slot seq.
    constexpr std::uint64_t kSpscMsgs = 1'000'000;
    test_spsc_stress<lfq::SpscRingBuffer<lfq::MarketTick, 1024, false, false>>(
        "SPSC(pad=0,shadow=0)", kSpscMsgs, cores[0], cores[1]);
    test_spsc_stress<lfq::SpscRingBuffer<lfq::MarketTick, 1024, true, false>>(
        "SPSC(pad=1,shadow=0)", kSpscMsgs, cores[0], cores[1]);
    test_spsc_stress<lfq::SpscRingBuffer<lfq::MarketTick, 1024, false, true>>(
        "SPSC(pad=0,shadow=1)", kSpscMsgs, cores[0], cores[1]);
    test_spsc_stress<lfq::SpscRingBuffer<lfq::MarketTick, 1024, true, true>>(
        "SPSC(pad=1,shadow=1)", kSpscMsgs, cores[0], cores[1]);
    test_spsc_stress<lfq::SpscSeqRingBuffer<lfq::MarketTick, 1024>>(
        "SPSC-seq(colocated)", kSpscMsgs, cores[0], cores[1]);

    // 4. MPMC multi-threaded exact-once delivery across contention levels.
    test_mpmc_stress<lfq::MpmcRingBuffer<lfq::MarketTick, 1024, true>>(
        "MPMC(pad=1,cap=1024)", 1, 1, 500'000);
    test_mpmc_stress<lfq::MpmcRingBuffer<lfq::MarketTick, 1024, true>>(
        "MPMC(pad=1,cap=1024)", 2, 2, 250'000);
    test_mpmc_stress<lfq::MpmcRingBuffer<lfq::MarketTick, 256, true>>(
        "MPMC(pad=1,cap=256)", 4, 4, 150'000);
    test_mpmc_stress<lfq::MpmcRingBuffer<lfq::MarketTick, 256, false>>(
        "MPMC(pad=0,cap=256)", 4, 4, 150'000);

    // 5. Non-trivial move-only multi-threaded stress.
    test_spsc_nontrivial_mt();
    test_mpmc_nontrivial_mt();

    // 6. Baseline MutexQueue blocking test.
    test_mutex_queue_blocking();

    if (g_failures != 0) {
        std::fprintf(stderr, "\nFAILED: %d check(s) failed.\n", g_failures);
        return EXIT_FAILURE;
    }
    std::printf("\nALL TESTS PASSED.\n");
    return EXIT_SUCCESS;
}
