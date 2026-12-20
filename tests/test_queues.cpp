#include "backoff.hpp"
#include "batched_spsc.hpp"
#include "hdr_histogram.hpp"
#include "market_tick.hpp"
#include "mpmc_ring_buffer.hpp"
#include "mutex_queue.hpp"
#include "platform.hpp"
#include "scq_mpmc_queue.hpp"
#include "sharded_mpmc_queue.hpp"
#include "shm_transport.hpp"
#include "spmc_broadcast.hpp"
#include "spsc_ring_buffer.hpp"
#include "spsc_seq_ring_buffer.hpp"

#include <atomic>
#include <cmath>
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

void test_hdr_histogram() {
    lfq::HdrHistogram<> hist;
    for (std::uint64_t v = 0; v < 64; ++v) {
        hist.record(v);
    }
    CHECK(hist.count() == 64);
    CHECK(hist.min() == 0);
    CHECK(hist.max() == 63);
    CHECK(hist.percentile(0.50) == 31);
    CHECK(hist.percentile(1.00) == 63);

    hist.reset();
    for (std::uint64_t v = 1; v <= 10'000; ++v) {
        hist.record(v);
    }
    CHECK(hist.count() == 10'000);
    CHECK(hist.min() == 1);
    CHECK(hist.max() == 10'000);
    CHECK(std::fabs(hist.mean() - 5000.5) < 0.01);

    const std::uint64_t p50 = hist.percentile(0.50);
    const std::uint64_t p99 = hist.percentile(0.99);
    CHECK(p50 >= 5000 && p50 <= 5100);
    CHECK(p99 >= 9900 && p99 <= 10'000);

    // Check high dynamic range (>1e9 cycles).
    hist.record(2'500'000'000ULL);
    const std::uint64_t mx = hist.max();
    CHECK(mx == 2'500'000'000ULL);
    CHECK(lfq::HdrHistogram<>::memory_bytes() < 32 * 1024);
    std::printf("[PASS] HdrHistogram accuracy & fixed footprint (%zu bytes)\n",
                lfq::HdrHistogram<>::memory_bytes());
}

template <typename Queue>
void test_single_threaded_wraparound(const char* name) {
    Queue q;
    constexpr std::size_t cap = Queue::capacity();
    CHECK(q.empty_approx());

    std::uint64_t out = 0;
    CHECK(!q.try_pop(out));

    for (std::size_t i = 0; i < cap; ++i) {
        CHECK(q.try_push(static_cast<std::uint64_t>(i)));
    }
    CHECK(!q.try_push(999999));

    for (std::size_t i = 0; i < cap; ++i) {
        CHECK(q.try_pop(out));
        CHECK(out == i);
    }
    CHECK(!q.try_pop(out));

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
void test_zero_copy_spsc(const char* name) {
    Queue q;
    constexpr std::size_t cap = Queue::capacity();
    constexpr std::uint64_t kTotal = cap * 20;
    std::uint64_t pushed = 0;
    std::uint64_t popped = 0;

    while (popped < kTotal) {
        for (int b = 0; b < 7 && pushed < kTotal; ++b) {
            lfq::MarketTick* slot = q.try_reserve();
            if (!slot) break;
            slot->seq = pushed;
            slot->ingest_tsc = encode_payload(pushed);
            slot->price_ticks = static_cast<std::int64_t>(pushed * 5);
            q.commit();
            ++pushed;
        }
        for (int b = 0; b < 5 && popped < kTotal; ++b) {
            lfq::MarketTick* slot = q.try_peek();
            if (!slot) break;
            CHECK(slot->seq == popped);
            CHECK(slot->ingest_tsc == encode_payload(popped));
            CHECK(slot->price_ticks == static_cast<std::int64_t>(popped * 5));
            q.consume();
            ++popped;
        }
    }
    CHECK(q.empty_approx());
    std::printf("[PASS] zero-copy reserve/commit & peek/consume: %s\n", name);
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

void test_batched_spsc(int c0, int c1) {
    using Q = lfq::BatchedSpscRingBuffer<lfq::MarketTick, 1024, 64>;
    Q q;

    // Bulk batch push/pop test.
    std::vector<lfq::MarketTick> in_buf(100);
    std::vector<lfq::MarketTick> out_buf(100);
    for (std::size_t i = 0; i < in_buf.size(); ++i) {
        in_buf[i].seq = i;
        in_buf[i].ingest_tsc = encode_payload(i);
    }
    CHECK(q.try_push_batch(in_buf.data(), in_buf.size()) == 100);
    CHECK(q.try_pop_batch(out_buf.data(), out_buf.size()) == 100);
    for (std::size_t i = 0; i < out_buf.size(); ++i) {
        CHECK(out_buf[i].seq == i && out_buf[i].ingest_tsc == encode_payload(i));
    }

    // Multi-threaded deferred-publish test (non-multiple of batch size exercises flush).
    constexpr std::uint64_t kTotal = 500'013;
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> bad{0};

    std::thread p([&] {
        lfq::pin_current_thread(c0);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        for (std::uint64_t i = 0; i < kTotal; ++i) {
            lfq::MarketTick t{};
            t.seq = i;
            t.ingest_tsc = encode_payload(i);
            q.push_spin(t, lfq::AdaptiveBackoff<>{});
        }
        q.flush_producer();
    });
    std::thread c([&] {
        lfq::pin_current_thread(c1);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        lfq::MarketTick t{};
        for (std::uint64_t i = 0; i < kTotal; ++i) {
            q.pop_spin(t, lfq::AdaptiveBackoff<>{});
            if (t.seq != i || t.ingest_tsc != encode_payload(i)) {
                bad.fetch_add(1, std::memory_order_relaxed);
            }
        }
        q.flush_consumer();
    });

    start.store(true, std::memory_order_release);
    p.join();
    c.join();
    CHECK(bad.load() == 0);
    CHECK(q.empty_approx());
    std::printf("[PASS] BatchedSpsc bulk + deferred publish (%llu msgs)\n",
                static_cast<unsigned long long>(kTotal));
}

void test_spmc_broadcast() {
    constexpr std::size_t kConsumers = 3;
    constexpr std::uint64_t kTotal = 400'000;
    lfq::SpmcBroadcastBuffer<lfq::MarketTick, 1024, kConsumers> q;
    const auto cores = lfq::select_distinct_physical_cores(1 + kConsumers);

    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> bad{0};

    std::thread prod([&] {
        lfq::pin_current_thread(cores[0]);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        for (std::uint64_t i = 0; i < kTotal; ++i) {
            lfq::MarketTick* slot = nullptr;
            while (!(slot = q.try_reserve())) lfq::cpu_relax();
            slot->seq = i;
            slot->ingest_tsc = encode_payload(i);
            q.commit();
        }
    });

    std::vector<std::thread> consumers;
    for (std::size_t id = 0; id < kConsumers; ++id) {
        consumers.emplace_back([&, id] {
            lfq::pin_current_thread(cores[1 + id]);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            for (std::uint64_t i = 0; i < kTotal; ++i) {
                const lfq::MarketTick* slot = nullptr;
                while (!(slot = q.try_peek(id))) lfq::cpu_relax();
                if (slot->seq != i || slot->ingest_tsc != encode_payload(i)) {
                    bad.fetch_add(1, std::memory_order_relaxed);
                }
                q.consume(id);
            }
        });
    }

    start.store(true, std::memory_order_release);
    prod.join();
    for (auto& th : consumers) th.join();

    CHECK(bad.load() == 0);
    std::printf("[PASS] SpmcBroadcast zero-copy (1P%zuC, %llu ticks each)\n",
                kConsumers, static_cast<unsigned long long>(kTotal));
}

template <typename Queue>
void test_mpmc_stress(const char* name,
                      std::size_t num_producers,
                      std::size_t num_consumers,
                      std::uint64_t per_producer) {
    const std::uint64_t total = static_cast<std::uint64_t>(num_producers) * per_producer;
    Queue q;
    const auto cores = lfq::select_distinct_physical_cores(num_producers + num_consumers);

    std::vector<std::atomic<std::uint8_t>> seen(static_cast<std::size_t>(total));
    for (auto& s : seen) s.store(0, std::memory_order_relaxed);

    std::atomic<std::size_t> producers_done{0};
    std::atomic<std::uint64_t> consumed{0};
    std::atomic<std::uint64_t> bad_count{0};
    std::atomic<bool> start{false};

    std::vector<std::thread> producers;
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
            producers_done.fetch_add(1, std::memory_order_release);
        });
    }

    std::vector<std::thread> consumers;
    for (std::size_t c = 0; c < num_consumers; ++c) {
        consumers.emplace_back([&, c] {
            lfq::pin_current_thread(cores[(num_producers + c) % cores.size()]);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            lfq::MarketTick t{};
            std::uint64_t local_got = 0;
            auto check_item = [&](const lfq::MarketTick& item) {
                if (item.seq >= total || item.ingest_tsc != encode_payload(item.seq)) {
                    bad_count.fetch_add(1, std::memory_order_relaxed);
                } else if (seen[static_cast<std::size_t>(item.seq)].fetch_add(
                               1, std::memory_order_relaxed) != 0) {
                    bad_count.fetch_add(1, std::memory_order_relaxed);
                }
                ++local_got;
            };
            for (;;) {
                if (q.try_pop(t)) {
                    check_item(t);
                } else if (producers_done.load(std::memory_order_acquire) == num_producers) {
                    while (q.try_pop(t)) check_item(t);
                    break;
                } else {
                    lfq::cpu_relax();
                }
            }
            consumed.fetch_add(local_got, std::memory_order_relaxed);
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

void test_sharded_mpmc(std::size_t num_p, std::size_t num_c, std::uint64_t per_p) {
    const std::uint64_t total = static_cast<std::uint64_t>(num_p) * per_p;
    lfq::ShardedMpmcQueue<lfq::MarketTick, 256, 4, 4> q;
    const auto cores = lfq::select_distinct_physical_cores(num_p + num_c);

    std::vector<std::atomic<std::uint8_t>> seen(static_cast<std::size_t>(total));
    for (auto& s : seen) s.store(0, std::memory_order_relaxed);

    std::atomic<std::size_t> producers_done{0};
    std::atomic<std::uint64_t> consumed{0};
    std::atomic<std::uint64_t> bad{0};
    std::atomic<bool> start{false};

    std::vector<std::thread> threads;
    for (std::size_t p = 0; p < num_p; ++p) {
        threads.emplace_back([&, p] {
            lfq::pin_current_thread(cores[p % cores.size()]);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            for (std::uint64_t i = 0; i < per_p; ++i) {
                const std::uint64_t id = static_cast<std::uint64_t>(p) * per_p + i;
                lfq::MarketTick t{};
                t.seq = id;
                t.ingest_tsc = encode_payload(id);
                q.push_spin(p, t, num_c);
            }
            producers_done.fetch_add(1, std::memory_order_release);
        });
    }
    for (std::size_t c = 0; c < num_c; ++c) {
        threads.emplace_back([&, c] {
            lfq::pin_current_thread(cores[(num_p + c) % cores.size()]);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            lfq::MarketTick t{};
            std::uint64_t local_got = 0;
            auto check_item = [&](const lfq::MarketTick& item) {
                if (item.seq >= total || item.ingest_tsc != encode_payload(item.seq)) {
                    bad.fetch_add(1, std::memory_order_relaxed);
                } else if (seen[static_cast<std::size_t>(item.seq)].fetch_add(
                               1, std::memory_order_relaxed) != 0) {
                    bad.fetch_add(1, std::memory_order_relaxed);
                }
                ++local_got;
            };
            for (;;) {
                if (q.try_pop(c, t, num_p)) {
                    check_item(t);
                } else if (producers_done.load(std::memory_order_acquire) == num_p) {
                    while (q.try_pop(c, t, num_p)) check_item(t);
                    break;
                } else {
                    lfq::cpu_relax();
                }
            }
            consumed.fetch_add(local_got, std::memory_order_relaxed);
        });
    }
    start.store(true, std::memory_order_release);
    for (auto& th : threads) th.join();

    std::uint64_t missing = 0;
    for (auto& s : seen) {
        if (s.load(std::memory_order_relaxed) != 1) ++missing;
    }
    CHECK(bad.load() == 0);
    CHECK(missing == 0);
    CHECK(consumed.load() == total);
    CHECK(q.empty_approx());
    std::printf("[PASS] ShardedMpmc crossbar (%zuP%zuC, %llu msgs)\n",
                num_p, num_c, static_cast<unsigned long long>(total));
}

template <typename Queue>
void test_mpmc_nontrivial_mt(const char* name) {
    TrackedObj::live.store(0, std::memory_order_relaxed);
    constexpr std::uint64_t kPerProd = 25'000;
    constexpr std::size_t kP = 2;
    constexpr std::size_t kC = 2;
    constexpr std::uint64_t kTotal = kP * kPerProd;
    {
        Queue q;
        std::atomic<std::uint64_t> sum_expected{0};
        std::atomic<std::uint64_t> sum_got{0};
        std::atomic<std::size_t> prod_done{0};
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
                prod_done.fetch_add(1, std::memory_order_release);
            });
        }
        for (std::size_t c = 0; c < kC; ++c) {
            threads.emplace_back([&] {
                TrackedObj out(0);
                std::uint64_t local_sum = 0;
                std::uint64_t local_got = 0;
                for (;;) {
                    if (q.try_pop(out)) {
                        if (!out.valid(out.id)) bad.fetch_add(1, std::memory_order_relaxed);
                        local_sum += out.id;
                        ++local_got;
                    } else if (prod_done.load(std::memory_order_acquire) == kP) {
                        while (q.try_pop(out)) {
                            if (!out.valid(out.id)) bad.fetch_add(1, std::memory_order_relaxed);
                            local_sum += out.id;
                            ++local_got;
                        }
                        break;
                    } else {
                        lfq::cpu_relax();
                    }
                }
                consumed.fetch_add(local_got, std::memory_order_relaxed);
                sum_got.fetch_add(local_sum, std::memory_order_relaxed);
            });
        }
        for (auto& th : threads) th.join();
        CHECK(bad.load() == 0);
        CHECK(consumed.load() == kTotal);
        CHECK(sum_got.load() == sum_expected.load());
    }
    CHECK(TrackedObj::live.load() == 0);
    std::printf("[PASS] MPMC move-only TrackedObj MT (2P2C, %llu msgs, live=0): %s\n",
                static_cast<unsigned long long>(kTotal), name);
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
    CHECK(q.size_locked() == 0);
    std::printf("[PASS] MutexQueue blocking FIFO + close + size_locked (%llu msgs)\n",
                static_cast<unsigned long long>(kTotal));
}

void test_shm_ring_inproc() {
    using Ring = lfq::ShmSpscRingBuffer<lfq::MarketTick, 64>;
    auto ring = std::make_unique<Ring>();
    CHECK(!ring->validate_peer());
    ring->init_creator();
    CHECK(ring->validate_peer());

    lfq::MarketTick t{};
    for (std::uint64_t i = 0; i < 64; ++i) {
        t.seq = i;
        t.ingest_tsc = encode_payload(i);
        CHECK(ring->try_push(t));
    }
    CHECK(!ring->try_push(t));
    for (std::uint64_t i = 0; i < 64; ++i) {
        CHECK(ring->try_pop(t));
        CHECK(t.seq == i && t.ingest_tsc == encode_payload(i));
    }
    CHECK(!ring->try_pop(t));
    std::printf("[PASS] ShmSpscRingBuffer init/validate/wraparound\n");
}

} // namespace

int main() {
    const auto cores = lfq::select_distinct_physical_cores(2);
    std::printf("Running lock-free ring buffer test suite (logical CPUs=%d, pinned pair=%d,%d)\n",
                lfq::logical_core_count(), cores[0], cores[1]);

    static_assert(alignof(lfq::detail::SpscIndexStorage<true, 64>::ProducerState) == 64);
    static_assert(alignof(lfq::detail::SpscIndexStorage<true, 128>::ProducerState) == 128);
    static_assert(sizeof(lfq::detail::SpscIndexStorage<true, 128>) >= 256);
    static_assert(alignof(lfq::detail::MpmcCell<lfq::MarketTick, true, 64>) == 64);
    static_assert(alignof(lfq::detail::MpmcCell<lfq::MarketTick, true, 128>) == 128);

    // 1. Histogram & shared-memory ring sanity.
    test_hdr_histogram();
    test_shm_ring_inproc();

    // 2. Single-threaded wraparound across classic, colocated, inline, 128B, Vyukov, SCQ.
    test_single_threaded_wraparound<lfq::SpscRingBuffer<std::uint64_t, 64, true, true>>(
        "SPSC(pad=1,shadow=1,64B)");
    test_single_threaded_wraparound<lfq::SpscRingBuffer<std::uint64_t, 64, false, false>>(
        "SPSC(pad=0,shadow=0)");
    test_single_threaded_wraparound<lfq::SpscRingBuffer<std::uint64_t, 64, true, true, 128, true>>(
        "SPSC(128B,inline)");
    test_single_threaded_wraparound<lfq::SpscSeqRingBuffer<std::uint64_t, 64>>(
        "SPSC-seq(64B)");
    test_single_threaded_wraparound<lfq::SpscSeqRingBuffer<std::uint64_t, 64, 128, true>>(
        "SPSC-seq(128B,inline)");
    test_single_threaded_wraparound<lfq::MpmcRingBuffer<std::uint64_t, 64, true, 64>>(
        "MPMC-Vyukov(64B)");
    test_single_threaded_wraparound<lfq::MpmcRingBuffer<std::uint64_t, 64, true, 128>>(
        "MPMC-Vyukov(128B)");
    test_single_threaded_wraparound<lfq::MpmcRingBuffer<std::uint64_t, 64, false>>(
        "MPMC-Vyukov(pad=0)");
    test_single_threaded_wraparound<lfq::ScqMpmcQueue<std::uint64_t, 64>>(
        "MPMC-SCQ(FAA,64B)");

    // 3. Zero-copy API.
    test_zero_copy_spsc<lfq::SpscRingBuffer<lfq::MarketTick, 64, true, true, 64, true>>(
        "SPSC(inline)");
    test_zero_copy_spsc<lfq::SpscSeqRingBuffer<lfq::MarketTick, 64, 64, true>>(
        "SPSC-seq(inline)");

    // 4. Non-trivial lifetime & destructor cleanup.
    test_nontrivial_lifetime<lfq::SpscRingBuffer<TrackedObj, 32, true, true>>(
        "SPSC(64B)");
    test_nontrivial_lifetime<lfq::SpscSeqRingBuffer<TrackedObj, 32>>(
        "SPSC-seq(64B)");
    test_nontrivial_lifetime<lfq::MpmcRingBuffer<TrackedObj, 32, true>>(
        "MPMC-Vyukov(64B)");
    test_nontrivial_lifetime<lfq::ScqMpmcQueue<TrackedObj, 32>>(
        "MPMC-SCQ(FAA,64B)");

    // 5. SPSC multi-threaded stress (incl. 128B, inline, batched).
    constexpr std::uint64_t kSpscMsgs = 500'000;
    test_spsc_stress<lfq::SpscRingBuffer<lfq::MarketTick, 1024, false, false>>(
        "SPSC(pad=0,shadow=0)", kSpscMsgs, cores[0], cores[1]);
    test_spsc_stress<lfq::SpscRingBuffer<lfq::MarketTick, 1024, true, false>>(
        "SPSC(pad=1,shadow=0)", kSpscMsgs, cores[0], cores[1]);
    test_spsc_stress<lfq::SpscRingBuffer<lfq::MarketTick, 1024, false, true>>(
        "SPSC(pad=0,shadow=1)", kSpscMsgs, cores[0], cores[1]);
    test_spsc_stress<lfq::SpscRingBuffer<lfq::MarketTick, 1024, true, true, 64, true>>(
        "SPSC(64B,inline)", kSpscMsgs, cores[0], cores[1]);
    test_spsc_stress<lfq::SpscSeqRingBuffer<lfq::MarketTick, 1024, 64, false>>(
        "SPSC-seq(64B)", kSpscMsgs, cores[0], cores[1]);
    test_spsc_stress<lfq::SpscSeqRingBuffer<lfq::MarketTick, 512, 128, true>>(
        "SPSC-seq(128B,inline)", kSpscMsgs, cores[0], cores[1]);
    test_batched_spsc(cores[0], cores[1]);

    // 6. SPMC zero-copy broadcast (1P3C).
    test_spmc_broadcast();

    // 7. MPMC exact-once delivery: Vyukov (64B/128B), SCQ (FAA, incl. tiny Cap=4/16!), Sharded crossbar.
    test_mpmc_stress<lfq::MpmcRingBuffer<lfq::MarketTick, 1024, true, 64>>(
        "Vyukov(64B,cap=1024)", 2, 2, 200'000);
    test_mpmc_stress<lfq::MpmcRingBuffer<lfq::MarketTick, 256, true, 128>>(
        "Vyukov(128B,cap=256)", 4, 4, 100'000);
    test_mpmc_stress<lfq::MpmcRingBuffer<lfq::MarketTick, 256, false>>(
        "Vyukov(pad=0,cap=256)", 4, 4, 100'000);

    test_mpmc_stress<lfq::ScqMpmcQueue<lfq::MarketTick, 4>>(
        "SCQ-FAA(cap=4)", 4, 4, 25'000);
    test_mpmc_stress<lfq::ScqMpmcQueue<lfq::MarketTick, 16>>(
        "SCQ-FAA(cap=16)", 1, 4, 100'000);
    test_mpmc_stress<lfq::ScqMpmcQueue<lfq::MarketTick, 16>>(
        "SCQ-FAA(cap=16)", 4, 1, 50'000);
    test_mpmc_stress<lfq::ScqMpmcQueue<lfq::MarketTick, 256>>(
        "SCQ-FAA(cap=256)", 4, 4, 100'000);

    test_sharded_mpmc(2, 2, 200'000);
    test_sharded_mpmc(4, 4, 150'000);

    // 8. Non-trivial move-only multi-threaded stress.
    test_spsc_nontrivial_mt();
    test_mpmc_nontrivial_mt<lfq::MpmcRingBuffer<TrackedObj, 256>>("Vyukov");
    test_mpmc_nontrivial_mt<lfq::ScqMpmcQueue<TrackedObj, 64>>("SCQ-FAA");

    // 9. Baseline MutexQueue.
    test_mutex_queue_blocking();

    if (g_failures != 0) {
        std::fprintf(stderr, "\nFAILED: %d check(s) failed.\n", g_failures);
        return EXIT_FAILURE;
    }
    std::printf("\nALL TESTS PASSED.\n");
    return EXIT_SUCCESS;
}
