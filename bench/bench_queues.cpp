#include "backoff.hpp"
#include "batched_spsc.hpp"
#include "latency_stats.hpp"
#include "market_tick.hpp"
#include "mpmc_ring_buffer.hpp"
#include "mutex_queue.hpp"
#include "platform.hpp"
#include "scq_mpmc_queue.hpp"
#include "sharded_mpmc_queue.hpp"
#include "spmc_broadcast.hpp"
#include "spsc_ring_buffer.hpp"
#include "spsc_seq_ring_buffer.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

namespace {

struct Config {
    std::size_t ping_pong_iters = 200'000;
    std::size_t ping_pong_warmup = 20'000;
    std::size_t mutex_ping_pong_iters = 30'000;
    std::size_t mutex_ping_pong_warmup = 3'000;
    std::uint64_t stream_msgs = 10'000'000;
    std::uint64_t mutex_stream_msgs = 1'000'000;
    std::uint64_t mpmc_scale_msgs = 4'000'000;
    std::uint64_t sweep_msgs = 5'000'000;
    int core_a = -1;
    int core_b = -1;
    bool enable_pin = true;
};

template <std::size_t Bytes>
struct SizedPayload {
    std::uint64_t seq = 0;
    std::uint8_t pad[Bytes - sizeof(std::uint64_t)]{};
};

template <>
struct SizedPayload<8> {
    std::uint64_t seq = 0;
};

bool parse_u64(const char* s, std::uint64_t& out) {
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s, &end, 10);
    if (!end || *end != '\0') return false;
    out = static_cast<std::uint64_t>(v);
    return true;
}

bool parse_int(const char* s, int& out) {
    char* end = nullptr;
    const long v = std::strtol(s, &end, 10);
    if (!end || *end != '\0') return false;
    out = static_cast<int>(v);
    return true;
}

Config parse_args(int argc, char** argv) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::uint64_t v = 0;
        int iv = 0;
        if (std::strcmp(argv[i], "--iters") == 0 && i + 1 < argc && parse_u64(argv[++i], v)) {
            cfg.ping_pong_iters = static_cast<std::size_t>(v);
        } else if (std::strcmp(argv[i], "--msgs") == 0 && i + 1 < argc && parse_u64(argv[++i], v)) {
            cfg.stream_msgs = v;
        } else if (std::strcmp(argv[i], "--mpmc-msgs") == 0 && i + 1 < argc && parse_u64(argv[++i], v)) {
            cfg.mpmc_scale_msgs = v;
        } else if (std::strcmp(argv[i], "--core-a") == 0 && i + 1 < argc && parse_int(argv[++i], iv)) {
            cfg.core_a = iv;
        } else if (std::strcmp(argv[i], "--core-b") == 0 && i + 1 < argc && parse_int(argv[++i], iv)) {
            cfg.core_b = iv;
        } else if (std::strcmp(argv[i], "--no-pin") == 0) {
            cfg.enable_pin = false;
        } else if (std::strcmp(argv[i], "--help") == 0 || std::strcmp(argv[i], "-h") == 0) {
            std::printf("Usage: bench_queues [--iters N] [--msgs N] [--mpmc-msgs N] "
                        "[--core-a C] [--core-b C] [--no-pin]\n");
            std::exit(EXIT_SUCCESS);
        }
    }
    return cfg;
}

template <typename Queue, typename Backoff = lfq::PauseBackoff>
lfq::LatencySummary bench_ping_pong_lockfree(std::size_t warmup,
                                             std::size_t iters,
                                             int core_a,
                                             int core_b,
                                             bool pin,
                                             double tsc_ghz) {
    Queue q_fwd;
    Queue q_rev;
    std::vector<std::uint64_t> samples(iters, 0);
    std::atomic<bool> ready{false};
    std::atomic<bool> go{false};

    std::thread pong([&] {
        if (pin) lfq::pin_current_thread(core_b);
        ready.store(true, std::memory_order_release);
        while (!go.load(std::memory_order_acquire)) lfq::cpu_relax();

        lfq::MarketTick t{};
        Backoff bo{};
        const std::size_t total = warmup + iters;
        for (std::size_t i = 0; i < total; ++i) {
            bo.reset();
            while (!q_fwd.try_pop(t)) bo();
            bo.reset();
            while (!q_rev.try_push(t)) bo();
        }
    });

    if (pin) lfq::pin_current_thread(core_a);
    while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
    go.store(true, std::memory_order_release);

    lfq::MarketTick send_tick{};
    lfq::MarketTick recv_tick{};
    Backoff bo{};
    for (std::size_t i = 0; i < warmup; ++i) {
        send_tick.seq = i;
        bo.reset();
        while (!q_fwd.try_push(send_tick)) bo();
        bo.reset();
        while (!q_rev.try_pop(recv_tick)) bo();
    }

    for (std::size_t i = 0; i < iters; ++i) {
        send_tick.seq = i;
        const std::uint64_t t0 = lfq::rdtsc_start();
        bo.reset();
        while (!q_fwd.try_push(send_tick)) bo();
        bo.reset();
        while (!q_rev.try_pop(recv_tick)) bo();
        const std::uint64_t t1 = lfq::rdtsc_end();
        samples[i] = (t1 >= t0) ? (t1 - t0) : 0;
    }

    pong.join();
    return lfq::summarize_latencies(samples, tsc_ghz);
}

lfq::LatencySummary bench_ping_pong_mutex(std::size_t warmup,
                                          std::size_t iters,
                                          int core_a,
                                          int core_b,
                                          bool pin,
                                          double tsc_ghz) {
    lfq::MutexQueue<lfq::MarketTick, 1024> q_fwd;
    lfq::MutexQueue<lfq::MarketTick, 1024> q_rev;
    std::vector<std::uint64_t> samples(iters, 0);
    std::atomic<bool> ready{false};
    std::atomic<bool> go{false};

    std::thread pong([&] {
        if (pin) lfq::pin_current_thread(core_b);
        ready.store(true, std::memory_order_release);
        while (!go.load(std::memory_order_acquire)) lfq::cpu_relax();

        lfq::MarketTick t{};
        for (std::size_t i = 0; i < warmup + iters; ++i) {
            q_fwd.pop_blocking(t);
            q_rev.push_blocking(t);
        }
    });

    if (pin) lfq::pin_current_thread(core_a);
    while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
    go.store(true, std::memory_order_release);

    lfq::MarketTick send_tick{};
    lfq::MarketTick recv_tick{};
    for (std::size_t i = 0; i < warmup; ++i) {
        send_tick.seq = i;
        q_fwd.push_blocking(send_tick);
        q_rev.pop_blocking(recv_tick);
    }
    for (std::size_t i = 0; i < iters; ++i) {
        send_tick.seq = i;
        const std::uint64_t t0 = lfq::rdtsc_start();
        q_fwd.push_blocking(send_tick);
        q_rev.pop_blocking(recv_tick);
        const std::uint64_t t1 = lfq::rdtsc_end();
        samples[i] = (t1 >= t0) ? (t1 - t0) : 0;
    }

    pong.join();
    return lfq::summarize_latencies(samples, tsc_ghz);
}

struct StreamResult {
    double mmsgs_per_sec = 0.0;
    double elapsed_ms = 0.0;
    std::uint64_t checksum = 0;
};

template <typename Queue, bool ZeroCopy = false, bool Flush = false>
StreamResult bench_stream_lockfree(std::uint64_t msgs,
                                   int core_prod,
                                   int core_cons,
                                   bool pin) {
    Queue q;
    std::atomic<bool> ready{false};
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> checksum{0};

    std::thread consumer([&] {
        if (pin) lfq::pin_current_thread(core_cons);
        ready.store(true, std::memory_order_release);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        lfq::MarketTick t{};
        std::uint64_t acc = 0;
        for (std::uint64_t i = 0; i < msgs; ++i) {
            if constexpr (ZeroCopy) {
                const lfq::MarketTick* slot = nullptr;
                while (!(slot = q.try_peek())) lfq::cpu_relax();
                acc += slot->seq ^ static_cast<std::uint64_t>(slot->price_ticks);
                q.consume();
            } else {
                q.pop_spin(t);
                acc += t.seq ^ static_cast<std::uint64_t>(t.price_ticks);
            }
        }
        if constexpr (Flush) q.flush_consumer();
        checksum.store(acc, std::memory_order_relaxed);
    });

    std::thread producer([&] {
        if (pin) lfq::pin_current_thread(core_prod);
        while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        lfq::MarketTick t{};
        t.price_ticks = 2'250'000;
        t.quantity = 100;
        for (std::uint64_t i = 0; i < msgs; ++i) {
            if constexpr (ZeroCopy) {
                lfq::MarketTick* slot = nullptr;
                while (!(slot = q.try_reserve())) lfq::cpu_relax();
                slot->seq = i;
                slot->price_ticks = 2'250'000;
                slot->quantity = 100;
                q.commit();
            } else {
                t.seq = i;
                q.push_spin(t);
            }
        }
        if constexpr (Flush) q.flush_producer();
    });

    while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    producer.join();
    consumer.join();
    const auto t1 = std::chrono::steady_clock::now();

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    return StreamResult{(static_cast<double>(msgs) / sec) / 1e6, sec * 1e3, checksum.load()};
}

template <std::size_t Batch>
StreamResult bench_stream_bulk(std::uint64_t msgs,
                               int core_prod,
                               int core_cons,
                               bool pin) {
    lfq::BatchedSpscRingBuffer<lfq::MarketTick, 1024, Batch> q;
    std::atomic<bool> ready{false};
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> checksum{0};

    std::thread consumer([&] {
        if (pin) lfq::pin_current_thread(core_cons);
        ready.store(true, std::memory_order_release);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        lfq::MarketTick buf[Batch]{};
        std::uint64_t got = 0;
        std::uint64_t acc = 0;
        while (got < msgs) {
            const std::size_t n = q.try_pop_batch(buf, Batch);
            if (n == 0) {
                lfq::cpu_relax();
                continue;
            }
            for (std::size_t i = 0; i < n; ++i) {
                acc += buf[i].seq ^ static_cast<std::uint64_t>(buf[i].price_ticks);
            }
            got += n;
        }
        checksum.store(acc, std::memory_order_relaxed);
    });

    std::thread producer([&] {
        if (pin) lfq::pin_current_thread(core_prod);
        while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        lfq::MarketTick buf[Batch]{};
        for (std::size_t i = 0; i < Batch; ++i) {
            buf[i].price_ticks = 2'250'000;
            buf[i].quantity = 100;
        }
        std::uint64_t sent = 0;
        while (sent < msgs) {
            const std::size_t want = static_cast<std::size_t>(std::min<std::uint64_t>(Batch, msgs - sent));
            for (std::size_t i = 0; i < want; ++i) buf[i].seq = sent + i;
            std::size_t off = 0;
            while (off < want) {
                const std::size_t n = q.try_push_batch(buf + off, want - off);
                if (n == 0) lfq::cpu_relax();
                else off += n;
            }
            sent += want;
        }
    });

    while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    producer.join();
    consumer.join();
    const auto t1 = std::chrono::steady_clock::now();

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    return StreamResult{(static_cast<double>(msgs) / sec) / 1e6, sec * 1e3, checksum.load()};
}

StreamResult bench_stream_mutex(std::uint64_t msgs,
                                int core_prod,
                                int core_cons,
                                bool pin) {
    lfq::MutexQueue<lfq::MarketTick, 1024> q;
    std::atomic<bool> ready{false};
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> checksum{0};

    std::thread consumer([&] {
        if (pin) lfq::pin_current_thread(core_cons);
        ready.store(true, std::memory_order_release);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        lfq::MarketTick t{};
        std::uint64_t acc = 0;
        for (std::uint64_t i = 0; i < msgs; ++i) {
            q.pop_blocking(t);
            acc += t.seq ^ static_cast<std::uint64_t>(t.price_ticks);
        }
        checksum.store(acc, std::memory_order_relaxed);
    });

    std::thread producer([&] {
        if (pin) lfq::pin_current_thread(core_prod);
        while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        lfq::MarketTick t{};
        t.price_ticks = 2'250'000;
        t.quantity = 100;
        for (std::uint64_t i = 0; i < msgs; ++i) {
            t.seq = i;
            q.push_blocking(t);
        }
    });

    while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    producer.join();
    consumer.join();
    const auto t1 = std::chrono::steady_clock::now();

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    return StreamResult{(static_cast<double>(msgs) / sec) / 1e6, sec * 1e3, checksum.load()};
}

template <typename Queue>
StreamResult bench_mpmc_scaling(std::size_t num_p,
                                std::size_t num_c,
                                std::uint64_t total_msgs,
                                const std::vector<int>& cores,
                                bool pin) {
    Queue q;
    const std::uint64_t per_p = total_msgs / num_p;
    const std::uint64_t actual_total = per_p * num_p;

    std::atomic<std::size_t> ready_count{0};
    std::atomic<std::size_t> producers_done{0};
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> consumed{0};
    std::atomic<std::uint64_t> checksum{0};

    std::vector<std::thread> threads;
    for (std::size_t p = 0; p < num_p; ++p) {
        threads.emplace_back([&, p] {
            if (pin) lfq::pin_current_thread(cores[p % cores.size()]);
            ready_count.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            lfq::MarketTick t{};
            t.price_ticks = 2'250'000;
            const std::uint64_t base = static_cast<std::uint64_t>(p) * per_p;
            for (std::uint64_t i = 0; i < per_p; ++i) {
                t.seq = base + i;
                q.push_spin(t);
            }
            producers_done.fetch_add(1, std::memory_order_release);
        });
    }
    for (std::size_t c = 0; c < num_c; ++c) {
        threads.emplace_back([&, c] {
            if (pin) lfq::pin_current_thread(cores[(num_p + c) % cores.size()]);
            ready_count.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            lfq::MarketTick t{};
            std::uint64_t acc = 0;
            std::uint64_t got = 0;
            for (;;) {
                if (q.try_pop(t)) {
                    acc += t.seq;
                    ++got;
                } else if (producers_done.load(std::memory_order_acquire) == num_p) {
                    while (q.try_pop(t)) {
                        acc += t.seq;
                        ++got;
                    }
                    break;
                } else {
                    lfq::cpu_relax();
                }
            }
            consumed.fetch_add(got, std::memory_order_relaxed);
            checksum.fetch_add(acc, std::memory_order_relaxed);
        });
    }

    while (ready_count.load(std::memory_order_acquire) < num_p + num_c) lfq::cpu_relax();
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    for (auto& th : threads) th.join();
    const auto t1 = std::chrono::steady_clock::now();

    if (consumed.load() != actual_total) {
        std::fprintf(stderr, "ERROR: MPMC count mismatch (%llu vs %llu)\n",
                     static_cast<unsigned long long>(consumed.load()),
                     static_cast<unsigned long long>(actual_total));
    }
    const double sec = std::chrono::duration<double>(t1 - t0).count();
    return StreamResult{(static_cast<double>(actual_total) / sec) / 1e6, sec * 1e3, checksum.load()};
}

StreamResult bench_sharded_scaling(std::size_t num_p,
                                   std::size_t num_c,
                                   std::uint64_t total_msgs,
                                   const std::vector<int>& cores,
                                   bool pin) {
    lfq::ShardedMpmcQueue<lfq::MarketTick, 1024, 4, 4> q;
    const std::uint64_t per_p = total_msgs / num_p;
    const std::uint64_t actual_total = per_p * num_p;

    std::atomic<std::size_t> ready_count{0};
    std::atomic<std::size_t> producers_done{0};
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> consumed{0};
    std::atomic<std::uint64_t> checksum{0};

    std::vector<std::thread> threads;
    for (std::size_t p = 0; p < num_p; ++p) {
        threads.emplace_back([&, p] {
            if (pin) lfq::pin_current_thread(cores[p % cores.size()]);
            ready_count.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            lfq::MarketTick t{};
            const std::uint64_t base = static_cast<std::uint64_t>(p) * per_p;
            for (std::uint64_t i = 0; i < per_p; ++i) {
                t.seq = base + i;
                q.push_spin(p, t, num_c);
            }
            producers_done.fetch_add(1, std::memory_order_release);
        });
    }
    for (std::size_t c = 0; c < num_c; ++c) {
        threads.emplace_back([&, c] {
            if (pin) lfq::pin_current_thread(cores[(num_p + c) % cores.size()]);
            ready_count.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            lfq::MarketTick t{};
            std::uint64_t acc = 0;
            std::uint64_t got = 0;
            for (;;) {
                if (q.try_pop(c, t, num_p)) {
                    acc += t.seq;
                    ++got;
                } else if (producers_done.load(std::memory_order_acquire) == num_p) {
                    while (q.try_pop(c, t, num_p)) {
                        acc += t.seq;
                        ++got;
                    }
                    break;
                } else {
                    lfq::cpu_relax();
                }
            }
            consumed.fetch_add(got, std::memory_order_relaxed);
            checksum.fetch_add(acc, std::memory_order_relaxed);
        });
    }

    while (ready_count.load(std::memory_order_acquire) < num_p + num_c) lfq::cpu_relax();
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    for (auto& th : threads) th.join();
    const auto t1 = std::chrono::steady_clock::now();

    if (consumed.load() != actual_total) {
        std::fprintf(stderr, "ERROR: Sharded count mismatch\n");
    }
    const double sec = std::chrono::duration<double>(t1 - t0).count();
    return StreamResult{(static_cast<double>(actual_total) / sec) / 1e6, sec * 1e3, checksum.load()};
}

template <typename Payload, typename Queue, bool Flush = false>
double bench_sized_stream(std::uint64_t msgs, int core_a, int core_b, bool pin) {
    Queue q;
    std::atomic<bool> ready{false};
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> acc_out{0};

    std::thread cons([&] {
        if (pin) lfq::pin_current_thread(core_b);
        ready.store(true, std::memory_order_release);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        Payload p{};
        std::uint64_t acc = 0;
        for (std::uint64_t i = 0; i < msgs; ++i) {
            q.pop_spin(p);
            acc += p.seq;
        }
        if constexpr (Flush) q.flush_consumer();
        acc_out.store(acc, std::memory_order_relaxed);
    });
    std::thread prod([&] {
        if (pin) lfq::pin_current_thread(core_a);
        while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        Payload p{};
        for (std::uint64_t i = 0; i < msgs; ++i) {
            p.seq = i;
            q.push_spin(p);
        }
        if constexpr (Flush) q.flush_producer();
    });

    while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    prod.join();
    cons.join();
    const auto t1 = std::chrono::steady_clock::now();
    (void)acc_out.load();
    return (static_cast<double>(msgs) / std::chrono::duration<double>(t1 - t0).count()) / 1e6;
}

template <std::size_t Bytes>
void print_sweep_row(std::uint64_t msgs, int core_a, int core_b, bool pin) {
    using P = SizedPayload<Bytes>;
    const double spsc_classic = bench_sized_stream<P, lfq::SpscRingBuffer<P, 1024, true, true>>(
        msgs, core_a, core_b, pin);
    const double spsc_batch64 = bench_sized_stream<P, lfq::BatchedSpscRingBuffer<P, 1024, 64>, true>(
        msgs, core_a, core_b, pin);
    const double spsc_seq = bench_sized_stream<P, lfq::SpscSeqRingBuffer<P, 1024>>(
        msgs, core_a, core_b, pin);
    std::printf("%6zu B | %14.2f | %15.2f | %13.2f\n",
                Bytes, spsc_classic, spsc_batch64, spsc_seq);
}

void bench_spmc_broadcast(std::uint64_t msgs, const std::vector<int>& cores, bool pin) {
    constexpr std::size_t kC = 3;
    lfq::SpmcBroadcastBuffer<lfq::MarketTick, 4096, kC> q;
    std::atomic<std::size_t> ready{0};
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> checksum{0};

    std::vector<std::thread> consumers;
    for (std::size_t id = 0; id < kC; ++id) {
        consumers.emplace_back([&, id] {
            if (pin) lfq::pin_current_thread(cores[1 + id]);
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
            std::uint64_t acc = 0;
            for (std::uint64_t i = 0; i < msgs; ++i) {
                const lfq::MarketTick* slot = nullptr;
                while (!(slot = q.try_peek(id))) lfq::cpu_relax();
                acc += slot->seq;
                q.consume(id);
            }
            checksum.fetch_add(acc, std::memory_order_relaxed);
        });
    }

    std::thread prod([&] {
        if (pin) lfq::pin_current_thread(cores[0]);
        while (ready.load(std::memory_order_acquire) < kC) lfq::cpu_relax();
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        for (std::uint64_t i = 0; i < msgs; ++i) {
            lfq::MarketTick* slot = nullptr;
            while (!(slot = q.try_reserve())) lfq::cpu_relax();
            slot->seq = i;
            q.commit();
        }
    });

    while (ready.load(std::memory_order_acquire) < kC) lfq::cpu_relax();
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    prod.join();
    for (auto& th : consumers) th.join();
    const auto t1 = std::chrono::steady_clock::now();

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    const double per_cons = (static_cast<double>(msgs) / sec) / 1e6;
    std::printf("SpmcBroadcast 1P%zuC zero-copy: %.2f M ticks/s/consumer (%.2f M fan-out deliveries/s, checksum=0x%llx)\n",
                kC, per_cons, per_cons * static_cast<double>(kC),
                static_cast<unsigned long long>(checksum.load()));
}

void print_stream_row(const char* label, std::uint64_t msgs, const StreamResult& r) {
    const double ns_per_msg = (r.elapsed_ms * 1e6) / static_cast<double>(msgs);
    std::printf("%-32s | %10.2f | %9.1f | %9.2f | 0x%016llx\n",
                label, r.mmsgs_per_sec, ns_per_msg, r.elapsed_ms,
                static_cast<unsigned long long>(r.checksum));
}

} // namespace

int main(int argc, char** argv) {
    const Config cfg = parse_args(argc, argv);

    const auto phys_cores = lfq::discover_physical_cores();
    const auto picked = lfq::select_distinct_physical_cores(8);
    const int core_a = cfg.core_a >= 0 ? cfg.core_a : picked[0];
    const int core_b = cfg.core_b >= 0 ? cfg.core_b : picked[1];
    const auto smt_pair = lfq::find_smt_pair();

    if (cfg.enable_pin) lfq::pin_current_thread(core_a);
    const double tsc_ghz = lfq::calibrate_tsc_ghz(100);

    std::printf("=== Lock-Free Ring Buffer Benchmark Suite ===\n");
    std::printf("Logical CPUs      : %d | Physical cores: %zu\n",
                lfq::logical_core_count(), phys_cores.size());
    std::printf("Invariant TSC     : %s | Calibrated TSC: %.4f GHz\n",
                lfq::has_invariant_tsc() ? "yes" : "no", tsc_ghz);
    std::printf("Thread pinning    : %s (A=core %d, B=core %d; SMT=%d,%d)\n",
                cfg.enable_pin ? "enabled" : "disabled",
                core_a, core_b, smt_pair.first, smt_pair.second);
    std::printf("Message type      : MarketTick (%zu bytes), Queue Capacity = 1024\n",
                sizeof(lfq::MarketTick));

    using SpscRaw = lfq::SpscRingBuffer<lfq::MarketTick, 1024, false, false>;
    using SpscOpt = lfq::SpscRingBuffer<lfq::MarketTick, 1024, true, true, 64, false>;
    using SpscInl = lfq::SpscRingBuffer<lfq::MarketTick, 1024, true, true, 64, true>;
    using SpscBat = lfq::BatchedSpscRingBuffer<lfq::MarketTick, 1024, 64>;
    using SpscSeq64 = lfq::SpscSeqRingBuffer<lfq::MarketTick, 1024, 64, false>;
    using SpscSeq128 = lfq::SpscSeqRingBuffer<lfq::MarketTick, 1024, 128, false>;
    using SpscSeqInl = lfq::SpscSeqRingBuffer<lfq::MarketTick, 1024, 64, true>;
    using MpmcRaw = lfq::MpmcRingBuffer<lfq::MarketTick, 1024, false, 64>;
    using Mpmc64 = lfq::MpmcRingBuffer<lfq::MarketTick, 1024, true, 64>;
    using Mpmc128 = lfq::MpmcRingBuffer<lfq::MarketTick, 1024, true, 128>;
    using Scq64 = lfq::ScqMpmcQueue<lfq::MarketTick, 1024, 64>;

    // --- 1. Ping-Pong RTT Latency ---
    std::printf("\n[1] Ping-Pong RTT Latency (Lock-free: %zu samples | Mutex+CV: %zu samples)\n",
                cfg.ping_pong_iters, cfg.mutex_ping_pong_iters);
    struct Entry { const char* label; lfq::LatencySummary s; };
    std::vector<Entry> pp;
    pp.push_back({"SPSC(pad=0, shadow=0)",
                  bench_ping_pong_lockfree<SpscRaw>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC(pad=1, shadow=1, 64B)",
                  bench_ping_pong_lockfree<SpscOpt>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC-seq (64B, PauseBackoff)",
                  bench_ping_pong_lockfree<SpscSeq64>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC-seq (64B, Adaptive)",
                  bench_ping_pong_lockfree<SpscSeq64, lfq::AdaptiveBackoff<>>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC-seq (64B, BusySpin)",
                  bench_ping_pong_lockfree<SpscSeq64, lfq::BusySpinBackoff>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC-seq (128B)",
                  bench_ping_pong_lockfree<SpscSeq128>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC-seq (64B, inline)",
                  bench_ping_pong_lockfree<SpscSeqInl>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC-seq (SMT siblings)",
                  bench_ping_pong_lockfree<SpscSeq64>(cfg.ping_pong_warmup, cfg.ping_pong_iters, smt_pair.first, smt_pair.second, true, tsc_ghz)});
    pp.push_back({"SPSC-seq (unpinned)",
                  bench_ping_pong_lockfree<SpscSeq64>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, false, tsc_ghz)});
    pp.push_back({"MPMC Vyukov (64B)",
                  bench_ping_pong_lockfree<Mpmc64>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"MPMC Vyukov (128B)",
                  bench_ping_pong_lockfree<Mpmc128>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"MPMC SCQ (FAA, 64B)",
                  bench_ping_pong_lockfree<Scq64>(cfg.ping_pong_warmup, cfg.ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"std::mutex + condition_var",
                  bench_ping_pong_mutex(cfg.mutex_ping_pong_warmup, cfg.mutex_ping_pong_iters, core_a, core_b, cfg.enable_pin, tsc_ghz)});

    lfq::print_latency_header("RTT ns");
    for (const auto& e : pp) lfq::print_latency_row(e.label, e.s);

    // --- 2. Sustained Streaming Throughput ---
    std::printf("\n[2] Sustained Streaming Throughput (1P1C, Capacity=1024, %llu msgs; Mutex: %llu)\n",
                static_cast<unsigned long long>(cfg.stream_msgs),
                static_cast<unsigned long long>(cfg.mutex_stream_msgs));
    std::printf("\n%-32s | %10s | %9s | %9s | %s\n",
                "Queue / Config", "M msgs/s", "ns/msg", "time (ms)", "checksum");
    std::printf("---------------------------------+------------+-----------+-----------+--------------------\n");
    print_stream_row("SPSC(pad=0, shadow=0)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscRaw>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("SPSC(pad=1, shadow=1, 64B)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscOpt>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("SPSC(pad=1, shadow=1, inline)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscInl>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("BatchedSpsc (K=64, single-op)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscBat, false, true>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("BatchedSpsc (K=64, bulk-64)", cfg.stream_msgs,
                     bench_stream_bulk<64>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("SPSC-seq (64B, copy)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscSeq64>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("SPSC-seq (64B, zero-copy)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscSeq64, true>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("SPSC-seq (128B)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscSeq128>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("SPSC-seq (64B, inline)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscSeqInl>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("MPMC Vyukov (64B)", cfg.stream_msgs,
                     bench_stream_lockfree<Mpmc64>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("MPMC Vyukov (128B)", cfg.stream_msgs,
                     bench_stream_lockfree<Mpmc128>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("MPMC SCQ (FAA, 64B)", cfg.stream_msgs,
                     bench_stream_lockfree<Scq64>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("std::mutex + condition_var", cfg.mutex_stream_msgs,
                     bench_stream_mutex(cfg.mutex_stream_msgs, core_a, core_b, cfg.enable_pin));

    // --- 3. MPMC Contention Scaling ---
    std::printf("\n[3] MPMC Contention Scaling (Capacity=1024, ~%llu msgs total)\n",
                static_cast<unsigned long long>(cfg.mpmc_scale_msgs));
    std::printf("\n%-32s | %10s | %9s | %9s | %s\n",
                "Config", "M msgs/s", "ns/msg", "time (ms)", "checksum");
    std::printf("---------------------------------+------------+-----------+-----------+--------------------\n");
    const std::pair<std::size_t, std::size_t> shapes[] = {{1, 1}, {2, 2}, {4, 4}};
    for (const auto& [p, c] : shapes) {
        const std::uint64_t actual = (cfg.mpmc_scale_msgs / p) * p;
        char lbl[64];
        std::snprintf(lbl, sizeof(lbl), "Vyukov pad=0 (%zuP%zuC)", p, c);
        print_stream_row(lbl, actual, bench_mpmc_scaling<MpmcRaw>(p, c, cfg.mpmc_scale_msgs, picked, cfg.enable_pin));
        std::snprintf(lbl, sizeof(lbl), "Vyukov 64B   (%zuP%zuC)", p, c);
        print_stream_row(lbl, actual, bench_mpmc_scaling<Mpmc64>(p, c, cfg.mpmc_scale_msgs, picked, cfg.enable_pin));
        std::snprintf(lbl, sizeof(lbl), "Vyukov 128B  (%zuP%zuC)", p, c);
        print_stream_row(lbl, actual, bench_mpmc_scaling<Mpmc128>(p, c, cfg.mpmc_scale_msgs, picked, cfg.enable_pin));
        std::snprintf(lbl, sizeof(lbl), "SCQ FAA 64B  (%zuP%zuC)", p, c);
        print_stream_row(lbl, actual, bench_mpmc_scaling<Scq64>(p, c, cfg.mpmc_scale_msgs, picked, cfg.enable_pin));
        std::snprintf(lbl, sizeof(lbl), "Sharded 0-CAS(%zuP%zuC)", p, c);
        print_stream_row(lbl, actual, bench_sharded_scaling(p, c, cfg.mpmc_scale_msgs, picked, cfg.enable_pin));
    }

    // --- 4. Payload-Size Sweep ---
    std::printf("\n[4] Payload-Size Sweep (1P1C, Capacity=1024, %llu msgs, M msgs/s)\n",
                static_cast<unsigned long long>(cfg.sweep_msgs));
    std::printf("\n%8s | %14s | %15s | %13s\n",
                "Size", "Classic SPSC", "BatchedSpsc-64", "SPSC-seq 64B");
    std::printf("---------+----------------+-----------------+--------------\n");
    print_sweep_row<8>(cfg.sweep_msgs, core_a, core_b, cfg.enable_pin);
    print_sweep_row<32>(cfg.sweep_msgs, core_a, core_b, cfg.enable_pin);
    print_sweep_row<64>(cfg.sweep_msgs, core_a, core_b, cfg.enable_pin);
    print_sweep_row<128>(cfg.sweep_msgs, core_a, core_b, cfg.enable_pin);
    print_sweep_row<256>(cfg.sweep_msgs, core_a, core_b, cfg.enable_pin);

    // --- 5. SPMC Zero-Copy Broadcast ---
    std::printf("\n[5] Disruptor-Style SPMC Zero-Copy Broadcast (%llu ticks)\n",
                static_cast<unsigned long long>(cfg.sweep_msgs));
    bench_spmc_broadcast(cfg.sweep_msgs, picked, cfg.enable_pin);

    return EXIT_SUCCESS;
}
