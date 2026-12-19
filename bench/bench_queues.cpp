#include "latency_stats.hpp"
#include "market_tick.hpp"
#include "mpmc_ring_buffer.hpp"
#include "mutex_queue.hpp"
#include "platform.hpp"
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
    int core_a = -1;
    int core_b = -1;
    bool enable_pin = true;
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
        } else if (std::strcmp(argv[i], "--warmup") == 0 && i + 1 < argc && parse_u64(argv[++i], v)) {
            cfg.ping_pong_warmup = static_cast<std::size_t>(v);
        } else if (std::strcmp(argv[i], "--mutex-iters") == 0 && i + 1 < argc && parse_u64(argv[++i], v)) {
            cfg.mutex_ping_pong_iters = static_cast<std::size_t>(v);
        } else if (std::strcmp(argv[i], "--msgs") == 0 && i + 1 < argc && parse_u64(argv[++i], v)) {
            cfg.stream_msgs = v;
        } else if (std::strcmp(argv[i], "--mutex-msgs") == 0 && i + 1 < argc && parse_u64(argv[++i], v)) {
            cfg.mutex_stream_msgs = v;
        } else if (std::strcmp(argv[i], "--mpmc-msgs") == 0 && i + 1 < argc && parse_u64(argv[++i], v)) {
            cfg.mpmc_scale_msgs = v;
        } else if (std::strcmp(argv[i], "--core-a") == 0 && i + 1 < argc && parse_int(argv[++i], iv)) {
            cfg.core_a = iv;
        } else if (std::strcmp(argv[i], "--core-b") == 0 && i + 1 < argc && parse_int(argv[++i], iv)) {
            cfg.core_b = iv;
        } else if (std::strcmp(argv[i], "--no-pin") == 0) {
            cfg.enable_pin = false;
        } else if (std::strcmp(argv[i], "--help") == 0 || std::strcmp(argv[i], "-h") == 0) {
            std::printf(
                "Usage: bench_queues [options]\n"
                "  --iters N         Lock-free ping-pong RTT samples (default: 200000)\n"
                "  --warmup N        Lock-free ping-pong warmup samples (default: 20000)\n"
                "  --mutex-iters N   Mutex+CV ping-pong RTT samples (default: 30000)\n"
                "  --msgs N          Lock-free streaming message count (default: 10000000)\n"
                "  --mutex-msgs N    Mutex+CV streaming message count (default: 1000000)\n"
                "  --mpmc-msgs N     Total messages for MPMC scaling tests (default: 4000000)\n"
                "  --core-a C        Logical CPU ID for thread A\n"
                "  --core-b C        Logical CPU ID for thread B\n"
                "  --no-pin          Disable CPU affinity pinning\n");
            std::exit(EXIT_SUCCESS);
        }
    }
    return cfg;
}

// Measures ping-pong round-trip latency (A -> q_fwd -> B -> q_rev -> A).
// Single-clock measurement on thread A avoids cross-core TSC skew entirely.
template <typename Queue>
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
        const std::size_t total = warmup + iters;
        for (std::size_t i = 0; i < total; ++i) {
            q_fwd.pop_spin(t);
            q_rev.push_spin(t);
        }
    });

    if (pin) lfq::pin_current_thread(core_a);
    while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
    go.store(true, std::memory_order_release);

    lfq::MarketTick send_tick{};
    lfq::MarketTick recv_tick{};
    for (std::size_t i = 0; i < warmup; ++i) {
        send_tick.seq = i;
        q_fwd.push_spin(send_tick);
        q_rev.pop_spin(recv_tick);
    }

    for (std::size_t i = 0; i < iters; ++i) {
        send_tick.seq = i;
        const std::uint64_t t0 = lfq::rdtsc_start();
        q_fwd.push_spin(send_tick);
        q_rev.pop_spin(recv_tick);
        const std::uint64_t t1 = lfq::rdtsc_end();
        samples[i] = (t1 >= t0) ? (t1 - t0) : 0;
    }

    pong.join();
    if (recv_tick.seq != iters - 1 && iters > 0) {
        std::fprintf(stderr, "ERROR: ping-pong sequence mismatch!\n");
    }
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
        const std::size_t total = warmup + iters;
        for (std::size_t i = 0; i < total; ++i) {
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

template <typename Queue>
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
            q.pop_spin(t);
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
            q.push_spin(t);
        }
    });

    while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    producer.join();
    consumer.join();
    const auto t1 = std::chrono::steady_clock::now();

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    return StreamResult{
        (static_cast<double>(msgs) / sec) / 1e6,
        sec * 1e3,
        checksum.load(std::memory_order_relaxed)};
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
    return StreamResult{
        (static_cast<double>(msgs) / sec) / 1e6,
        sec * 1e3,
        checksum.load(std::memory_order_relaxed)};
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
    threads.reserve(num_p + num_c);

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
            std::uint64_t local_count = 0;
            for (;;) {
                if (q.try_pop(t)) {
                    acc += t.seq;
                    ++local_count;
                } else {
                    if (producers_done.load(std::memory_order_acquire) == num_p) {
                        while (q.try_pop(t)) {
                            acc += t.seq;
                            ++local_count;
                        }
                        break;
                    }
                    lfq::cpu_relax();
                }
            }
            consumed.fetch_add(local_count, std::memory_order_relaxed);
            checksum.fetch_add(acc, std::memory_order_relaxed);
        });
    }

    while (ready_count.load(std::memory_order_acquire) < num_p + num_c) {
        lfq::cpu_relax();
    }
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    for (auto& th : threads) th.join();
    const auto t1 = std::chrono::steady_clock::now();

    if (consumed.load(std::memory_order_relaxed) != actual_total) {
        std::fprintf(stderr, "ERROR: MPMC scaling count mismatch (%llu vs %llu)\n",
                     static_cast<unsigned long long>(consumed.load()),
                     static_cast<unsigned long long>(actual_total));
    }

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    return StreamResult{
        (static_cast<double>(actual_total) / sec) / 1e6,
        sec * 1e3,
        checksum.load(std::memory_order_relaxed)};
}

void print_stream_row(const char* label, std::uint64_t msgs, const StreamResult& r) {
    const double ns_per_msg = (r.elapsed_ms * 1e6) / static_cast<double>(msgs);
    std::printf("%-30s | %10.2f | %9.1f | %9.2f | 0x%016llx\n",
                label, r.mmsgs_per_sec, ns_per_msg, r.elapsed_ms,
                static_cast<unsigned long long>(r.checksum));
}

} // namespace

int main(int argc, char** argv) {
    const Config cfg = parse_args(argc, argv);

    const auto phys_cores = lfq::discover_physical_cores();
    const auto picked = lfq::select_distinct_physical_cores(std::max<std::size_t>(8, 2));
    const int core_a = cfg.core_a >= 0 ? cfg.core_a : picked[0];
    const int core_b = cfg.core_b >= 0 ? cfg.core_b : picked[1];
    const auto smt_pair = lfq::find_smt_pair();

    // Pin main briefly while calibrating TSC so calibration doesn't migrate mid-window.
    if (cfg.enable_pin) lfq::pin_current_thread(core_a);
    const double tsc_ghz = lfq::calibrate_tsc_ghz(100);
    const bool inv_tsc = lfq::has_invariant_tsc();

    std::printf("=== Lock-Free Ring Buffer Benchmark Suite ===\n");
    std::printf("Logical CPUs      : %d\n", lfq::logical_core_count());
    std::printf("Physical cores    : %zu\n", phys_cores.size());
    std::printf("Core topology     : ");
    for (std::size_t i = 0; i < phys_cores.size(); ++i) {
        std::printf("[");
        for (std::size_t j = 0; j < phys_cores[i].logical_ids.size(); ++j) {
            std::printf("%s%d", j ? "," : "", phys_cores[i].logical_ids[j]);
        }
        std::printf(":cls%d]%s", phys_cores[i].efficiency_class,
                    i + 1 < phys_cores.size() ? " " : "\n");
    }
    std::printf("Invariant TSC     : %s\n", inv_tsc ? "yes" : "no");
    std::printf("Calibrated TSC    : %.4f GHz\n", tsc_ghz);
    std::printf("Thread pinning    : %s (A=core %d, B=core %d; SMT pair=%d,%d)\n",
                cfg.enable_pin ? "enabled" : "disabled",
                core_a, core_b, smt_pair.first, smt_pair.second);
    std::printf("Message type      : MarketTick (%zu bytes), Queue Capacity = 1024\n",
                sizeof(lfq::MarketTick));

    // --- 1. Ping-Pong RTT Latency (ns) ---
    std::printf("\n[1] Ping-Pong Round-Trip Latency (A -> q_fwd -> B -> q_rev -> A)\n");
    std::printf("    Lock-free: %zu samples (warmup %zu) | Mutex+CV: %zu samples (warmup %zu)\n",
                cfg.ping_pong_iters, cfg.ping_pong_warmup,
                cfg.mutex_ping_pong_iters, cfg.mutex_ping_pong_warmup);

    using SpscRaw = lfq::SpscRingBuffer<lfq::MarketTick, 1024, false, false>;
    using SpscPad = lfq::SpscRingBuffer<lfq::MarketTick, 1024, true, false>;
    using SpscShd = lfq::SpscRingBuffer<lfq::MarketTick, 1024, false, true>;
    using SpscOpt = lfq::SpscRingBuffer<lfq::MarketTick, 1024, true, true>;
    using SpscSeq = lfq::SpscSeqRingBuffer<lfq::MarketTick, 1024>;
    using MpmcPad = lfq::MpmcRingBuffer<lfq::MarketTick, 1024, true>;
    using MpmcRaw = lfq::MpmcRingBuffer<lfq::MarketTick, 1024, false>;

    struct PingPongEntry {
        const char* label;
        lfq::LatencySummary summary;
    };
    std::vector<PingPongEntry> pp;
    pp.push_back({"SPSC(pad=0, shadow=0)",
                  bench_ping_pong_lockfree<SpscRaw>(cfg.ping_pong_warmup, cfg.ping_pong_iters,
                                                    core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC(pad=1, shadow=0)",
                  bench_ping_pong_lockfree<SpscPad>(cfg.ping_pong_warmup, cfg.ping_pong_iters,
                                                    core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC(pad=0, shadow=1)",
                  bench_ping_pong_lockfree<SpscShd>(cfg.ping_pong_warmup, cfg.ping_pong_iters,
                                                    core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC(pad=1, shadow=1) [opt]",
                  bench_ping_pong_lockfree<SpscOpt>(cfg.ping_pong_warmup, cfg.ping_pong_iters,
                                                    core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC-seq (colocated cell)",
                  bench_ping_pong_lockfree<SpscSeq>(cfg.ping_pong_warmup, cfg.ping_pong_iters,
                                                    core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"SPSC-seq (SMT siblings)",
                  bench_ping_pong_lockfree<SpscSeq>(cfg.ping_pong_warmup, cfg.ping_pong_iters,
                                                    smt_pair.first, smt_pair.second, true, tsc_ghz)});
    pp.push_back({"SPSC-seq (unpinned)",
                  bench_ping_pong_lockfree<SpscSeq>(cfg.ping_pong_warmup, cfg.ping_pong_iters,
                                                    core_a, core_b, false, tsc_ghz)});
    pp.push_back({"MPMC Vyukov (pad=1)",
                  bench_ping_pong_lockfree<MpmcPad>(cfg.ping_pong_warmup, cfg.ping_pong_iters,
                                                    core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"MPMC Vyukov (pad=0)",
                  bench_ping_pong_lockfree<MpmcRaw>(cfg.ping_pong_warmup, cfg.ping_pong_iters,
                                                    core_a, core_b, cfg.enable_pin, tsc_ghz)});
    pp.push_back({"std::mutex + condition_var",
                  bench_ping_pong_mutex(cfg.mutex_ping_pong_warmup, cfg.mutex_ping_pong_iters,
                                        core_a, core_b, cfg.enable_pin, tsc_ghz)});

    lfq::print_latency_header("RTT ns");
    for (const auto& e : pp) lfq::print_latency_row(e.label, e.summary);

    lfq::print_latency_header("RTT cycles");
    for (const auto& e : pp) lfq::print_cycle_row(e.label, e.summary);

    // Report derived one-way p50 / p99 for headline comparison.
    const auto& spsc_opt = pp[3].summary;
    const auto& spsc_seq = pp[4].summary;
    const auto& mpmc_pad = pp[7].summary;
    const auto& mtx_base = pp[9].summary;
    std::printf("\nHeadline One-Way Hop (~RTT/2): "
                "SPSC-classic p50=%.0f ns, p99=%.0f ns | "
                "SPSC-seq p50=%.0f ns, p99=%.0f ns | "
                "MPMC p50=%.0f ns, p99=%.0f ns | "
                "Mutex+CV p50=%.0f ns, p99=%.0f ns (%.1fx SPSC-seq p99 speedup vs Mutex+CV)\n",
                spsc_opt.to_ns(static_cast<double>(spsc_opt.p50_cycles) * 0.5),
                spsc_opt.to_ns(static_cast<double>(spsc_opt.p99_cycles) * 0.5),
                spsc_seq.to_ns(static_cast<double>(spsc_seq.p50_cycles) * 0.5),
                spsc_seq.to_ns(static_cast<double>(spsc_seq.p99_cycles) * 0.5),
                mpmc_pad.to_ns(static_cast<double>(mpmc_pad.p50_cycles) * 0.5),
                mpmc_pad.to_ns(static_cast<double>(mpmc_pad.p99_cycles) * 0.5),
                mtx_base.to_ns(static_cast<double>(mtx_base.p50_cycles) * 0.5),
                mtx_base.to_ns(static_cast<double>(mtx_base.p99_cycles) * 0.5),
                mtx_base.p99_cycles > 0 && spsc_seq.p99_cycles > 0
                    ? static_cast<double>(mtx_base.p99_cycles) /
                          static_cast<double>(spsc_seq.p99_cycles)
                    : 0.0);

    // --- 2. Unthrottled Streaming Throughput ---
    std::printf("\n[2] Sustained Streaming Throughput (1P1C, Capacity=1024)\n");
    std::printf("    Lock-free: %llu msgs | Mutex+CV: %llu msgs\n",
                static_cast<unsigned long long>(cfg.stream_msgs),
                static_cast<unsigned long long>(cfg.mutex_stream_msgs));
    std::printf("\n%-30s | %10s | %9s | %9s | %s\n",
                "Queue / Config", "M msgs/s", "ns/msg", "time (ms)", "checksum");
    std::printf("-------------------------------+------------+-----------+-----------+--------------------\n");

    print_stream_row("SPSC(pad=0, shadow=0)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscRaw>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("SPSC(pad=1, shadow=0)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscPad>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("SPSC(pad=0, shadow=1)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscShd>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("SPSC(pad=1, shadow=1) [opt]", cfg.stream_msgs,
                     bench_stream_lockfree<SpscOpt>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("SPSC-seq (colocated cell)", cfg.stream_msgs,
                     bench_stream_lockfree<SpscSeq>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("MPMC Vyukov (pad=1)", cfg.stream_msgs,
                     bench_stream_lockfree<MpmcPad>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("MPMC Vyukov (pad=0)", cfg.stream_msgs,
                     bench_stream_lockfree<MpmcRaw>(cfg.stream_msgs, core_a, core_b, cfg.enable_pin));
    print_stream_row("std::mutex + condition_var", cfg.mutex_stream_msgs,
                     bench_stream_mutex(cfg.mutex_stream_msgs, core_a, core_b, cfg.enable_pin));

    // --- 3. MPMC Multi-Core Contention Scaling ---
    std::printf("\n[3] MPMC Vyukov Contention Scaling (Capacity=1024, ~%llu msgs total)\n",
                static_cast<unsigned long long>(cfg.mpmc_scale_msgs));
    std::printf("\n%-30s | %10s | %9s | %9s | %s\n",
                "Config", "M msgs/s", "ns/msg", "time (ms)", "checksum");
    std::printf("-------------------------------+------------+-----------+-----------+--------------------\n");

    const std::pair<std::size_t, std::size_t> shapes[] = {{1, 1}, {2, 2}, {3, 3}, {4, 4}};
    const std::size_t max_threads = 8;
    const auto scale_cores = lfq::select_distinct_physical_cores(max_threads);
    for (const auto& [p, c] : shapes) {
        char lbl[64];
        std::snprintf(lbl, sizeof(lbl), "MPMC pad=1 (%zuP%zuC)", p, c);
        print_stream_row(lbl, (cfg.mpmc_scale_msgs / p) * p,
                         bench_mpmc_scaling<MpmcPad>(p, c, cfg.mpmc_scale_msgs,
                                                     scale_cores, cfg.enable_pin));
        std::snprintf(lbl, sizeof(lbl), "MPMC pad=0 (%zuP%zuC)", p, c);
        print_stream_row(lbl, (cfg.mpmc_scale_msgs / p) * p,
                         bench_mpmc_scaling<MpmcRaw>(p, c, cfg.mpmc_scale_msgs,
                                                     scale_cores, cfg.enable_pin));
    }

    return EXIT_SUCCESS;
}
