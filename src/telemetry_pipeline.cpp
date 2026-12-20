#include "hdr_histogram.hpp"
#include "market_tick.hpp"
#include "mpmc_ring_buffer.hpp"
#include "mutex_queue.hpp"
#include "platform.hpp"
#include "spsc_ring_buffer.hpp"
#include "spsc_seq_ring_buffer.hpp"

#include <array>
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

constexpr std::size_t kQueueCapacity = 4096;

struct SymbolBookState {
    std::int64_t best_bid = 0;
    std::int64_t best_ask = 0;
    std::int64_t last_trade = 0;
    std::int64_t ema_price_x16 = 0;
    std::uint64_t trade_count = 0;
    std::uint64_t volume = 0;
    std::uint64_t notional = 0;
    std::uint64_t wide_spread_alerts = 0;
    std::uint64_t large_lot_alerts = 0;
};

struct PipelineResult {
    const char* name = "";
    std::uint64_t ticks_processed = 0;
    double elapsed_ms = 0.0;
    double mmsgs_per_sec = 0.0;
    std::uint64_t producer_backpressure_spins = 0;
    std::uint64_t consumer_idle_spins = 0;
    std::uint64_t max_depth_approx = 0;
    std::uint64_t book_checksum = 0;
    std::uint64_t total_alerts = 0;
    double tsc_ghz = 1.0;
    lfq::HdrHistogram<> handoff_hist;
    lfq::HdrHistogram<> co_hist; // Scheduled-arrival -> receive (coordinated-omission aware).
};

inline void update_strategy_state(std::array<SymbolBookState, lfq::kNumSymbols>& books,
                                  const lfq::MarketTick& tick) noexcept {
    SymbolBookState& b = books[tick.symbol_id];
    if (tick.side == 0) {
        b.best_bid = tick.price_ticks;
    } else if (tick.side == 1) {
        b.best_ask = tick.price_ticks;
    } else {
        b.last_trade = tick.price_ticks;
        ++b.trade_count;
        b.volume += tick.quantity;
        b.notional += static_cast<std::uint64_t>(tick.price_ticks) * tick.quantity;
        if (tick.quantity >= 960) {
            ++b.large_lot_alerts;
        }
    }

    const std::int64_t px16 = tick.price_ticks << 4;
    if (b.ema_price_x16 == 0) {
        b.ema_price_x16 = px16;
    } else {
        b.ema_price_x16 += (px16 - b.ema_price_x16) >> 4;
    }

    if (b.best_bid > 0 && b.best_ask > 0 && (b.best_ask - b.best_bid) > 12) {
        ++b.wide_spread_alerts;
    }
}

std::uint64_t compute_book_checksum(const std::array<SymbolBookState, lfq::kNumSymbols>& books,
                                    std::uint64_t& total_alerts) noexcept {
    std::uint64_t h = 14695981039346656037ULL;
    total_alerts = 0;
    for (const auto& b : books) {
        auto mix = [&](std::uint64_t v) {
            h ^= v;
            h *= 1099511628211ULL;
        };
        mix(static_cast<std::uint64_t>(b.best_bid));
        mix(static_cast<std::uint64_t>(b.best_ask));
        mix(static_cast<std::uint64_t>(b.last_trade));
        mix(static_cast<std::uint64_t>(b.ema_price_x16));
        mix(b.trade_count);
        mix(b.volume);
        mix(b.notional);
        mix(b.wide_spread_alerts);
        mix(b.large_lot_alerts);
        total_alerts += b.wide_spread_alerts + b.large_lot_alerts;
    }
    return h;
}

template <typename Queue, bool ZeroCopy = false>
PipelineResult run_lockfree_pipeline(const char* name,
                                     std::uint64_t total_ticks,
                                     std::uint64_t target_rate_hz,
                                     int prod_core,
                                     int cons_core,
                                     bool pin,
                                     double tsc_ghz,
                                     bool print_books) {
    Queue q;
    std::array<SymbolBookState, lfq::kNumSymbols> books{};
    PipelineResult res;
    res.name = name;
    res.tsc_ghz = tsc_ghz;

    std::atomic<bool> ready{false};
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> origin_tsc_shared{0};
    std::atomic<std::uint64_t> prod_spins{0};
    std::atomic<std::uint64_t> cons_spins{0};
    std::atomic<std::uint64_t> max_depth{0};
    std::atomic<std::uint64_t> seq_errors{0};

    const double cycles_per_tick =
        (target_rate_hz > 0) ? ((tsc_ghz * 1e9) / static_cast<double>(target_rate_hz)) : 0.0;

    std::thread consumer([&] {
        if (pin) lfq::pin_current_thread(cons_core);
        ready.store(true, std::memory_order_release);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        while (origin_tsc_shared.load(std::memory_order_acquire) == 0) lfq::cpu_relax();
        const std::uint64_t origin_tsc = origin_tsc_shared.load(std::memory_order_relaxed);

        lfq::MarketTick tick{};
        std::uint64_t idle = 0;
        std::uint64_t local_max_depth = 0;
        std::uint64_t expected_seq = 0;

        for (std::uint64_t i = 0; i < total_ticks; ++i) {
            const lfq::MarketTick* rec_ptr = nullptr;
            if constexpr (ZeroCopy) {
                while (!(rec_ptr = q.try_peek())) {
                    ++idle;
                    lfq::cpu_relax();
                }
            } else {
                while (!q.try_pop(tick)) {
                    ++idle;
                    lfq::cpu_relax();
                }
                rec_ptr = &tick;
            }
            const std::uint64_t t_recv = lfq::rdtsc_end();
            const lfq::MarketTick cur = *rec_ptr;
            if constexpr (ZeroCopy) {
                q.consume();
            }

            if (cur.seq != expected_seq++) {
                seq_errors.fetch_add(1, std::memory_order_relaxed);
            }
            if (t_recv >= cur.ingest_tsc) {
                res.handoff_hist.record(t_recv - cur.ingest_tsc);
            }
            if (cycles_per_tick > 0.0) {
                const std::uint64_t due =
                    origin_tsc + static_cast<std::uint64_t>(cycles_per_tick * static_cast<double>(cur.seq));
                res.co_hist.record(t_recv >= due ? (t_recv - due) : 0);
            }

            update_strategy_state(books, cur);

            if ((i & 0x3FF) == 0) {
                const std::uint64_t d = static_cast<std::uint64_t>(q.size_approx());
                if (d > local_max_depth) local_max_depth = d;
            }
        }
        cons_spins.store(idle, std::memory_order_relaxed);
        max_depth.store(local_max_depth, std::memory_order_relaxed);
    });

    std::thread producer([&] {
        if (pin) lfq::pin_current_thread(prod_core);
        while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();

        lfq::FastRng rng(0x123456789ABCDEF0ULL);
        auto prices = lfq::kBasePriceTicks;
        std::uint64_t spins = 0;
        const std::uint64_t origin_tsc = lfq::rdtsc_start();
        origin_tsc_shared.store(origin_tsc, std::memory_order_release);

        for (std::uint64_t seq = 0; seq < total_ticks; ++seq) {
            if (cycles_per_tick > 0.0) {
                const std::uint64_t due =
                    origin_tsc + static_cast<std::uint64_t>(cycles_per_tick * static_cast<double>(seq));
                while (lfq::rdtsc_start() < due) {
                    lfq::cpu_relax();
                }
            }
            const std::uint64_t ts = lfq::rdtsc_start();
            if constexpr (ZeroCopy) {
                lfq::MarketTick* slot = nullptr;
                while (!(slot = q.try_reserve())) {
                    ++spins;
                    lfq::cpu_relax();
                }
                *slot = lfq::make_synthetic_tick(rng, seq, prices, ts);
                q.commit();
            } else {
                const lfq::MarketTick tick = lfq::make_synthetic_tick(rng, seq, prices, ts);
                while (!q.try_push(tick)) {
                    ++spins;
                    lfq::cpu_relax();
                }
            }
        }
        prod_spins.store(spins, std::memory_order_relaxed);
    });

    while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    producer.join();
    consumer.join();
    const auto t1 = std::chrono::steady_clock::now();

    if (seq_errors.load() != 0) {
        std::fprintf(stderr, "ERROR: %llu sequence error(s) in %s!\n",
                     static_cast<unsigned long long>(seq_errors.load()), name);
    }

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    res.ticks_processed = total_ticks;
    res.elapsed_ms = sec * 1e3;
    res.mmsgs_per_sec = (static_cast<double>(total_ticks) / sec) / 1e6;
    res.producer_backpressure_spins = prod_spins.load();
    res.consumer_idle_spins = cons_spins.load();
    res.max_depth_approx = max_depth.load();
    res.book_checksum = compute_book_checksum(books, res.total_alerts);

    if (print_books) {
        std::printf("\nPer-symbol telemetry snapshot (%s):\n", name);
        std::printf("  Sym  | Trades  |     Volume |   LastPx |    EMA-Px | Alerts(spr/lot)\n");
        std::printf("  -----+---------+------------+----------+-----------+----------------\n");
        for (std::size_t s = 0; s < lfq::kNumSymbols; ++s) {
            const auto& b = books[s];
            std::printf("  %s | %7llu | %10llu | %8.2f | %9.4f | %llu / %llu\n",
                        lfq::kSymbolNames[s],
                        static_cast<unsigned long long>(b.trade_count),
                        static_cast<unsigned long long>(b.volume),
                        static_cast<double>(b.last_trade) / 10000.0,
                        static_cast<double>(b.ema_price_x16) / (10000.0 * 16.0),
                        static_cast<unsigned long long>(b.wide_spread_alerts),
                        static_cast<unsigned long long>(b.large_lot_alerts));
        }
    }
    return res;
}

PipelineResult run_mutex_pipeline(std::uint64_t total_ticks,
                                  std::uint64_t target_rate_hz,
                                  int prod_core,
                                  int cons_core,
                                  bool pin,
                                  double tsc_ghz) {
    lfq::MutexQueue<lfq::MarketTick, kQueueCapacity> q;
    std::array<SymbolBookState, lfq::kNumSymbols> books{};
    PipelineResult res;
    res.name = "Mutex + CondVar";
    res.tsc_ghz = tsc_ghz;

    std::atomic<bool> ready{false};
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> origin_tsc_shared{0};
    std::atomic<std::uint64_t> max_depth{0};

    const double cycles_per_tick =
        (target_rate_hz > 0) ? ((tsc_ghz * 1e9) / static_cast<double>(target_rate_hz)) : 0.0;

    std::thread consumer([&] {
        if (pin) lfq::pin_current_thread(cons_core);
        ready.store(true, std::memory_order_release);
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();
        while (origin_tsc_shared.load(std::memory_order_acquire) == 0) lfq::cpu_relax();
        const std::uint64_t origin_tsc = origin_tsc_shared.load(std::memory_order_relaxed);

        lfq::MarketTick tick{};
        std::uint64_t local_max_depth = 0;
        for (std::uint64_t i = 0; i < total_ticks; ++i) {
            q.pop_blocking(tick);
            const std::uint64_t t_recv = lfq::rdtsc_end();
            if (t_recv >= tick.ingest_tsc) {
                res.handoff_hist.record(t_recv - tick.ingest_tsc);
            }
            if (cycles_per_tick > 0.0) {
                const std::uint64_t due =
                    origin_tsc + static_cast<std::uint64_t>(cycles_per_tick * static_cast<double>(tick.seq));
                res.co_hist.record(t_recv >= due ? (t_recv - due) : 0);
            }
            update_strategy_state(books, tick);
            if ((i & 0x3FF) == 0) {
                const std::uint64_t d = static_cast<std::uint64_t>(q.size_locked());
                if (d > local_max_depth) local_max_depth = d;
            }
        }
        max_depth.store(local_max_depth, std::memory_order_relaxed);
    });

    std::thread producer([&] {
        if (pin) lfq::pin_current_thread(prod_core);
        while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
        while (!start.load(std::memory_order_acquire)) lfq::cpu_relax();

        lfq::FastRng rng(0x123456789ABCDEF0ULL);
        auto prices = lfq::kBasePriceTicks;
        const std::uint64_t origin_tsc = lfq::rdtsc_start();
        origin_tsc_shared.store(origin_tsc, std::memory_order_release);

        for (std::uint64_t seq = 0; seq < total_ticks; ++seq) {
            if (cycles_per_tick > 0.0) {
                const std::uint64_t due =
                    origin_tsc + static_cast<std::uint64_t>(cycles_per_tick * static_cast<double>(seq));
                while (lfq::rdtsc_start() < due) {
                    lfq::cpu_relax();
                }
            }
            const std::uint64_t ts = lfq::rdtsc_start();
            const lfq::MarketTick tick = lfq::make_synthetic_tick(rng, seq, prices, ts);
            q.push_blocking(tick);
        }
    });

    while (!ready.load(std::memory_order_acquire)) lfq::cpu_relax();
    const auto t0 = std::chrono::steady_clock::now();
    start.store(true, std::memory_order_release);
    producer.join();
    consumer.join();
    const auto t1 = std::chrono::steady_clock::now();

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    res.ticks_processed = total_ticks;
    res.elapsed_ms = sec * 1e3;
    res.mmsgs_per_sec = (static_cast<double>(total_ticks) / sec) / 1e6;
    res.max_depth_approx = max_depth.load();
    res.book_checksum = compute_book_checksum(books, res.total_alerts);
    return res;
}

void print_hist_table(const char* title,
                      const std::vector<PipelineResult>& results,
                      bool use_co_hist) {
    std::printf("\n%-30s | %7s | %7s | %7s | %8s | %9s | %10s | %10s  (%s)\n",
                "Queue / Config", "min", "p50", "p90", "p99", "p99.9", "p99.99", "max", title);
    std::printf("-------------------------------+---------+---------+---------+----------+-----------+------------+------------\n");
    for (const auto& r : results) {
        const auto& h = use_co_hist ? r.co_hist : r.handoff_hist;
        auto to_ns = [&](std::uint64_t c) { return static_cast<double>(c) / r.tsc_ghz; };
        std::printf("%-30s | %7.0f | %7.0f | %7.0f | %8.0f | %9.0f | %10.0f | %10.0f\n",
                    r.name,
                    to_ns(h.min()),
                    to_ns(h.percentile(0.50)),
                    to_ns(h.percentile(0.90)),
                    to_ns(h.percentile(0.99)),
                    to_ns(h.percentile(0.999)),
                    to_ns(h.percentile(0.9999)),
                    to_ns(h.max()));
    }
}

void print_pipeline_summary(const std::vector<PipelineResult>& results, bool paced) {
    print_hist_table("handoff ns, HDR ~1.6%", results, false);
    if (paced) {
        print_hist_table("CO-aware ns (recv - due)", results, true);
    }

    std::printf("\n%-30s | %9s | %10s | %12s | %12s | %s\n",
                "Queue / Config", "M ticks/s", "max depth", "prod spins", "cons spins", "book checksum");
    std::printf("-------------------------------+-----------+------------+--------------+--------------+--------------------\n");
    for (const auto& r : results) {
        std::printf("%-30s | %9.2f | %10llu | %12llu | %12llu | 0x%016llx\n",
                    r.name, r.mmsgs_per_sec,
                    static_cast<unsigned long long>(r.max_depth_approx),
                    static_cast<unsigned long long>(r.producer_backpressure_spins),
                    static_cast<unsigned long long>(r.consumer_idle_spins),
                    static_cast<unsigned long long>(r.book_checksum));
    }
}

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

} // namespace

int main(int argc, char** argv) {
    std::string mode = "spsc-seq";
    bool compare = false;
    bool pin = true;
    std::uint64_t ticks = 1'000'000;
    std::uint64_t rate_hz = 1'000'000;
    int prod_core = -1;
    int cons_core = -1;

    for (int i = 1; i < argc; ++i) {
        std::uint64_t uv = 0;
        int iv = 0;
        if (std::strcmp(argv[i], "--queue") == 0 && i + 1 < argc) {
            mode = argv[++i];
        } else if (std::strcmp(argv[i], "--compare") == 0) {
            compare = true;
        } else if (std::strcmp(argv[i], "--ticks") == 0 && i + 1 < argc && parse_u64(argv[++i], uv)) {
            ticks = uv;
        } else if (std::strcmp(argv[i], "--rate") == 0 && i + 1 < argc && parse_u64(argv[++i], uv)) {
            rate_hz = uv;
        } else if (std::strcmp(argv[i], "--producer-core") == 0 && i + 1 < argc && parse_int(argv[++i], iv)) {
            prod_core = iv;
        } else if (std::strcmp(argv[i], "--consumer-core") == 0 && i + 1 < argc && parse_int(argv[++i], iv)) {
            cons_core = iv;
        } else if (std::strcmp(argv[i], "--no-pin") == 0) {
            pin = false;
        } else if (std::strcmp(argv[i], "--help") == 0 || std::strcmp(argv[i], "-h") == 0) {
            std::printf(
                "Usage: telemetry_pipeline [options]\n"
                "  --queue spsc|spsc-seq|spsc-seq-zc|spsc-raw|mpmc|mutex\n"
                "  --compare          Run all queues back-to-back & compare\n"
                "  --ticks N          Number of market ticks (default: 1000000)\n"
                "  --rate HZ          Target ingestion rate, 0=burst (default: 1000000)\n"
                "  --producer-core C  Pin ingestion thread to core C\n"
                "  --consumer-core C  Pin strategy thread to core C\n"
                "  --no-pin           Disable core pinning\n");
            return EXIT_SUCCESS;
        }
    }

    const auto picked = lfq::select_distinct_physical_cores(2);
    if (prod_core < 0) prod_core = picked[0];
    if (cons_core < 0) cons_core = picked[1];

    if (pin) lfq::pin_current_thread(prod_core);
    const double tsc_ghz = lfq::calibrate_tsc_ghz(80);
    const bool inv_tsc = lfq::has_invariant_tsc();

    std::printf("=== Market-Tick Telemetry Pipeline (HDR Histogram, %zu B/hist) ===\n",
                lfq::HdrHistogram<>::memory_bytes());
    std::printf("Ticks             : %llu\n", static_cast<unsigned long long>(ticks));
    std::printf("Ingestion rate    : %s\n",
                rate_hz == 0 ? "unthrottled burst"
                             : (std::to_string(rate_hz) + " ticks/s (paced)").c_str());
    std::printf("Queue capacity    : %zu (%zu-byte MarketTick)\n",
                kQueueCapacity, sizeof(lfq::MarketTick));
    std::printf("Thread pinning    : %s (ingest=core %d, strategy=core %d)\n",
                pin ? "enabled" : "disabled", prod_core, cons_core);
    std::printf("TSC               : %.4f GHz (invariant=%s)\n",
                tsc_ghz, inv_tsc ? "yes" : "no");

    using SpscOpt = lfq::SpscRingBuffer<lfq::MarketTick, kQueueCapacity, true, true>;
    using SpscSeq = lfq::SpscSeqRingBuffer<lfq::MarketTick, kQueueCapacity>;
    using SpscRaw = lfq::SpscRingBuffer<lfq::MarketTick, kQueueCapacity, false, false>;
    using MpmcPad = lfq::MpmcRingBuffer<lfq::MarketTick, kQueueCapacity, true>;

    std::vector<PipelineResult> results;
    if (compare) {
        results.push_back(run_lockfree_pipeline<SpscSeq, true>(
            "SPSC-seq (zero-copy)", ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz, true));
        results.push_back(run_lockfree_pipeline<SpscSeq, false>(
            "SPSC-seq (copy)", ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz, false));
        results.push_back(run_lockfree_pipeline<SpscOpt, false>(
            "SPSC(pad=1, shadow=1)", ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz, false));
        results.push_back(run_lockfree_pipeline<SpscRaw, false>(
            "SPSC(pad=0, shadow=0)", ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz, false));
        results.push_back(run_lockfree_pipeline<MpmcPad, false>(
            "MPMC Vyukov (pad=1)", ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz, false));
        results.push_back(run_mutex_pipeline(
            ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz));
    } else if (mode == "spsc") {
        results.push_back(run_lockfree_pipeline<SpscOpt, false>(
            "SPSC(pad=1, shadow=1)", ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz, true));
    } else if (mode == "spsc-seq") {
        results.push_back(run_lockfree_pipeline<SpscSeq, false>(
            "SPSC-seq (copy)", ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz, true));
    } else if (mode == "spsc-seq-zc") {
        results.push_back(run_lockfree_pipeline<SpscSeq, true>(
            "SPSC-seq (zero-copy)", ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz, true));
    } else if (mode == "spsc-raw") {
        results.push_back(run_lockfree_pipeline<SpscRaw, false>(
            "SPSC(pad=0, shadow=0)", ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz, true));
    } else if (mode == "mpmc") {
        results.push_back(run_lockfree_pipeline<MpmcPad, false>(
            "MPMC Vyukov (pad=1)", ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz, true));
    } else if (mode == "mutex") {
        results.push_back(run_mutex_pipeline(
            ticks, rate_hz, prod_core, cons_core, pin, tsc_ghz));
    } else {
        std::fprintf(stderr, "Unknown queue mode: %s\n", mode.c_str());
        return EXIT_FAILURE;
    }

    print_pipeline_summary(results, rate_hz > 0);

    if (results.size() > 1) {
        bool all_match = true;
        for (std::size_t i = 1; i < results.size(); ++i) {
            if (results[i].book_checksum != results[0].book_checksum) {
                std::fprintf(stderr, "[ERROR] Book checksum mismatch for %s!\n", results[i].name);
                all_match = false;
            }
        }
        std::printf("\nDeterministic strategy checksum verification: %s (alerts=%llu)\n",
                    all_match ? "PASS (identical across all queues)" : "FAIL",
                    static_cast<unsigned long long>(results[0].total_alerts));
        if (!all_match) return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}
