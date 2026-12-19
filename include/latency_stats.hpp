#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

namespace lfq {

struct LatencySummary {
    std::size_t count = 0;
    double mean_cycles = 0.0;
    std::uint64_t min_cycles = 0;
    std::uint64_t p50_cycles = 0;
    std::uint64_t p90_cycles = 0;
    std::uint64_t p99_cycles = 0;
    std::uint64_t p999_cycles = 0;
    std::uint64_t p9999_cycles = 0;
    std::uint64_t max_cycles = 0;

    double tsc_ghz = 1.0;

    double to_ns(double cycles) const noexcept {
        return tsc_ghz > 0.0 ? (cycles / tsc_ghz) : cycles;
    }
};

inline std::uint64_t percentile_sorted(const std::vector<std::uint64_t>& sorted,
                                       double p) noexcept {
    if (sorted.empty()) return 0;
    const double rank = p * static_cast<double>(sorted.size() - 1);
    const auto idx = static_cast<std::size_t>(std::llround(rank));
    return sorted[std::min(idx, sorted.size() - 1)];
}

// Sorts `samples` in place and computes exact cycle & nanosecond percentiles.
inline LatencySummary summarize_latencies(std::vector<std::uint64_t>& samples,
                                          double tsc_ghz) {
    LatencySummary s;
    s.tsc_ghz = tsc_ghz;
    s.count = samples.size();
    if (samples.empty()) return s;

    long double sum = 0.0L;
    for (std::uint64_t v : samples) sum += static_cast<long double>(v);
    s.mean_cycles = static_cast<double>(sum / static_cast<long double>(samples.size()));

    std::sort(samples.begin(), samples.end());
    s.min_cycles = samples.front();
    s.p50_cycles = percentile_sorted(samples, 0.50);
    s.p90_cycles = percentile_sorted(samples, 0.90);
    s.p99_cycles = percentile_sorted(samples, 0.99);
    s.p999_cycles = percentile_sorted(samples, 0.999);
    s.p9999_cycles = percentile_sorted(samples, 0.9999);
    s.max_cycles = samples.back();
    return s;
}

inline void print_latency_row(const char* label, const LatencySummary& s) {
    std::printf(
        "%-30s | %7.0f | %7.0f | %7.0f | %8.0f | %9.0f | %10.0f | %10.0f\n",
        label,
        s.to_ns(static_cast<double>(s.min_cycles)),
        s.to_ns(static_cast<double>(s.p50_cycles)),
        s.to_ns(static_cast<double>(s.p90_cycles)),
        s.to_ns(static_cast<double>(s.p99_cycles)),
        s.to_ns(static_cast<double>(s.p999_cycles)),
        s.to_ns(static_cast<double>(s.p9999_cycles)),
        s.to_ns(static_cast<double>(s.max_cycles)));
}

inline void print_latency_header(const char* unit_label) {
    std::printf("\n%-30s | %7s | %7s | %7s | %8s | %9s | %10s | %10s  (%s)\n",
                "Queue / Config", "min", "p50", "p90", "p99", "p99.9", "p99.99", "max",
                unit_label);
    std::printf(
        "-------------------------------+---------+---------+---------+----------+-----------+------------+------------\n");
}

inline void print_cycle_row(const char* label, const LatencySummary& s) {
    std::printf(
        "%-30s | %7llu | %7llu | %7llu | %8llu | %9llu | %10llu | %10llu\n",
        label,
        static_cast<unsigned long long>(s.min_cycles),
        static_cast<unsigned long long>(s.p50_cycles),
        static_cast<unsigned long long>(s.p90_cycles),
        static_cast<unsigned long long>(s.p99_cycles),
        static_cast<unsigned long long>(s.p999_cycles),
        static_cast<unsigned long long>(s.p9999_cycles),
        static_cast<unsigned long long>(s.max_cycles));
}

} // namespace lfq
