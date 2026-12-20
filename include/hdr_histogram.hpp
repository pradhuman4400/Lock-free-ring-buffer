#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>

namespace lfq {

// Fixed-memory, allocation-free log-linear latency histogram (HDR-style).
//
// Bucket scheme:
// - Values in [0, 2^SubBits) map linearly (1-cycle resolution for 0..63).
// - Higher values are grouped by MSB exponent (`exp = bit_width(v) - 1`) with
//   `SubBits` significant-fraction bits, yielding <= 1 / 2^SubBits (~1.56% for
//   SubBits=6) relative quantization error across [0, 2^(SubBits + NumExpGroups)).
//
// Memory footprint for defaults (SubBits=6, NumExpGroups=36):
//   64 + 36 * 64 = 2,368 buckets -> ~18.5 KiB (fits inside L1D cache!).
//   Dynamic range: 0 .. ~2^42 cycles (~1,600 seconds at 2.6 GHz).
template <std::size_t SubBits = 6, std::size_t NumExpGroups = 36>
class HdrHistogram {
    static_assert(SubBits >= 1 && SubBits <= 10, "SubBits must be in [1, 10]");
    static_assert(NumExpGroups >= 4 && NumExpGroups <= 52, "NumExpGroups out of range");

    static constexpr std::size_t kSubBuckets = std::size_t{1} << SubBits;
    static constexpr std::size_t kTotalBuckets = kSubBuckets + NumExpGroups * kSubBuckets;

public:
    HdrHistogram() noexcept { reset(); }

    void reset() noexcept {
        buckets_.fill(0);
        count_ = 0;
        sum_ = 0;
        min_ = ~std::uint64_t{0};
        max_ = 0;
    }

    void record(std::uint64_t value) noexcept {
        const std::size_t idx = bucket_index(value);
        ++buckets_[idx];
        ++count_;
        sum_ += static_cast<long double>(value);
        if (value < min_) min_ = value;
        if (value > max_) max_ = value;
    }

    std::uint64_t count() const noexcept { return count_; }
    std::uint64_t min() const noexcept { return count_ ? min_ : 0; }
    std::uint64_t max() const noexcept { return count_ ? max_ : 0; }
    double mean() const noexcept {
        return count_ ? static_cast<double>(sum_ / static_cast<long double>(count_)) : 0.0;
    }

    // Returns upper bound of the bucket containing percentile p in [0, 1].
    std::uint64_t percentile(double p) const noexcept {
        if (count_ == 0) return 0;
        if (p <= 0.0) return min_;
        if (p >= 1.0) return max_;
        const std::uint64_t target = std::clamp<std::uint64_t>(
            static_cast<std::uint64_t>(std::ceil(p * static_cast<double>(count_))),
            1, count_);
        std::uint64_t running = 0;
        for (std::size_t i = 0; i < kTotalBuckets; ++i) {
            running += buckets_[i];
            if (running >= target) {
                const std::uint64_t hi = bucket_upper_bound(i);
                return std::clamp(hi, min_, max_);
            }
        }
        return max_;
    }

    static constexpr std::size_t memory_bytes() noexcept {
        return sizeof(HdrHistogram);
    }

private:
    static std::size_t bucket_index(std::uint64_t v) noexcept {
        if (v < kSubBuckets) {
            return static_cast<std::size_t>(v);
        }
        const std::size_t exp = static_cast<std::size_t>(std::bit_width(v) - 1);
        const std::size_t group = exp - SubBits;
        if (group >= NumExpGroups) {
            return kTotalBuckets - 1;
        }
        const std::size_t shift = exp - SubBits;
        const std::size_t mantissa = static_cast<std::size_t>((v >> shift) & (kSubBuckets - 1));
        return kSubBuckets + group * kSubBuckets + mantissa;
    }

    static std::uint64_t bucket_upper_bound(std::size_t idx) noexcept {
        if (idx < kSubBuckets) {
            return static_cast<std::uint64_t>(idx);
        }
        const std::size_t rel = idx - kSubBuckets;
        const std::size_t group = rel >> SubBits;
        const std::size_t mantissa = rel & (kSubBuckets - 1);
        const std::size_t exp = group + SubBits;
        const std::size_t shift = exp - SubBits;
        const std::uint64_t base = (std::uint64_t{1} << exp) |
                                   (static_cast<std::uint64_t>(mantissa) << shift);
        const std::uint64_t step = std::uint64_t{1} << shift;
        return base + (step - 1);
    }

    std::array<std::uint64_t, kTotalBuckets> buckets_{};
    std::uint64_t count_ = 0;
    std::uint64_t min_ = ~std::uint64_t{0};
    std::uint64_t max_ = 0;
    long double sum_ = 0.0L;
};

} // namespace lfq
