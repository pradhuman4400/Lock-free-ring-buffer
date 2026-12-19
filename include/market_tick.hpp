#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace lfq {

// Compact 32-byte market tick modeled after fixed-width binary feeds (SBE / ITCH).
// Two ticks fit evenly inside one 64-byte cache line with zero internal padding.
struct MarketTick {
    std::uint64_t seq;          // Monotonic sequence number assigned at ingestion.
    std::uint64_t ingest_tsc;   // Hardware timestamp (rdtsc) taken on arrival.
    std::int64_t price_ticks;   // Fixed-point price (e.g. price * 10000).
    std::uint32_t quantity;     // Order/trade size in lots.
    std::uint16_t symbol_id;    // Index into symbol table [0, kMaxSymbols).
    std::uint8_t side;          // 0 = Bid, 1 = Ask, 2 = Trade.
    std::uint8_t venue_id;      // Feed venue identifier.
};

static_assert(sizeof(MarketTick) == 32, "MarketTick must be exactly 32 bytes");
static_assert(std::is_trivially_copyable_v<MarketTick>,
              "MarketTick must be trivially copyable");

inline constexpr std::size_t kNumSymbols = 8;
inline constexpr std::array<const char*, kNumSymbols> kSymbolNames = {
    "AAPL", "MSFT", "NVDA", "AMZN", "META", "GOOG", "SPY ", "QQQ "};

// Fast branchless xorshift64* PRNG for deterministic synthetic market ticks.
class FastRng {
public:
    explicit FastRng(std::uint64_t seed = 0x9E3779B97F4A7C15ULL) noexcept
        : state_(seed != 0 ? seed : 0xDEADBEEFCAFEBABEULL) {}

    std::uint64_t next() noexcept {
        std::uint64_t x = state_;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        state_ = x;
        return x * 0x2545F4914F6CDD1DULL;
    }

private:
    std::uint64_t state_;
};

// Lightweight per-symbol reference prices (scaled by 10000, i.e., 0.01c ticks).
inline constexpr std::array<std::int64_t, kNumSymbols> kBasePriceTicks = {
    2'250'000, 4'300'000, 1'400'000, 2'100'000,
    5'800'000, 1'900'000, 5'950'000, 5'150'000};

inline MarketTick make_synthetic_tick(FastRng& rng,
                                      std::uint64_t seq,
                                      std::array<std::int64_t, kNumSymbols>& prices,
                                      std::uint64_t ingest_tsc) noexcept {
    const std::uint64_t r = rng.next();
    const auto sym = static_cast<std::uint16_t>(r & (kNumSymbols - 1));
    // Random walk in [-4, +4] ticks around the base price.
    const std::int64_t delta = static_cast<std::int64_t>((r >> 8) & 0x07) - 3;
    std::int64_t p = prices[sym] + delta;
    if (p < kBasePriceTicks[sym] / 2) p = kBasePriceTicks[sym];
    prices[sym] = p;

    MarketTick tick{};
    tick.seq = seq;
    tick.ingest_tsc = ingest_tsc;
    tick.price_ticks = p;
    tick.quantity = static_cast<std::uint32_t>(((r >> 16) & 0x3FF) + 1); // 1..1024 lots
    tick.symbol_id = sym;
    tick.side = static_cast<std::uint8_t>((r >> 28) % 3);
    tick.venue_id = static_cast<std::uint8_t>((r >> 32) & 0x03);
    return tick;
}

} // namespace lfq
