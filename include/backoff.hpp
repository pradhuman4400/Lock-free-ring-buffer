#pragma once

#include "platform.hpp"

#include <cstddef>
#include <cstdint>
#include <thread>

namespace lfq {

// Zero-delay tight spin (lowest wake latency, highest power/SMT pressure).
struct BusySpinBackoff {
    void operator()() noexcept {}
    void reset() noexcept {}
};

// Always emits a single pause/yield hint on each failed attempt.
struct PauseBackoff {
    void operator()() noexcept { cpu_relax(); }
    void reset() noexcept {}
};

// Adaptive spin backoff:
// - First `SpinIters` misses: tight spin (avoids ~36 ns _mm_pause penalty on brief waits).
// - Next `PauseIters` misses: cpu_relax() (_mm_pause / yield).
// - Beyond that: std::this_thread::yield() to avoid starving co-scheduled tasks.
template <std::uint32_t SpinIters = 16, std::uint32_t PauseIters = 128>
struct AdaptiveBackoff {
    std::uint32_t count = 0;

    void operator()() noexcept {
        if (count < SpinIters) {
            ++count;
        } else if (count < SpinIters + PauseIters) {
            ++count;
            cpu_relax();
        } else {
            std::this_thread::yield();
        }
    }

    void reset() noexcept { count = 0; }
};

} // namespace lfq
