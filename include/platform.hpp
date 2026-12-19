#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <utility>
#include <vector>

#if defined(_WIN32)
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  include <windows.h>
#elif defined(__linux__)
#  include <pthread.h>
#  include <sched.h>
#  include <fstream>
#  include <set>
#  include <string>
#endif

#if defined(__x86_64__) || defined(_M_X64)
#  include <immintrin.h>
#  if defined(_MSC_VER)
#    include <intrin.h>
#  else
#    include <cpuid.h>
#  endif
#endif

namespace lfq {

// Explicit 64-byte cache-line constant avoids GCC's -Winterference-size ABI warning
// while targeting standard x86-64 L1/L2 coherency granularity.
inline constexpr std::size_t kCacheLineSize = 64;

// Hint to the CPU that we are inside a spin-wait loop (reduces memory-order pipeline
// flushes on lock/index transitions and yields execution resources to SMT siblings).
inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
    _mm_pause();
#elif defined(__aarch64__) || defined(_M_ARM64)
    asm volatile("yield" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

// Serialized start timestamp (prevents earlier instructions from drifting after rdtsc
// and prevents rdtsc from executing speculatively before prior work finishes).
inline std::uint64_t rdtsc_start() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
#  if defined(_MSC_VER)
    _mm_lfence();
    const std::uint64_t t = __rdtsc();
    _mm_lfence();
    return t;
#  else
    std::uint32_t lo = 0, hi = 0;
    asm volatile(
        "lfence\n\t"
        "rdtsc\n\t"
        "lfence\n\t"
        : "=a"(lo), "=d"(hi)
        :
        : "memory");
    return (static_cast<std::uint64_t>(hi) << 32) | lo;
#  endif
#else
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
#endif
}

// Serialized end timestamp (rdtscp waits for prior instructions to retire; trailing
// lfence prevents subsequent instructions from reordering ahead of rdtscp).
inline std::uint64_t rdtsc_end() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
#  if defined(_MSC_VER)
    unsigned int aux = 0;
    const std::uint64_t t = __rdtscp(&aux);
    _mm_lfence();
    return t;
#  else
    std::uint32_t lo = 0, hi = 0, aux = 0;
    asm volatile(
        "rdtscp\n\t"
        "lfence\n\t"
        : "=a"(lo), "=d"(hi), "=c"(aux)
        :
        : "memory");
    return (static_cast<std::uint64_t>(hi) << 32) | lo;
#  endif
#else
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
#endif
}

inline bool has_invariant_tsc() noexcept {
#if defined(__x86_64__) || defined(_M_X64)
#  if defined(_MSC_VER)
    int regs[4] = {};
    __cpuid(regs, static_cast<int>(0x80000000u));
    if (static_cast<unsigned>(regs[0]) < 0x80000007u) return false;
    __cpuid(regs, static_cast<int>(0x80000007u));
    return (static_cast<unsigned>(regs[3]) & (1u << 8)) != 0;
#  else
    unsigned int eax = 0, ebx = 0, ecx = 0, edx = 0;
    if (__get_cpuid(0x80000000u, &eax, &ebx, &ecx, &edx) == 0) return false;
    if (eax < 0x80000007u) return false;
    if (__get_cpuid(0x80000007u, &eax, &ebx, &ecx, &edx) == 0) return false;
    return (edx & (1u << 8)) != 0;
#  endif
#else
    return false;
#endif
}

// Measures TSC frequency in cycles/nanosecond (GHz) against steady_clock.
inline double calibrate_tsc_ghz(std::uint32_t sample_ms = 50) noexcept {
#if defined(__x86_64__) || defined(_M_X64)
    const auto t0 = std::chrono::steady_clock::now();
    const std::uint64_t c0 = rdtsc_start();
    const auto target = t0 + std::chrono::milliseconds(sample_ms);
    while (std::chrono::steady_clock::now() < target) {
        cpu_relax();
    }
    const std::uint64_t c1 = rdtsc_end();
    const auto t1 = std::chrono::steady_clock::now();
    const double ns = static_cast<double>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
    if (ns <= 0.0 || c1 <= c0) return 1.0;
    return static_cast<double>(c1 - c0) / ns;
#else
    (void)sample_ms;
    return 1.0; // Fallback timer already returns nanoseconds.
#endif
}

// Returns the number of online logical processors.
inline int logical_core_count() noexcept {
    const unsigned n = std::thread::hardware_concurrency();
    return n > 0 ? static_cast<int>(n) : 1;
}

// Pins the *calling* thread to a specific logical CPU core ID.
// Uses pthread_setaffinity_np on Linux and SetThreadAffinityMask on Windows.
inline bool pin_current_thread(int core_id) noexcept {
    if (core_id < 0) return false;
#if defined(__linux__)
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    return pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset) == 0;
#elif defined(_WIN32)
    if (core_id >= static_cast<int>(sizeof(DWORD_PTR) * 8)) return false;
    const DWORD_PTR mask = (DWORD_PTR{1} << core_id);
    return SetThreadAffinityMask(GetCurrentThread(), mask) != 0;
#else
    (void)core_id;
    return false;
#endif
}

// Returns the logical CPU ID the calling thread is currently running on, or -1 if unknown.
inline int current_cpu_id() noexcept {
#if defined(__linux__)
    return sched_getcpu();
#elif defined(_WIN32)
    return static_cast<int>(GetCurrentProcessorNumber());
#else
    return -1;
#endif
}

// Represents one physical core and its logical SMT thread IDs (plus efficiency class on Windows).
struct PhysicalCoreInfo {
    std::vector<int> logical_ids;
    int efficiency_class = 0; // Higher typically means P-core on hybrid Intel CPUs.
};

// Discovers physical core topology so benchmarks can pin Producer/Consumer to separate
// physical cores (avoiding unintended SMT sibling sharing) and prefer same efficiency class.
inline std::vector<PhysicalCoreInfo> discover_physical_cores() {
    std::vector<PhysicalCoreInfo> result;
#if defined(_WIN32)
    DWORD len = 0;
    GetLogicalProcessorInformationEx(RelationProcessorCore, nullptr, &len);
    if (len > 0) {
        std::vector<std::byte> buf(len);
        auto* raw = reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(buf.data());
        if (GetLogicalProcessorInformationEx(RelationProcessorCore, raw, &len)) {
            std::size_t offset = 0;
            while (offset < len) {
                const auto* info = reinterpret_cast<const SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX*>(
                    buf.data() + offset);
                if (info->Relationship == RelationProcessorCore) {
                    PhysicalCoreInfo core;
                    core.efficiency_class = static_cast<int>(info->Processor.EfficiencyClass);
                    for (WORD g = 0; g < info->Processor.GroupCount; ++g) {
                        const GROUP_AFFINITY& ga = info->Processor.GroupMask[g];
                        if (ga.Group != 0) continue; // Keep group 0 for SetThreadAffinityMask.
                        for (int bit = 0; bit < static_cast<int>(sizeof(KAFFINITY) * 8); ++bit) {
                            if ((ga.Mask & (KAFFINITY{1} << bit)) != 0) {
                                core.logical_ids.push_back(bit);
                            }
                        }
                    }
                    if (!core.logical_ids.empty()) {
                        result.push_back(std::move(core));
                    }
                }
                offset += info->Size;
            }
        }
    }
#elif defined(__linux__)
    const int n = logical_core_count();
    std::set<std::pair<int, int>> seen;
    for (int cpu = 0; cpu < n; ++cpu) {
        const std::string base = "/sys/devices/system/cpu/cpu" + std::to_string(cpu) + "/topology/";
        int pkg = 0, core = cpu;
        std::ifstream fpkg(base + "physical_package_id");
        if (fpkg) fpkg >> pkg;
        std::ifstream fcore(base + "core_id");
        if (fcore) fcore >> core;
        if (seen.insert({pkg, core}).second) {
            PhysicalCoreInfo info;
            std::ifstream fsib(base + "thread_siblings_list");
            std::string list;
            if (fsib && std::getline(fsib, list)) {
                std::size_t pos = 0;
                while (pos < list.size()) {
                    const std::size_t comma = list.find(',', pos);
                    const std::string tok = list.substr(pos, comma - pos);
                    const std::size_t dash = tok.find('-');
                    if (dash == std::string::npos) {
                        info.logical_ids.push_back(std::stoi(tok));
                    } else {
                        const int lo = std::stoi(tok.substr(0, dash));
                        const int hi = std::stoi(tok.substr(dash + 1));
                        for (int id = lo; id <= hi; ++id) info.logical_ids.push_back(id);
                    }
                    if (comma == std::string::npos) break;
                    pos = comma + 1;
                }
            }
            if (info.logical_ids.empty()) info.logical_ids.push_back(cpu);
            result.push_back(std::move(info));
        }
    }
#endif
    if (result.empty()) {
        const int n = logical_core_count();
        for (int i = 0; i < n; ++i) {
            PhysicalCoreInfo info;
            info.logical_ids.push_back(i);
            result.push_back(std::move(info));
        }
    }
    return result;
}

// Returns up to `count` logical CPU IDs on distinct physical cores, preferring highest
// efficiency class (P-cores on hybrid CPUs) so benchmarks avoid P<->E core migration bias.
inline std::vector<int> select_distinct_physical_cores(std::size_t count) {
    auto cores = discover_physical_cores();
    std::stable_sort(cores.begin(), cores.end(),
                     [](const PhysicalCoreInfo& a, const PhysicalCoreInfo& b) {
                         return a.efficiency_class > b.efficiency_class;
                     });
    std::vector<int> picked;
    picked.reserve(count);
    for (const auto& c : cores) {
        if (!c.logical_ids.empty()) {
            picked.push_back(c.logical_ids.front());
            if (picked.size() == count) return picked;
        }
    }
    // Fall back to remaining SMT siblings if caller asked for more threads than physical cores.
    for (const auto& c : cores) {
        for (std::size_t i = 1; i < c.logical_ids.size(); ++i) {
            picked.push_back(c.logical_ids[i]);
            if (picked.size() == count) return picked;
        }
    }
    while (picked.size() < count) {
        picked.push_back(static_cast<int>(picked.size()) % logical_core_count());
    }
    return picked;
}

// Optional helper returning an SMT sibling pair (two logical CPUs sharing one physical core),
// or fallback distinct cores if SMT is disabled.
inline std::pair<int, int> find_smt_pair() {
    auto cores = discover_physical_cores();
    std::stable_sort(cores.begin(), cores.end(),
                     [](const PhysicalCoreInfo& a, const PhysicalCoreInfo& b) {
                         return a.efficiency_class > b.efficiency_class;
                     });
    for (const auto& c : cores) {
        if (c.logical_ids.size() >= 2) {
            return {c.logical_ids[0], c.logical_ids[1]};
        }
    }
    const auto p = select_distinct_physical_cores(2);
    return {p[0], p[1]};
}

} // namespace lfq
