#include "hdr_histogram.hpp"
#include "market_tick.hpp"
#include "platform.hpp"
#include "shm_transport.hpp"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#if defined(_WIN32)
#  include <windows.h>
#elif defined(__linux__) || defined(__APPLE__)
#  include <sys/wait.h>
#  include <unistd.h>
#endif

namespace {

constexpr std::size_t kShmCapacity = 4096;
using ShmRing = lfq::ShmSpscRingBuffer<lfq::MarketTick, kShmCapacity>;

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

int run_consumer(const std::string& shm_name,
                 std::uint64_t ticks,
                 int core_id,
                 bool pin) {
    if (pin) lfq::pin_current_thread(core_id);
    const double tsc_ghz = lfq::calibrate_tsc_ghz(60);

    auto region = lfq::SharedMemoryRegion<ShmRing>::open(shm_name);
    ShmRing* ring = region.get();

    lfq::HdrHistogram<> hist;
    ring->header.consumer_ready.store(1, std::memory_order_release);

    lfq::MarketTick tick{};
    std::uint64_t expected_seq = 0;
    std::uint64_t bad = 0;
    std::uint64_t checksum = 0;

    const auto t0 = std::chrono::steady_clock::now();
    for (std::uint64_t i = 0; i < ticks; ++i) {
        ring->pop_spin(tick);
        const std::uint64_t t_recv = lfq::rdtsc_end();
        if (tick.seq != expected_seq++) ++bad;
        checksum += tick.seq ^ static_cast<std::uint64_t>(tick.price_ticks);
        if (t_recv >= tick.ingest_tsc) {
            hist.record(t_recv - tick.ingest_tsc);
        }
    }
    const auto t1 = std::chrono::steady_clock::now();
    const double sec = std::chrono::duration<double>(t1 - t0).count();
    const double mmsgs = (static_cast<double>(ticks) / sec) / 1e6;

    std::printf("[consumer pid] received=%llu bad=%llu throughput=%.2f M msgs/s checksum=0x%016llx\n",
                static_cast<unsigned long long>(ticks),
                static_cast<unsigned long long>(bad),
                mmsgs,
                static_cast<unsigned long long>(checksum));
    std::printf("[consumer pid] one-way IPC latency (HDR ~1.6%% err): "
                "min=%.0f ns p50=%.0f ns p90=%.0f ns p99=%.0f ns p99.9=%.0f ns max=%.0f ns\n",
                static_cast<double>(hist.min()) / tsc_ghz,
                static_cast<double>(hist.percentile(0.50)) / tsc_ghz,
                static_cast<double>(hist.percentile(0.90)) / tsc_ghz,
                static_cast<double>(hist.percentile(0.99)) / tsc_ghz,
                static_cast<double>(hist.percentile(0.999)) / tsc_ghz,
                static_cast<double>(hist.max()) / tsc_ghz);
    return bad == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}

int run_producer(const std::string& shm_name,
                 std::uint64_t ticks,
                 int core_id,
                 bool pin,
                 bool spawn_child,
                 const char* argv0,
                 int child_core) {
    if (pin) lfq::pin_current_thread(core_id);
    auto region = lfq::SharedMemoryRegion<ShmRing>::create(shm_name);
    ShmRing* ring = region.get();

#if defined(_WIN32)
    PROCESS_INFORMATION pi{};
    if (spawn_child) {
        STARTUPINFOA si{};
        si.cb = sizeof(si);
        std::string cmd = std::string("\"") + argv0 + "\" --role consumer --name " +
                          shm_name + " --ticks " + std::to_string(ticks) +
                          " --core " + std::to_string(child_core) +
                          (pin ? "" : " --no-pin");
        if (!CreateProcessA(nullptr, cmd.data(), nullptr, nullptr, FALSE, 0,
                            nullptr, nullptr, &si, &pi)) {
            std::fprintf(stderr, "ERROR: CreateProcessA failed (err=%lu)\n",
                         static_cast<unsigned long>(GetLastError()));
            return EXIT_FAILURE;
        }
    }
#elif defined(__linux__) || defined(__APPLE__)
    pid_t child_pid = -1;
    if (spawn_child) {
        child_pid = fork();
        if (child_pid < 0) {
            std::fprintf(stderr, "ERROR: fork failed\n");
            return EXIT_FAILURE;
        }
        if (child_pid == 0) {
            std::string ticks_s = std::to_string(ticks);
            std::string core_s = std::to_string(child_core);
            if (pin) {
                execl(argv0, argv0, "--role", "consumer", "--name", shm_name.c_str(),
                      "--ticks", ticks_s.c_str(), "--core", core_s.c_str(), nullptr);
            } else {
                execl(argv0, argv0, "--role", "consumer", "--name", shm_name.c_str(),
                      "--ticks", ticks_s.c_str(), "--no-pin", nullptr);
            }
            _exit(127);
        }
    }
#endif

    // Wait for consumer process to map shared memory and signal readiness.
    while (ring->header.consumer_ready.load(std::memory_order_acquire) == 0) {
        lfq::cpu_relax();
    }

    lfq::FastRng rng(0xDEADBEEF12345678ULL);
    auto prices = lfq::kBasePriceTicks;
    std::uint64_t expected_checksum = 0;

    const auto t0 = std::chrono::steady_clock::now();
    for (std::uint64_t seq = 0; seq < ticks; ++seq) {
        const std::uint64_t ts = lfq::rdtsc_start();
        const lfq::MarketTick tick = lfq::make_synthetic_tick(rng, seq, prices, ts);
        expected_checksum += tick.seq ^ static_cast<std::uint64_t>(tick.price_ticks);
        ring->push_spin(tick);
    }
    ring->header.producer_done.store(1, std::memory_order_release);
    const auto t1 = std::chrono::steady_clock::now();

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    std::printf("[producer pid] sent=%llu throughput=%.2f M msgs/s checksum=0x%016llx\n",
                static_cast<unsigned long long>(ticks),
                (static_cast<double>(ticks) / sec) / 1e6,
                static_cast<unsigned long long>(expected_checksum));

    if (spawn_child) {
#if defined(_WIN32)
        WaitForSingleObject(pi.hProcess, INFINITE);
        DWORD exit_code = 1;
        GetExitCodeProcess(pi.hProcess, &exit_code);
        CloseHandle(pi.hThread);
        CloseHandle(pi.hProcess);
        return exit_code == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
#elif defined(__linux__) || defined(__APPLE__)
        int status = 0;
        waitpid(child_pid, &status, 0);
        return (WIFEXITED(status) && WEXITSTATUS(status) == 0) ? EXIT_SUCCESS : EXIT_FAILURE;
#endif
    }
    return EXIT_SUCCESS;
}

} // namespace

int main(int argc, char** argv) {
    std::string role = "selftest";
    std::string shm_name = "lfq_market_tick_demo";
    std::uint64_t ticks = 1'000'000;
    int core_id = -1;
    bool pin = true;

    for (int i = 1; i < argc; ++i) {
        std::uint64_t uv = 0;
        int iv = 0;
        if (std::strcmp(argv[i], "--role") == 0 && i + 1 < argc) {
            role = argv[++i];
        } else if (std::strcmp(argv[i], "--name") == 0 && i + 1 < argc) {
            shm_name = argv[++i];
        } else if (std::strcmp(argv[i], "--ticks") == 0 && i + 1 < argc && parse_u64(argv[++i], uv)) {
            ticks = uv;
        } else if (std::strcmp(argv[i], "--core") == 0 && i + 1 < argc && parse_int(argv[++i], iv)) {
            core_id = iv;
        } else if (std::strcmp(argv[i], "--no-pin") == 0) {
            pin = false;
        } else if (std::strcmp(argv[i], "--help") == 0 || std::strcmp(argv[i], "-h") == 0) {
            std::printf(
                "Usage: shm_pipeline [--role selftest|producer|consumer] [--name NAME] "
                "[--ticks N] [--core C] [--no-pin]\n");
            return EXIT_SUCCESS;
        }
    }

    const auto picked = lfq::select_distinct_physical_cores(2);
    const int prod_core = core_id >= 0 ? core_id : picked[0];
    const int cons_core = (role == "consumer" && core_id >= 0) ? core_id : picked[1];

    try {
        if (role == "selftest") {
            std::printf("=== Cross-Process Shared-Memory Market-Tick Pipeline ===\n");
            std::printf("SHM name=%s | ring=%zu bytes | capacity=%zu | ticks=%llu | cores=%d,%d\n",
                        shm_name.c_str(), sizeof(ShmRing), kShmCapacity,
                        static_cast<unsigned long long>(ticks), prod_core, cons_core);
            return run_producer(shm_name, ticks, prod_core, pin, true, argv[0], cons_core);
        } else if (role == "producer") {
            return run_producer(shm_name, ticks, prod_core, pin, false, argv[0], cons_core);
        } else if (role == "consumer") {
            return run_consumer(shm_name, ticks, cons_core, pin);
        } else {
            std::fprintf(stderr, "Unknown role: %s\n", role.c_str());
            return EXIT_FAILURE;
        }
    } catch (const std::exception& ex) {
        std::fprintf(stderr, "ERROR: %s\n", ex.what());
        return EXIT_FAILURE;
    }
}
