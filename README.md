# Lock-Free SPSC/MPMC Ring Buffer & Market-Tick Telemetry Pipeline

A header-only C++20 low-latency queue library and multi-threaded market-tick pipeline exploring computer architecture, memory ordering, false sharing, cache-line co-location, and CPU core pinning.

## Project Structure

```text
include/
├── platform.hpp               # Core pinning (pthread_setaffinity_np / SetThreadAffinityMask),
│                              # physical core topology discovery, serialized rdtsc/rdtscp + calibration
├── market_tick.hpp            # 32-byte trivially copyable MarketTick (2 ticks/64B line) + FastRng
├── latency_stats.hpp          # Exact post-run percentile summary (min/p50/p90/p99/p99.9/p99.99/max)
├── spsc_ring_buffer.hpp       # Classic head/tail SPSC (alignas(64), cached shadows, power-of-2 bitmask)
├── spsc_seq_ring_buffer.hpp   # Cache-line co-located per-slot sequence SPSC (1 hop/msg, zero CAS)
├── mpmc_ring_buffer.hpp       # Dmitry Vyukov bounded MPMC (per-slot sequence counters + CAS)
└── mutex_queue.hpp            # Bounded std::mutex + std::condition_variable baseline
tests/
└── test_queues.cpp            # Wraparound, non-trivial move-only lifetimes, SPSC/MPMC stress tests
bench/
└── bench_queues.cpp           # Ping-pong RTT (cycles & ns), streaming throughput, MPMC contention scaling
src/
└── telemetry_pipeline.cpp     # Simulated network-ingestion -> strategy/worker market-tick pipeline
```

## Key Design Decisions

### 1. Strict C++20 Acquire/Release Memory Ordering (Zero `seq_cst`)
Every atomic operation across `spsc_ring_buffer.hpp`, `spsc_seq_ring_buffer.hpp`, and `mpmc_ring_buffer.hpp` explicitly uses `memory_order_relaxed`, `memory_order_acquire`, or `memory_order_release` — no `std::memory_order_seq_cst` appears in code:

- **Classic SPSC (`SpscRingBuffer`)**:
  - Power-of-two capacity with bitmask indexing (`idx & (Capacity - 1)`) and free-running monotonic `std::size_t` indices so all `Capacity` slots are usable (no wasted sentinel slot).
  - Producer loads `head_` `relaxed` (single writer), checks `cached_tail_` (reloading `tail_` `acquire` only when full), constructs `T` via placement-new (`std::construct_at`), and publishes via `head_.store(head + 1, release)`.
  - Consumer loads `tail_` `relaxed` (single writer), checks `cached_head_` (reloading `head_` `acquire` only when empty), moves/destroys the slot, and publishes via `tail_.store(tail + 1, release)`.
  - `PadIndices` and `UseCachedShadows` are template toggles so benchmarks can ablate false sharing and shadow-index caching directly.
- **Co-Located Per-Slot Sequence SPSC (`SpscSeqRingBuffer`)**:
  - Stores each slot's `std::atomic<std::size_t> sequence` and payload `T` inside the **same 64-byte `alignas(64)` cell**.
  - Eliminates the shared `head_` / `tail_` coherency hotspot and reduces ping-pong cross-core transfers from 2 cache lines (index + slot) to 1 — with zero CAS instructions and zero batching delay.
- **Vyukov Bounded MPMC (`MpmcRingBuffer`)**:
  - Per-slot sequence numbers eliminate ABA hazards and lock contention.
  - `enqueue_pos_` and `dequeue_pos_` sit on separate `alignas(64)` cache lines; `PadCells = true` isolates adjacent cells on separate 64-byte cache lines to prevent inter-slot false sharing.
  - `compare_exchange_weak(..., relaxed, relaxed)` claims the slot ticket while `cell.sequence` `acquire`/`release` establishes payload happens-before ordering.

### 2. Cross-Platform Thread Pinning & TSC Timing
`platform.hpp` discovers physical core topology (skipping SMT siblings when pinning producer/consumer to distinct physical cores and preferring highest-efficiency cores on hybrid CPUs):
- **Linux**: `pthread_setaffinity_np` + `/sys/devices/system/cpu` topology.
- **Windows**: `SetThreadAffinityMask(GetCurrentThread(), ...)` + `GetLogicalProcessorInformationEx`.
- **Timing**: `lfence; rdtsc; lfence` (start) and `rdtscp; lfence` (end), calibrated against `std::chrono::steady_clock`, checking `CPUID 0x80000007 EDX[8]` for invariant TSC.

### 3. Generic Storage & Lifetime Hygiene
All queues use 64-byte aligned raw storage allocated once at construction (preventing thread-stack overflow for large capacities while keeping hot paths heap-free) with `std::construct_at`, `std::launder`, and `std::destroy_at`. Non-default-constructible, move-only types are supported and destroyed cleanly on queue teardown.

## Build & Run

### Linux / macOS (CMake or Make)
```bash
make all
make test
make bench
make pipeline
```
or with CMake:
```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure
./build/bench_queues
./build/telemetry_pipeline --compare
```

### Windows (MSYS2 UCRT64 `g++` + `mingw32-make`)
```powershell
mingw32-make all
.\build\test_queues.exe
.\build\bench_queues.exe
.\build\telemetry_pipeline.exe --compare
```

CLI options:
- `bench_queues --iters 200000 --msgs 10000000 --core-a 0 --core-b 2 [--no-pin]`
- `telemetry_pipeline --compare --ticks 1000000 --rate 1000000` (`--rate 0` for unthrottled burst, `--queue spsc|spsc-seq|spsc-raw|mpmc|mutex`)

## Benchmark Results

Measured on a 12-logical-CPU / 8-physical-core hybrid x86-64 Windows machine (topology: `[0,1:cls1] [2,3:cls1] [4,5:cls1] [6,7:cls1] [8..11:cls0]`), invariant TSC @ `2.6112 GHz`, MSYS2 UCRT64 `g++ 14.2.0` (`-std=c++20 -O3 -march=native`), `MarketTick` (32 bytes), `Capacity = 1024`, pinned to distinct P-cores `0` and `2` (no OS `isolcpus`).

### 1. Ping-Pong Round-Trip Latency (`A -> q_fwd -> B -> q_rev -> A`)
Single-clock `rdtsc` measurement on Thread A (eliminates cross-core TSC skew). 200,000 samples (30,000 for `std::mutex + condition_variable`).

| Queue / Config | min (ns) | p50 (ns) | p90 (ns) | p99 (ns) | p99.9 (ns) | p99.99 (ns) | max (ns) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `SPSC(pad=0, shadow=0)` | 173 | 231 | 280 | 316 | 489 | 49,741 | 843,607 |
| `SPSC(pad=1, shadow=0)` | 149 | 255 | 267 | 283 | 676 | 62,708 | 707,337 |
| `SPSC(pad=0, shadow=1)` | 183 | 265 | 271 | 282 | 354 | 40,717 | 317,021 |
| `SPSC(pad=1, shadow=1) [opt]` | 152 | 192 | 199 | 236 | 278 | 66,180 | 990,588 |
| **`SPSC-seq (colocated cell)`** | **83** | **132** | **173** | **221** | **277** | **52,178** | **2,530,526** |
| `SPSC-seq (SMT siblings 0,1)` | 57 | 61 | 64 | 110 | 113 | 14,173 | 528,459 |
| `SPSC-seq (unpinned)` | 57 | 129 | 174 | 213 | 255 | 5,216 | 480,953 |
| `MPMC Vyukov (pad=1)` | 95 | 135 | 184 | 221 | 256 | 31,903 | 414,287 |
| `MPMC Vyukov (pad=0)` | 93 | 197 | 230 | 296 | 335 | 37,888 | 682,647 |
| `std::mutex + condition_var` | 2,195 | 9,513 | 9,737 | 32,538 | 536,710 | 1,231,788 | 7,395,050 |

Derived one-way hop (`RTT / 2`): `SPSC-seq` **p50 = 66 ns / p99 = 111 ns** vs `std::mutex + condition_var` **p50 = 4,756 ns / p99 = 16,269 ns** (**147.0× faster at p99**). On SMT siblings sharing L1D, `SPSC-seq` drops to **p50 = 61 ns RTT (~30 ns one-way)**.

### 2. Sustained Streaming Throughput (1P1C, `Capacity = 1024`)
10M messages for lock-free queues; 1M messages for `Mutex+CV`.

| Queue / Config | M msgs/s | ns/msg | time (ms) |
|---|---:|---:|---:|
| `SPSC(pad=0, shadow=0)` | 29.07 | 34.4 | 343.98 |
| `SPSC(pad=1, shadow=0)` | 23.31 | 42.9 | 428.91 |
| `SPSC(pad=0, shadow=1)` | 23.56 | 42.4 | 424.46 |
| `SPSC(pad=1, shadow=1) [opt]` | 32.13 | 31.1 | 311.25 |
| **`SPSC-seq (colocated cell)`** | **100.37** | **10.0** | **99.63** |
| `MPMC Vyukov (pad=1)` | 91.58 | 10.9 | 109.19 |
| `MPMC Vyukov (pad=0)` | 90.10 | 11.1 | 110.99 |
| `std::mutex + condition_var` | 8.38 | 119.3 | 119.27 |

**Architectural finding:** In initial testing, Vyukov MPMC (`91.6 M msgs/s`, `135 ns` RTT) unexpectedly outperformed classic head/tail SPSC (`32.1 M msgs/s`, `192 ns` RTT). Profiling spin counts revealed why: classic SPSC splits `head_` and `slots_[i]` across two cache lines, causing 2 coherence hops per message in ping-pong and continuous RFO bouncing on the single `head_` cache line during streaming (triggering ~2M `_mm_pause()` empty spins, each ~36 ns on this hybrid Intel CPU). Adding `SpscSeqRingBuffer` to co-locate each slot's sequence atomic and 32B payload on one 64B cache line removed both the `head_` hotspot and CAS overhead — reaching **100.37 M msgs/s (10.0 ns/msg)**, **3.1× faster than classic SPSC** and **12.0× faster than `Mutex+CV`**, with zero batching.

#### Trade-Off: Single-Hop Latency (`SPSC-seq`) vs. Batched Head Publication
`SPSC-seq` optimizes for **single-hop, zero-batching latency** (1 coherence hop per message with no flush delay). When only bulk throughput matters and batch latency is acceptable, classic SPSC can defer updating the shared `head_` / `tail_` indices until every `K` items (calling an explicit `flush()` when bursts go quiet). In a separate lightweight micro-probe (`10M` `MarketTick` msgs, `Capacity = 1024`, pinned cores `0,2`, minimal consumer work `acc += t.seq` across 2 runs), batching showed that exact trade-off:

| Variant | Throughput (M msgs/s) | Producer spins | Consumer spins | Trade-off |
|---|---:|---:|---:|---|
| Classic SPSC (publish every msg) | 39.05–39.24 | 58k–92k | 2.16M–2.19M | 2 cache-line hops + constant `head_` bouncing |
| Classic SPSC (batch `head_` every 16) | 58.44–62.87 | 39k–66k | 1.73M–1.98M | Lower coherence traffic; up to 15-msg publish delay |
| Classic SPSC (batch `head_` every 64) | 133.71–135.97 | 24k–67k | 599k | Amortizes `head_` bounces; up to 63-msg tail delay |
| `MPMC Vyukov (pad=1)` | 95.49–95.55 | 33k–79k | 73k–122k | 1 hop/msg, pays `lock cmpxchg` CAS overhead |
| **`SPSC-seq` (co-located cell, no batch)** | **171.85–173.31** | **29k–42k** | **45k–74k** | **1 hop/msg, zero batching, zero CAS** |

> Note: these micro-probe figures use a lighter consumer loop (`acc += t.seq`) than Table 2 (`acc += t.seq ^ price_ticks`), so they are only comparable within this table. For very small packed payloads (e.g., 8 B integers), batched classic SPSC can overtake 64 B padded cells thanks to spatial cache-line prefetching—provided the workload can tolerate explicit flush/tail latency.

### 3. MPMC Vyukov Contention Scaling (`Capacity = 1024`, ~4M msgs)

| Shape | `pad=1` (M msgs/s) | `pad=0` (M msgs/s) | Padding gain |
|---|---:|---:|---:|
| `1P1C` | 87.96 | 92.40 | ~parity (low overlap) |
| `2P2C` | 17.49 | 14.84 | **+17.9%** |
| `3P3C` | 13.46 | 10.77 | **+25.0%** |
| `4P4C` | 15.40 | 10.05 | **+53.2%** |

Moving from `1P1C` to `2P2C` drops throughput **5.0×** due to CAS contention on `enqueue_pos_` / `dequeue_pos_`. Under multi-thread contention, 64-byte cell padding eliminates inter-slot false sharing and delivers up to **+53%** higher throughput at `4P4C`.

### 4. Market-Tick Telemetry Pipeline (`--compare`, 1M ticks @ 1M ticks/s paced, `Capacity = 4096`)
Simulated network ingestion thread feeds deterministic 32B `MarketTick` events to a strategy/worker thread computing per-symbol best bid/ask, integer EMA, volume, notional, and spread/large-lot alerts. All 5 queues produced the identical FNV-1a strategy book checksum (`0x6426549c06f927d0`, `29,482` alerts).

| Queue / Config | min (ns) | p50 (ns) | p90 (ns) | p99 (ns) | p99.9 (ns) | max depth | prod spins |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`SPSC-seq (colocated cell)`** | **45** | **91** | **147** | 447,445 | 1,232,928 | 1,527 | 0 |
| `SPSC(pad=1, shadow=1) [opt]` | 67 | 131 | 172 | 342,885 | 1,073,970 | 1,000 | 0 |
| `SPSC(pad=0, shadow=0)` | 104 | 203 | 62,746 | 671,765 | 1,762,903 | 4,095 | 24,184 |
| `MPMC Vyukov (pad=1)` | 49 | 101 | 25,403 | 1,107,259 | 2,846,510 | 3,344 | 0 |
| `Mutex + CondVar` | 121 | 3,630 | 239,714 | 1,922,430 | 6,460,576 | — | — |

> Note on p99+ in the paced pipeline: because the benchmark runs on a general-purpose desktop OS without `isolcpus` / `nohz_full` / real-time scheduling, a single ~1 ms OS preemption while ingesting 1M ticks/s queues ~1,000 ticks, pushing the draining tail into the hundreds-of-microseconds range (while steady-state p50/p90 stay at 91–147 ns). Uncontended queue-level tail latency is best read from the ping-pong RTT table above.

## Verification Summary
- `test_queues` passes all 20 unit, wraparound, non-trivial move-only lifetime (`live == 0`), SPSC multi-threaded FIFO integrity (1M msgs × 5 variants), MPMC exact-once delivery (`1P1C`, `2P2C`, `4P4C` padded & unpadded), and `MutexQueue` blocking tests.
- Clean build with zero warnings under `-std=c++20 -O3 -march=native -Wall -Wextra -Wpedantic -Wshadow -Wconversion`.
- Zero `std::memory_order_seq_cst` usage across all lock-free queue headers.
