# Lock-Free SPSC/MPMC Ring Buffer & Market-Tick Telemetry Pipeline

A header-only C++20 low-latency queue library and multi-threaded / cross-process market-tick pipeline exploring computer architecture, memory ordering, false sharing, cache-line co-location, zero-copy APIs, CPU core pinning, and hardware-level measurement.

## Project Structure

```text
include/
├── platform.hpp               # Core pinning (pthread_setaffinity_np / SetThreadAffinityMask),
│                              # physical core topology discovery, serialized rdtsc/rdtscp + calibration
├── backoff.hpp                # BusySpinBackoff, PauseBackoff, AdaptiveBackoff<Spin, Pause>
├── market_tick.hpp            # 32-byte trivially copyable MarketTick (2 ticks/64B line) + FastRng
├── latency_stats.hpp          # Exact post-run percentile summary (min/p50/p90/p99/p99.9/p99.99/max)
├── hdr_histogram.hpp          # Fixed-memory HDR-style log-linear histogram (~18.5 KiB, ~1.56% err)
├── spsc_ring_buffer.hpp       # Classic SPSC (64B/128B align, shadows, inline option, zero-copy API)
├── spsc_seq_ring_buffer.hpp   # Cache-line co-located per-slot sequence SPSC (1 hop/msg, 0 CAS, zero-copy)
├── batched_spsc.hpp           # Deferred-publish SPSC + bulk try_push_batch / try_pop_batch
├── spmc_broadcast.hpp         # Disruptor-style zero-copy 1P-NC broadcast ring buffer
├── mpmc_ring_buffer.hpp       # Dmitry Vyukov bounded MPMC (64B/128B cell padding, CAS)
├── scq_mpmc_queue.hpp         # Ruslan Nikolaev bounded SCQ MPMC (dual FAA index rings, global FIFO)
├── sharded_mpmc_queue.hpp     # Zero-CAS P×C SpscSeqRingBuffer crossbar (per-lane FIFO)
├── shm_transport.hpp          # Cross-process shared-memory SPSC (POSIX shm_open / Win32 CreateFileMapping)
└── mutex_queue.hpp            # Bounded std::mutex + std::condition_variable baseline (+ size_locked)
tests/
└── test_queues.cpp            # 38 unit, lifetime, wraparound, zero-copy, SPSC/SPMC/MPMC/SHM tests
bench/
└── bench_queues.cpp           # Ping-pong RTT, streaming, backoff, 64B vs 128B, MPMC scaling, sweep, SPMC
src/
├── telemetry_pipeline.cpp     # Ingestion -> strategy pipeline (HDR histogram + CO-aware latency)
└── shm_pipeline.cpp           # Cross-process IPC demo spawning a real child process
scripts/
└── run_perf.sh                # Linux perf stat counter wrapper (L1/LLC misses, ctx switches, migrations)
.github/workflows/
└── ci.yml                     # Linux GCC/Clang Release + TSan + ASan/UBSan + zero-seq_cst gate
```

## Key Design Decisions

### 1. Strict C++20 Memory Ordering (Zero `seq_cst` on Queue Atomics)
Every atomic operation across all lock-free queue headers uses `memory_order_relaxed`, `memory_order_acquire`, `memory_order_release`, or `memory_order_acq_rel` — CI enforces zero `memory_order_seq_cst` outside `platform.hpp`'s non-x86/non-ARM `atomic_signal_fence` fallback:

- **Classic SPSC (`SpscRingBuffer`)**: Power-of-two bitmask wrap with free-running monotonic indices (all `Capacity` slots usable), cached local shadows, configurable `AlignBytes` (`64` or `128`), optional `InlineStorage`, pluggable `Backoff`, and zero-copy `try_reserve()`/`commit()` + `try_peek()`/`consume()`.
- **Co-Located Per-Slot Sequence SPSC (`SpscSeqRingBuffer`)**: Places each slot's `std::atomic<std::size_t> sequence` and payload `T` on the same `AlignBytes`-aligned cell, reducing ping-pong to 1 cross-core cache-line hop and removing the shared `head_` hotspot (zero CAS, zero batching).
- **Batched Classic SPSC (`BatchedSpscRingBuffer`)**: Defers `head_`/`tail_` `release` stores every `BatchSize` items (with explicit `flush_producer()`/`flush_consumer()`) plus bulk `try_push_batch`/`try_pop_batch`.
- **Zero-Copy Broadcast (`SpmcBroadcastBuffer`)**: Disruptor-style 1P-NC fan-out where every consumer reads the same immutable slot without copying ticks *N* times; producer tracks `cached_min_tail_` across all consumers.
- **Vyukov MPMC (`MpmcRingBuffer`)**: Per-slot sequence counters + CAS cursors, strict global FIFO, configurable `64B` vs `128B` padding.
- **Nikolaev Bounded SCQ (`ScqMpmcQueue`)**: Dual `fetch_add` (FAA) index rings (`free_q_` + `data_q_`) + fixed slot pool, strict global FIFO, supports non-trivial/move-only types.
- **Zero-CAS Crossbar (`ShardedMpmcQueue`)**: `MaxProducers × MaxConsumers` matrix of dedicated `SpscSeqRingBuffer` lanes — zero CAS, near-linear scaling, trading global FIFO for per-lane FIFO.
- **Cross-Process Shared Memory (`ShmSpscRingBuffer` + `SharedMemoryRegion`)**: Offset-/pointer-free inline ring buffer with magic/version/size/capacity handshake, `MAP_POPULATE` + best-effort `mlock` (`VirtualLock` on Windows).

### 2. Measurement Rigor
- **Cross-Platform Pinning**: `pthread_setaffinity_np` + `/sys/devices/system/cpu` on Linux; `SetThreadAffinityMask` + `GetLogicalProcessorInformationEx` on Windows (auto-skips SMT siblings and prefers P-cores).
- **Serialized `rdtsc`/`rdtscp`**: `lfence; rdtsc; lfence` (start) and `rdtscp; lfence` (end), calibrated against `steady_clock`, checking `CPUID 0x80000007 EDX[8]` for invariant TSC.
- **Fixed-Memory HDR Histogram (`HdrHistogram`)**: `SubBits=6, NumExpGroups=36` uses only `18,992` bytes (~1.56% max relative error up to `2^42` cycles) — zero heap allocation even at billions of ticks.
- **Coordinated-Omission Awareness**: `telemetry_pipeline` records both *handoff* latency (`t_recv - ingest_tsc`) and *scheduled-arrival* latency (`t_recv - due_tsc`), plus `MutexQueue::size_locked()` depth sampling.

## Build & Run

### Linux / macOS (CMake or Make)
```bash
make all && make test && make bench && make pipeline && make shm
# or with CMake:
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/shm_pipeline --role selftest --ticks 1000000
# Hardware counters (requires linux-perf):
./scripts/run_perf.sh
```

### Windows (MSYS2 UCRT64 `g++` + `mingw32-make`)
```powershell
mingw32-make all
.\build\test_queues.exe
.\build\bench_queues.exe
.\build\telemetry_pipeline.exe --compare
.\build\shm_pipeline.exe --role selftest --ticks 1000000
```

## Benchmark Results

Host: 12-logical-CPU / 8-physical-core hybrid x86-64 Windows laptop (`[0,1:cls1] [2,3:cls1] [4,5:cls1] [6,7:cls1] [8..11:cls0]`), invariant TSC @ `2.6112 GHz`, MSYS2 UCRT64 `g++ 14.2.0` (`-std=c++20 -O3 -march=native`), pinned to distinct P-cores `0` and `2` (no OS `isolcpus`).

### Snapshot A — Baseline Unthrottled Run (2026-12-19)
`MarketTick` (32 B), `Capacity = 1024`, 200k ping-pong samples (30k `Mutex+CV`), 10M streaming msgs (1M `Mutex+CV`).

| Queue / Config | RTT min (ns) | RTT p50 (ns) | RTT p99 (ns) | RTT p99.9 (ns) | Stream (M msgs/s) |
|---|---:|---:|---:|---:|---:|
| `SPSC(pad=0, shadow=0)` | 173 | 231 | 316 | 489 | 29.07 |
| `SPSC(pad=1, shadow=1) [opt]` | 152 | 192 | 236 | 278 | 32.13 |
| **`SPSC-seq (colocated cell)`** | **83** | **132** | **221** | **277** | **100.37** |
| `SPSC-seq (SMT siblings 0,1)` | 57 | 61 | 110 | 113 | — |
| `MPMC Vyukov (pad=1, 64B)` | 95 | 135 | 221 | 256 | 91.58 |
| `MPMC Vyukov (pad=0)` | 93 | 197 | 296 | 335 | 90.10 |
| `std::mutex + condition_var` | 2,195 | 9,513 | 32,538 | 536,710 | 8.38 |

Derived one-way hop (`RTT/2`): `SPSC-seq` **p50 = 66 ns / p99 = 111 ns** vs `Mutex+CV` **p50 = 4,756 ns / p99 = 16,269 ns** (**147.0× faster at p99**). On SMT siblings sharing L1D, `SPSC-seq` drops to **61 ns RTT (~30 ns one-way)**.

#### Trade-Off: Single-Hop Latency (`SPSC-seq`) vs. Batched Head Publication
In a lightweight micro-probe (`10M` `MarketTick` msgs, `acc += t.seq`, 2 runs), deferring `head_` publication in classic SPSC showed the exact throughput-vs-latency trade-off:
- Classic SPSC (every msg): **39.05–39.24 M/s** (`2.16M–2.19M` empty spins)
- Classic SPSC (batch 16): **58.44–62.87 M/s** (up to 15-msg publish stall)
- Classic SPSC (batch 64): **133.71–135.97 M/s** (up to 63-msg tail delay)
- `SPSC-seq` (no batch): **171.85–173.31 M/s** (1 hop/msg, zero batching, zero CAS)

### Snapshot B — Expanded Feature Suite (2026-12-20)
> **Run-condition note:** Snapshot B ran under lower CPU turbo / heavier background load (~2.2× slower absolute clock across every row vs Snapshot A). Compare rows *within* Snapshot B, not against Snapshot A's absolute numbers.

#### Ping-Pong RTT: Backoff, `64B` vs `128B`, Inline Storage, and `SCQ-FAA`
| Queue / Config | min (ns) | p50 (ns) | p99 (ns) | p99.9 (ns) |
|---|---:|---:|---:|---:|
| `SPSC-seq (64B, PauseBackoff)` | 169 | 301 | 553 | 9,894 |
| **`SPSC-seq (64B, Adaptive<16,128>)`** | 178 | **293** | 496 | **773** |
| `SPSC-seq (64B, BusySpin)` | 188 | 321 | **452** | 2,721 |
| `SPSC-seq (128B)` | 170 | 325 | 560 | 825 |
| `SPSC-seq (64B, inline)` | 176 | 311 | 515 | 2,711 |
| `MPMC Vyukov (64B)` | 211 | 358 | 595 | 13,137 |
| `MPMC Vyukov (128B)` | 214 | 365 | 607 | 4,310 |
| `MPMC SCQ (FAA, 64B)` | 473 | 875 | 1,788 | 35,398 |
| `std::mutex + condition_var` | 6,539 | 20,144 | 484,664 | 3,180,940 |

#### Streaming Throughput (`1P1C`, `Capacity = 1024`, `10M` msgs; `Mutex`: `1M`)
| Queue / Config | M msgs/s | ns/msg |
|---|---:|---:|
| `SPSC(pad=1, shadow=1, 64B)` | 9.64 | 103.8 |
| `SPSC(pad=1, shadow=1, inline)` | 9.80 | 102.1 |
| `SPSC-seq (64B, copy)` | 46.67 | 21.4 |
| `SPSC-seq (64B, zero-copy)` | 44.96 | 22.2 |
| `SPSC-seq (128B)` | 22.61 | 44.2 |
| `BatchedSpsc (K=64, single-op)` | 56.74 | 17.6 |
| **`BatchedSpsc (K=64, bulk-64)`** | **82.49** | **12.1** |
| `MPMC Vyukov (64B)` | 13.24 | 75.5 |
| `MPMC Vyukov (128B)` | 13.65 | 73.3 |
| `MPMC SCQ (FAA, 64B)` | 3.31 | 302.4 |
| `std::mutex + condition_var` | 1.31 | 765.6 |

#### MPMC Contention Scaling (`Capacity = 1024`, `~4M` msgs)
| Config | `1P1C` (M/s) | `2P2C` (M/s) | `4P4C` (M/s) | Ordering |
|---|---:|---:|---:|---|
| `Vyukov pad=0` | 9.08 | 4.29 | 2.39 | Global FIFO |
| `Vyukov 64B` | **18.69** | 5.02 | 3.65 | Global FIFO |
| `Vyukov 128B` | 10.51 | 4.73 | 3.18 | Global FIFO |
| `SCQ FAA 64B` | 3.41 | 3.69 | 1.91 | Global FIFO |
| **`Sharded 0-CAS crossbar`** | 16.45 | **65.75** | **19.10** | Per-lane FIFO |

- **Empirical `64B` vs `128B` verdict**: `64B` beat `128B` across `SPSC-seq` and `Vyukov` at `Capacity = 1024` because doubling cell stride halves L1/L2 cache density.
- **Why dual-ring `SCQ-FAA` trailed `Vyukov` at 1–4P**: Wrapping arbitrary 32B payloads requires two SCQ rings (`free_q_` + `data_q_`) plus an indirect slot lookup (~4 atomics & 2× indirection per op). Single-cursor FAA only overtakes CAS-retry loops at much higher thread counts (16–64+).
- **Why `Sharded 0-CAS` won decisively**: Eliminating shared cursors delivered **13.1×** `Vyukov 64B` at `2P2C` and **5.2×** at `4P4C` (when relaxed per-lane FIFO is acceptable).

#### Payload-Size Sweep (`1P1C`, `Capacity = 1024`, `5M` msgs, M msgs/s)
| Payload | Classic SPSC | `BatchedSpsc-64` | `SPSC-seq 64B` |
|---:|---:|---:|---:|
| **8 B** | **36.09** | 35.19 | 8.01 |
| **32 B** | 5.07 | 9.14 | **32.07** |
| **64 B** | 5.50 | **20.07** | 17.66 |
| **128 B** | 12.09 | **23.49** | 18.20 |
| **256 B** | 8.86 | **19.14** | 18.67 |

Tiny `8 B` payloads pack 8 per cache line, so spatial prefetching makes packed classic/batched SPSC **4.5× faster** than 64 B padded `SPSC-seq` cells; at `32 B` (`MarketTick`), `SPSC-seq` wins; at `64–256 B`, copy cost dominates and `BatchedSpsc-64` edges ahead.

#### SPMC Broadcast (`1P3C` zero-copy, `5M` ticks) & Telemetry Pipeline (`--compare`, HDR + CO-aware)
- **`SpmcBroadcastBuffer 1P3C`**: `3.79 M ticks/s/consumer` (**`11.37 M` fan-out deliveries/s**), zero extra copies.
- **`telemetry_pipeline --compare`** (`1M` ticks @ `1M/s` paced, `Capacity = 4096`, HDR `18,992 B/hist`, checksum `0x6426549c06f927d0` identical across all 6 configs):
  - `SPSC-seq (copy)`: `1.00 M ticks/s`, handoff **p50 = 257 ns**, CO-aware **p50 = 383 ns**
  - `SPSC-seq (zero-copy)`: `0.99 M ticks/s`, handoff **p50 = 309 ns**, CO-aware **p50 = 496 ns**
  - `SPSC(pad=1, shadow=1)`: `1.00 M ticks/s`, handoff p50 = `349 ns`, CO-aware p50 = `612 ns`
  - `SPSC(pad=0, shadow=0)`: `0.99 M ticks/s`, handoff p50 = `34.9 µs`, CO-aware p50 = `791 µs` (`max_depth = 4,096`)
  - `MPMC Vyukov (pad=1)`: slipped to `0.50 M ticks/s` (CO-aware p50 = `102.8 ms`, `max_depth = 4,089`)
  - `Mutex + CondVar`: slipped to `0.42 M ticks/s` (CO-aware p50 = `1.17 s`, `max_depth = 4,073`) — coordinated-omission tracking exposes cumulative backlog invisible in handoff-only timing!
- **Cross-Process Shared Memory (`shm_pipeline --role selftest --ticks 1000000`)**: 2 independent OS processes exchanged `1,000,000` ticks over a `262,336`-byte shared mapping (`bad = 0`, matching checksum `0x00000354554137b4`, `7.51 M msgs/s`, `min` one-way IPC latency **`164 ns`**).

## Verification Summary
- `test_queues` passes all **38** tests: `HdrHistogram`, `ShmSpscRingBuffer`, wraparound across all queue families (`64B`, `128B`, `InlineStorage`), zero-copy `try_reserve`/`commit` + `try_peek`/`consume`, non-trivial move-only lifetimes (`live == 0`), `BatchedSpsc`, `SpmcBroadcast` (`1P3C`), `ShardedMpmc` (`2P2C`/`4P4C`), `ScqMpmcQueue` (including tight `cap=4`/`16` under `4P4C`, `1P4C`, `4P1C`), `Vyukov` (`64B`/`128B`/`pad=0`), and `MutexQueue`.
- `shm_pipeline --role selftest` verifies real cross-process shared-memory IPC (`bad = 0`, identical checksums).
- Zero warnings under `-std=c++20 -O3 -march=native -Wall -Wextra -Wpedantic -Wshadow -Wconversion`.
- Linux CI (`.github/workflows/ci.yml`) configured for `gcc`/`clang` Release + `ctest` + `shm_pipeline`, `TSan`, `ASan+UBSan`, and zero-`seq_cst` enforcement (runs on GitHub Actions upon push).
