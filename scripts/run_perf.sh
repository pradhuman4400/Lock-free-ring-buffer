#!/usr/bin/env bash
set -euo pipefail

# Collect Linux hardware performance counters for the lock-free ring buffer benchmarks.
# Optional isolation hints for lowest tail-latency noise:
#   - Boot kernel with `isolcpus=2,4 nohz_full=2,4 rcu_nocbs=2,4`
#   - Disable SMT / pin frequency governor: `sudo cpupower frequency-set -g performance`
#   - Run with RT priority if desired: `sudo chrt -f 90 ./scripts/run_perf.sh`

BUILD_DIR="${BUILD_DIR:-build}"
CORE_A="${CORE_A:-0}"
CORE_B="${CORE_B:-2}"
MSGS="${MSGS:-10000000}"

if ! command -v perf >/dev/null 2>&1; then
  echo "perf not found (install linux-tools-common / linux-perf)." >&2
  exit 1
fi

if [[ ! -x "${BUILD_DIR}/bench_queues" ]]; then
  echo "Building release targets first..."
  cmake -B "${BUILD_DIR}" -DCMAKE_BUILD_TYPE=Release
  cmake --build "${BUILD_DIR}" -j
fi

EVENTS="cycles,instructions,L1-dcache-loads,L1-dcache-load-misses,LLC-loads,LLC-load-misses,context-switches,cpu-migrations"

echo "=== perf stat: bench_queues (cores ${CORE_A},${CORE_B}, ${MSGS} msgs) ==="
perf stat -e "${EVENTS}" \
  "${BUILD_DIR}/bench_queues" --msgs "${MSGS}" --core-a "${CORE_A}" --core-b "${CORE_B}"

echo ""
echo "=== perf stat: telemetry_pipeline --compare ==="
perf stat -e "${EVENTS}" \
  "${BUILD_DIR}/telemetry_pipeline" --compare --ticks 1000000 --rate 1000000 \
  --producer-core "${CORE_A}" --consumer-core "${CORE_B}"
