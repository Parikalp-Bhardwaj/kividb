#!/usr/bin/env bash
# The entry-layout matrix for a quiet machine. Every layout, hot GET and SET,
# 1 and 4 threads, 128 B and 1 KiB, uniform and zipf 0.99, on the hot, cold80
# and clean datasets. Configurations run in a fresh random order every rep,
# each with its own prefill and warm-up. Output: one JSON line per run, plus
# sizes, types, the environment and a summary, under logs/quiet/<stamp>/.
#
#   scripts/layout-matrix.sh                  # 5 reps, 0.5 s warm-up, 2 s runs
#   REPS=7 DURATION=3 scripts/layout-matrix.sh
#   LAYOUTS=plain,a,d-box THREADS=1 scripts/layout-matrix.sh
set -euo pipefail

cd "$(dirname "$0")/.."

REPS=${REPS:-5}
WARMUP=${WARMUP:-0.5}
DURATION=${DURATION:-2}
KEYS=${KEYS:-100000}
LAYOUTS=${LAYOUTS:-all}
THREADS=${THREADS:-1,4}
SIZES=${SIZES:-128,1024}
DISTS=${DISTS:-uniform,zipf}
OPS=${OPS:-get,set}
DATASETS=${DATASETS:-hot,cold80,clean}
SEED=${SEED:-$(date +%s)}
SIZE_KEYS=${SIZE_KEYS:-100000,1000000}

if [ "$REPS" -lt 5 ]; then
    echo "REPS=$REPS: use at least 5 for the quiet run" >&2
fi

stamp=$(date +%Y%m%d-%H%M%S)
out=logs/quiet/$stamp
mkdir -p "$out"

export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2}
cargo build --offline --profile layoutbench
cargo test --offline --quiet 2>&1 | tail -3
bin=target/layoutbench/layout-bench

{
    echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "uname: $(uname -a)"
    echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || grep -m1 'model name' /proc/cpuinfo)"
    echo "ncpu: $(sysctl -n hw.ncpu 2>/dev/null || nproc)"
    echo "mem: $(sysctl -n hw.memsize 2>/dev/null || grep MemTotal /proc/meminfo)"
    sw_vers 2>/dev/null || true
    echo "power: $(pmset -g batt 2>/dev/null | head -1 || true)"
    echo "rustc: $(rustc -V)"
    echo "load before: $(uptime)"
    echo "seed: $SEED reps: $REPS warmup: $WARMUP duration: $DURATION keys: $KEYS"
    echo "layouts: $LAYOUTS threads: $THREADS sizes: $SIZES dists: $DISTS ops: $OPS datasets: $DATASETS"
} > "$out/env.txt"
cat "$out/env.txt"

load=$(uptime | sed 's/.*averages*: *//' | awk -F'[ ,]+' '{print $1}')
if awk "BEGIN {exit !($load > 1.0)}"; then
    echo "warning: 1-minute load average is $load; the run is not on a quiet machine" >&2
fi

if pmset -g batt 2>/dev/null | grep -q "Battery Power"; then
    echo "warning: running on battery; plug in for the quiet run" >&2
fi

"$bin" types > "$out/types.jsonl"
"$bin" sizes --keys "$SIZE_KEYS" --value-size "$SIZES" --layouts "$LAYOUTS" --out "$out/sizes.jsonl"

"$bin" bench --layouts "$LAYOUTS" --threads "$THREADS" --value-size "$SIZES" --dist "$DISTS" \
    --op "$OPS" --dataset "$DATASETS" --keys "$KEYS" --warmup "$WARMUP" --duration "$DURATION" \
    --reps "$REPS" --seed "$SEED" --label "quiet-$stamp" --out "$out/runs.jsonl"

echo "load after: $(uptime)" >> "$out/env.txt"
"$bin" summarize "$out/runs.jsonl" | tee "$out/summary.txt"
echo "results in $out"
