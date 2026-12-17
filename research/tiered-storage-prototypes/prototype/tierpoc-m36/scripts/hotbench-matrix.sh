#!/bin/sh
# The full hot-path ablation matrix, for a quiet machine. Every
# configuration (ladder, isolated mechanisms, models, real stores) runs in a
# random order per repetition, on a fresh store, after a warm-up.
#
#   ./scripts/hotbench-matrix.sh                 # everything, 5 reps
#   REPS=7 THREADS=1,4 ./scripts/hotbench-matrix.sh
#   CONFIGS=ladder,stores SIZES=128 ./scripts/hotbench-matrix.sh
#   PRESET=stores ./scripts/hotbench-matrix.sh     # the stores and their models
#   PRESET=ablation ./scripts/hotbench-matrix.sh   # ladder, isolated mechanisms, models
#
# PRESET only picks CONFIGS (and LABEL); every other variable still applies.
#
# Writes logs/hotbench/<stamp>/{env.txt,runs.jsonl,summary.txt}. The tool
# prints the number of runs and an estimated duration before it starts.
set -eu
cd "$(dirname "$0")/.."
case ${PRESET:-} in
  stores) CONFIGS=${CONFIGS:-plainstore,plainstore-acct,plainstore-entry,store-a,store-b,store-c,store-off,model-a,model-b}
          LABEL=${LABEL:-stores} ;;
  ablation) CONFIGS=${CONFIGS:-ladder,only,models,plainstore,plainstore-acct,plainstore-entry,store-a,store-b}
            LABEL=${LABEL:-ablation} ;;
  "") ;;
  *) echo "unknown PRESET=$PRESET (stores, ablation)" >&2; exit 2 ;;
esac
CONFIGS=${CONFIGS:-ladder,only,models,stores}
THREADS=${THREADS:-1,2,4,8}
SIZES=${SIZES:-128,1024,4096}
DISTS=${DISTS:-uniform,zipf:0.99}
MIXES=${MIXES:-100,90,50}
REPS=${REPS:-5}
WARMUP=${WARMUP:-0.5}
DURATION=${DURATION:-2}
KEYS=${KEYS:-100000}
SAMPLE_EVERY=${SAMPLE_EVERY:-64}
SEED=${SEED:-1}
LABEL=${LABEL:-results}

stamp=$(date +%Y%m%d-%H%M%S)
out=logs/hotbench/$stamp${PRESET:+-$PRESET}
mkdir -p "$out"
CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2} cargo build --offline --profile hotbench --bin tierpoc-hotbench
{
  date; uname -a; sysctl -n machdep.cpu.brand_string hw.ncpu hw.memsize 2>/dev/null || nproc
  rustc -V; uptime
  echo "PRESET=${PRESET:-} CONFIGS=$CONFIGS THREADS=$THREADS SIZES=$SIZES DISTS=$DISTS MIXES=$MIXES REPS=$REPS WARMUP=$WARMUP DURATION=$DURATION KEYS=$KEYS SAMPLE_EVERY=$SAMPLE_EVERY SEED=$SEED"
} > "$out/env.txt" 2>&1

./target/hotbench/tierpoc-hotbench --configs "$CONFIGS" --threads "$THREADS" --value-size "$SIZES" \
  --dist "$DISTS" --mix "$MIXES" --reps "$REPS" --warmup "$WARMUP" --duration "$DURATION" \
  --keys "$KEYS" --sample-every "$SAMPLE_EVERY" --seed "$SEED" --label "$LABEL" --out "$out/runs.jsonl"

uptime >> "$out/env.txt"
./target/hotbench/tierpoc-hotbench --summarize "$out/runs.jsonl" > "$out/summary.txt"
echo "done: $out/summary.txt"
