#!/usr/bin/env bash
# kivi-native matrix for a quiet machine: native-ram vs native-tiered (all
# hot), plus native-tiered GETs on the cold80 dataset (the cold-read path).
# 1 and 4 threads, 128 B and 1 KiB, uniform and zipf, read-only and 90/10.
# Every rep runs all cells in a fresh random order, each in its own process
# with its own prefill and warm-up. Output under logs/quiet/<stamp>/.
#
#   scripts/native-matrix.sh                    # 5 reps, 0.5 s warm-up, 2 s runs: about 12 min
#   REPS=7 DURATION=3 scripts/native-matrix.sh  # check the estimate it prints (30 min cap)
set -euo pipefail
cd "$(dirname "$0")/.."

REPS=${REPS:-5}
WARMUP=${WARMUP:-0.5}
DURATION=${DURATION:-2}
KEYS=${KEYS:-100000}
SEED=${SEED:-$(date +%s)}
SIZE_KEYS=${SIZE_KEYS:-100000 1000000}
OUT=${OUT:-logs/quiet}

[ "$REPS" -ge 5 ] || echo "warning: REPS=$REPS; the quiet run needs at least 5" >&2

stamp=$(date +%Y%m%d-%H%M%S)
out=$OUT/$stamp
mkdir -p "$out"

export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2}
cargo build --offline --profile nativebench --no-default-features --target-dir target/ram
cargo build --offline --profile nativebench --target-dir target/tiered
ram=target/ram/nativebench/kivi-bench
tiered=target/tiered/nativebench/kivi-bench

load1() { uptime | sed 's/.*averages*: *//' | awk -F'[ ,]+' '{print $1}'; }

{
    echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "uname: $(uname -a)"
    echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || grep -m1 'model name' /proc/cpuinfo)"
    echo "ncpu: $(sysctl -n hw.ncpu 2>/dev/null || nproc)"
    sw_vers 2>/dev/null || true
    echo "power: $(pmset -g batt 2>/dev/null | head -1 || true)"
    echo "rustc: $(rustc -V)"
    echo "load before: $(uptime)"
    echo "seed: $SEED reps: $REPS warmup: $WARMUP duration: $DURATION keys: $KEYS"
} > "$out/env.txt"
cat "$out/env.txt"

if awk "BEGIN {exit !($(load1) > 1.0)}"; then
    echo "warning: 1-minute load average is $(load1); not a quiet machine" >&2
fi
if pmset -g batt 2>/dev/null | grep -q "Battery Power"; then
    echo "warning: on battery; plug in for the quiet run" >&2
fi

# Deterministic sizes first (allocator byte counts; timing-independent).
for n in $SIZE_KEYS; do
    for size in 128 1024; do
        for ttl in 0 1; do
            $ram sizes --keys "$n" --value-size "$size" --dataset hot --ttl "$ttl"
            for d in hot cold80 cold100; do
                $tiered sizes --keys "$n" --value-size "$size" --dataset "$d" --ttl "$ttl"
            done
        done
    done
done > "$out/sizes.jsonl"

cells=()
for t in 1 4; do
    for size in 128 1024; do
        for dist in uniform zipf; do
            for op in get mix; do
                cells+=("ram hot $op $t $size $dist" "tiered hot $op $t $size $dist")
            done
            cells+=("tiered cold80 get $t $size $dist")
        done
    done
done
per_run=$(awk "BEGIN {print $WARMUP + $DURATION + 0.6}")
estimate=$(awk "BEGIN {printf \"%.0f\", ${#cells[@]} * $REPS * $per_run / 60}")
echo "${#cells[@]} cells x $REPS reps, about $estimate min" | tee -a "$out/env.txt"
if [ "$estimate" -gt 30 ]; then
    echo "estimate over 30 min; lower REPS or DURATION" >&2
    exit 1
fi

# Warm-up run, not recorded: page in the binaries and settle the clocks.
$tiered bench --dataset hot --op get --threads 1 --value-size 128 --dist uniform \
    --keys "$KEYS" --warmup 0.5 --duration 1 >/dev/null

for rep in $(seq 1 "$REPS"); do
    order=$(printf '%s\n' "${cells[@]}" | awk -v s="$SEED$rep" 'BEGIN {srand(s)} {print rand() "\t" $0}' | sort -k1,1n | cut -f2-)
    while read -r config dataset op t size dist; do
        bin=$ram
        [ "$config" = tiered ] && bin=$tiered
        $bin bench --dataset "$dataset" --op "$op" --threads "$t" --value-size "$size" --dist "$dist" \
            --keys "$KEYS" --warmup "$WARMUP" --duration "$DURATION" --seed "$SEED" \
            --label "rep$rep load=$(load1)" >> "$out/runs.jsonl"
    done <<< "$order"
    echo "rep $rep done, load $(load1)"
done

echo "load after: $(uptime)" >> "$out/env.txt"
$tiered summarize "$out/runs.jsonl" | tee "$out/summary.txt"
echo "results in $out"
