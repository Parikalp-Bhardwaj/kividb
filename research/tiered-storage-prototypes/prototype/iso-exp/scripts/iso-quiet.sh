#!/bin/sh
# Hot/cold isolation matrix for a quiet machine (HOT-COLD-ISOLATION.md).
# Each repetition runs two processes, with and without --nocache, in random
# order; each process loads the data set once and runs every cell in its own
# random order. About 30 min with the defaults; a watchdog stops it at 40.
#
#   DATA_DIR=/mnt/tier/iso ./scripts/iso-quiet.sh
#   DATA_DIR=/mnt/tier/iso REPS=5 SECS=10 ./scripts/iso-quiet.sh
#
# Writes logs/quiet/<stamp>/{env.txt,order.txt,runs.jsonl,stderr.log,summary.md}.
# WARMUP and SECS are whole seconds. LABEL and LOGROOT rename a trial run.
set -eu
cd "$(dirname "$0")/.."
REPS=${REPS:-3}
KEYS=${KEYS:-2000000}
HOT_KEYS=${HOT_KEYS:-200000}
WARMUP=${WARMUP:-2}
SECS=${SECS:-8}
WORKERS=${WORKERS:-4}
HOT_CLIENTS=${HOT_CLIENTS:-8}
COLD_CLIENTS=${COLD_CLIENTS:-16}
IO_THREADS=${IO_THREADS:-4}
MAX_MEMORY=${MAX_MEMORY:-2G}
LIMIT_SECS=${LIMIT_SECS:-2400}
SEED=${SEED:-1}
LABEL=${LABEL:-quiet}
LOGROOT=${LOGROOT:-logs/quiet}

# Writes about 2 GiB of segments per process and deletes iso-* in DATA_DIR at the end,
# so it runs only against a scratch directory named on purpose.
DATA_DIR=${DATA_DIR:-}
if [ -z "$DATA_DIR" ] || [ ! -d "$DATA_DIR" ]; then
  echo "refusing: set DATA_DIR to an existing, dedicated scratch directory with 12 GB free" >&2
  exit 2
fi

if [ "${ISO_INNER:-}" != 1 ]; then
stamp=$(date +%Y%m%d-%H%M%S)
out=$LOGROOT/$stamp
mkdir -p "$out"

free_kb=$(df -Pk "$DATA_DIR" | awk 'NR==2 {print $4}')
if [ "$free_kb" -lt $((12 * 1024 * 1024)) ]; then
  echo "need 12 GB free in $DATA_DIR, have $((free_kb / 1024)) MB" >&2
  exit 1
fi

{
  date -u
  uname -a
  sysctl -n machdep.cpu.brand_string hw.ncpu hw.memsize 2>/dev/null || true
  sw_vers 2>/dev/null || true
  pmset -g batt 2>/dev/null | head -2 || true
  uptime
  df -h "$DATA_DIR"
  diskutil info "$(df "$DATA_DIR" | awk 'NR==2 {print $1}')" 2>/dev/null | grep -E "Protocol|Solid State|File System Personality" || true
  findmnt -no SOURCE,FSTYPE,OPTIONS --target "$DATA_DIR" 2>/dev/null || true
  echo "docker running containers: $(docker ps -q 2>/dev/null | wc -l | tr -d ' ')"
  rustc --version
  echo "REPS=$REPS KEYS=$KEYS HOT_KEYS=$HOT_KEYS WARMUP=$WARMUP SECS=$SECS WORKERS=$WORKERS HOT_CLIENTS=$HOT_CLIENTS COLD_CLIENTS=$COLD_CLIENTS IO_THREADS=$IO_THREADS MAX_MEMORY=$MAX_MEMORY SEED=$SEED"
  ps -Ao pcpu,comm | sort -rn | head -8
} > "$out/env.txt" 2>&1

CARGO_BUILD_JOBS=2 nice -n 10 cargo build --offline --release --bin tierpoc-iso > "$out/build.log" 2>&1
fi
out=${OUT:-$out}

cells=""
add() { cells="$cells$1
"; }
add "mode=sync,cold=0"
add "mode=park,cold=0"
for m in sync park coalesce; do
  for r in 1000 10000 50000 sat; do add "mode=$m,cold=$r"; done
done
for m in sync park; do
  for d in 100 1000 10000; do add "mode=$m,cold=1000,delay_us=$d"; done
  add "mode=$m,cold=1000,stall_ms=2000,cc=256"
done
for m in park coalesce; do add "mode=$m,cold=sat,skew=100"; done
ncells=$(printf %s "$cells" | grep -c .)

# shuffle SEED: prints stdin lines in a seeded random order.
shuffle() { perl -MList::Util=shuffle -e 'srand($ARGV[0]); print shuffle(<STDIN>)' "$1"; }

[ "${ISO_INNER:-}" = 1 ] || echo "$REPS reps x 2 processes x $ncells cells x $((WARMUP + SECS)) s, plus loading: about $((REPS * 2 * (ncells * (WARMUP + SECS + 1) + 30) / 60)) min" | tee -a "$out/env.txt"

run() {
  rep=$1
  for cache in $(printf 'cache\nnocache\n' | shuffle "$((SEED * 1000 + rep))"); do
    order=$(printf %s "$cells" | shuffle "$((SEED * 1000 + rep * 10 + ${#cache}))" | paste -sd';' -)
    flag=""
    [ "$cache" = nocache ] && flag=--nocache
    echo "rep $rep $cache: $order" >> "$out/order.txt"
    ./target/release/tierpoc-iso --keys "$KEYS" --hot-keys "$HOT_KEYS" --data-dir "$DATA_DIR" \
      --warmup "$WARMUP" --secs "$SECS" --workers "$WORKERS" --hot-clients "$HOT_CLIENTS" \
      --cold-clients "$COLD_CLIENTS" --io-threads "$IO_THREADS" --max-memory "$MAX_MEMORY" \
      --seed "$((SEED + rep))" --label "$LABEL" $flag --cells "$order" \
      >> "$out/runs.jsonl" 2>> "$out/stderr.log" || echo "rep $rep $cache: exit $?" | tee -a "$out/stderr.log"
  done
}

status=0
if [ "${ISO_INNER:-}" = 1 ]; then
  for rep in $(seq 1 "$REPS"); do run "$rep"; done
  exit 0
fi
OUT=$out ISO_INNER=1 perl scripts/watchdog.pl "$LIMIT_SECS" sh scripts/iso-quiet.sh || status=$?
rm -rf "$DATA_DIR"/iso-*
python3 scripts/iso-summary.py "$out/runs.jsonl" > "$out/summary.md"
cat "$out/summary.md"
echo "logs: $out (exit $status)"
exit $status
