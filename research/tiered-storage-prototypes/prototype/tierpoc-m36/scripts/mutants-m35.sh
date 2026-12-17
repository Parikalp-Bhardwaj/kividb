#!/bin/sh
# Milestone 3.5 mutants: bugs in the cold-aware handlers (architectures B
# and C). Each runs every std test with TIERPOC_ARCH set to the
# architectures it affects, then the Loom tests at bound 3. A mutant with
# 0 failures survived. Summary in logs/m35/mutants/summary.txt.
set -u
cd "$(dirname "$0")/.."
[ "${OVERWRITE_LOGS:-}" = 1 ] || { echo "refusing: this rewrites published files under logs/; set OVERWRITE_LOGS=1 to run it (git checkout restores them)" >&2; exit 2; }
export CARGO_BUILD_JOBS=2
BOUND=${LOOM_MAX_PREEMPTIONS:-3}
MUTANTS=${MUTANTS:-"mut_capture_no_ref mut_rmw_no_version_check mut_mget_unlocked mut_rmw_double_apply mut_c_skip_pin"}
mkdir -p logs/m35/mutants
[ -f logs/m35/mutants/summary.txt ] || echo "mutant | archs | failing tests | names" > logs/m35/mutants/summary.txt
for m in $MUTANTS; do
  case $m in
    mut_c_skip_pin) archs="C" ;;
    *) archs="B C" ;;
  esac
  log=logs/m35/mutants/$m.log
  {
    for a in $archs; do
      echo "== TIERPOC_ARCH=$a cargo test --offline --features $m --no-fail-fast"
      TIERPOC_ARCH=$a scripts/watchdog.pl ${WATCHDOG:-900} nice -n 10 cargo test --offline --features "$m" --no-fail-fast -- --test-threads=2 2>&1 | sed "s/^test /test [$a] /"
    done
    echo "== RUSTFLAGS='--cfg loom' LOOM_MAX_PREEMPTIONS=$BOUND cargo test --offline --release --features $m --test loom --no-fail-fast"
    RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom LOOM_MAX_PREEMPTIONS=$BOUND \
      scripts/watchdog.pl ${WATCHDOG:-900} nice -n 10 cargo test --offline --release --features "$m" --test loom --no-fail-fast -- --test-threads=2 2>&1 | sed "s/^test /test [loom] /"
  } > "$log"
  n=$(grep -cE '^test .* FAILED$' "$log")
  names=$(grep -E '^test .* FAILED$' "$log" | sed 's/^test //; s/ \.\.\. FAILED$//' | tr '\n' ' ')
  if grep -q '^WATCHDOG TIMEOUT' "$log"; then n=$((n + 1)); names="$names (hang: watchdog)"; fi
  if grep -q '^deadlock; threads' "$log"; then
    n=$((n + 1))
    names="$names loom(deadlock, SIGABRT)"
  fi
  rm -rf tmp-data/t*
  grep -v "^$m |" logs/m35/mutants/summary.txt > logs/m35/mutants/summary.tmp
  echo "$m | $archs | $n | $names" | tee -a logs/m35/mutants/summary.tmp
  mv logs/m35/mutants/summary.tmp logs/m35/mutants/summary.txt
done
