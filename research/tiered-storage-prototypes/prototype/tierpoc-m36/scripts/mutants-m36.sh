#!/bin/sh
# Milestone 3.6 mutants: mixed architectures, strict memory, failed
# operations. Each runs the focused std test binaries under the
# architectures it affects, and the mixed-store ones also run Loom at
# LOOM_MAX_PREEMPTIONS (3). A 10-minute watchdog per command turns a hang
# into a failure. Summary in logs/m36/mutants/summary.txt.
set -u
cd "$(dirname "$0")/.."
[ "${OVERWRITE_LOGS:-}" = 1 ] || { echo "refusing: this rewrites published files under logs/; set OVERWRITE_LOGS=1 to run it (git checkout restores them)" >&2; exit 2; }
export CARGO_BUILD_JOBS=2
BOUND=${LOOM_MAX_PREEMPTIONS:-3}
MUTANTS=${MUTANTS:-"mut_mixed_a_no_pin mut_mixed_store_arch mut_admit_ignores_limit mut_strict_retain_counts_twice mut_strict_install_releases mut_failed_rmw_applies"}
out=logs/m36/mutants
mkdir -p "$out"
[ -f "$out/summary.txt" ] || echo "mutant | failing tests | names" > "$out/summary.txt"
watch() { perl -e 'alarm shift; exec @ARGV' 600 "$@"; }
for m in $MUTANTS; do
  case $m in
    mut_mixed_*) tests="--test mixed --test pins"; archs="M"; loom=1 ;;
    mut_failed_rmw_applies) tests="--test stress"; archs="B C M"; loom=0 ;;
    *) tests="--test strict --test memory"; archs="A C"; loom=0 ;;
  esac
  log=$out/$m.log
  : > "$log"
  for a in $archs; do
    echo "== TIERPOC_ARCH=$a cargo test --offline --features $m $tests --no-fail-fast" >> "$log"
    TIERPOC_ARCH=$a watch nice -n 10 cargo test --offline --features "$m" $tests --no-fail-fast -- --test-threads=2 2>&1 \
      | sed "s/^test /test [$a] /" >> "$log"
  done
  if [ $loom = 1 ]; then
    echo "== RUSTFLAGS='--cfg loom' LOOM_MAX_PREEMPTIONS=$BOUND cargo test --offline --release --features $m --test loom" >> "$log"
    RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom LOOM_MAX_PREEMPTIONS=$BOUND \
      watch nice -n 10 cargo test --offline --release --features "$m" --test loom --no-fail-fast -- --test-threads=2 2>&1 \
      | sed "s/^test /test [loom] /" >> "$log"
  fi
  n=$(grep -cE '^test .* FAILED$' "$log")
  names=$(grep -E '^test .* FAILED$' "$log" | sed 's/^test //; s/ \.\.\. FAILED$//' | tr '\n' ' ')
  rm -rf tmp-data/t*
  grep -v "^$m |" "$out/summary.txt" > "$out/summary.tmp"
  echo "$m | $n | $names" | tee -a "$out/summary.tmp"
  mv "$out/summary.tmp" "$out/summary.txt"
done
