#!/bin/sh
# Runs the std tests and the Loom tests once per mutant feature and lists
# the tests each mutant makes fail. A mutant with 0 failures survived.
set -u
cd "$(dirname "$0")/.."
if [ "${OVERWRITE_LOGS:-}" != 1 ] && { [ -z "${LOGDIR:-}" ] || [ -n "$(ls -A "$LOGDIR" 2>/dev/null)" ]; }; then
  echo "refusing: set LOGDIR to a new directory, or OVERWRITE_LOGS=1 to rewrite logs/mutants" >&2; exit 2
fi
export CARGO_BUILD_JOBS=2
BOUND=${LOOM_MAX_PREEMPTIONS:-3}
MUTANTS=${MUTANTS:-"mut_skip_version_check mut_early_unpin mut_free_on_del mut_demoter_ignores_pin mut_lock_order mut_reply_leak mut_precheck_no_ref mut_version_reset mut_publish_before_write mut_skip_checksum mut_release_permit_early mut_reuse_buffer_early mut_charge_after_effect"}
LOGDIR=${LOGDIR:-logs/mutants}
mkdir -p "$LOGDIR"
[ -f "$LOGDIR/summary.txt" ] || echo "mutant | failing tests | names" > "$LOGDIR/summary.txt"
for m in $MUTANTS; do
  log=$LOGDIR/$m.log
  {
    echo "== cargo test --offline --features $m --no-fail-fast"
    scripts/watchdog.pl ${WATCHDOG:-900} nice -n 10 cargo test --offline --features "$m" --no-fail-fast -- --test-threads=2 2>&1
    echo "== RUSTFLAGS='--cfg loom' LOOM_MAX_PREEMPTIONS=$BOUND cargo test --offline --release --features $m --test loom --no-fail-fast"
    RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom LOOM_MAX_PREEMPTIONS=$BOUND \
      scripts/watchdog.pl ${WATCHDOG:-900} nice -n 10 cargo test --offline --release --features "$m" --test loom --no-fail-fast -- --test-threads=2 2>&1
  } > "$log"
  n=$(grep -cE '^test .* FAILED$' "$log")
  names=$(grep -E '^test .* FAILED$' "$log" | sed 's/^test //; s/ \.\.\. FAILED$//' | tr '\n' ' ')
  if grep -q '^WATCHDOG TIMEOUT' "$log"; then n=$((n + 1)); names="$names (hang: watchdog)"; fi
  # Loom aborts the whole test binary on a deadlock, so no FAILED line.
  if grep -q '^deadlock; threads' "$log"; then
    n=$((n + 1))
    names="$names loom::$(grep -B1 '^deadlock; threads' "$log" | sed -n "s/^thread '\([a-z_]*\)'.*/\1/p" | head -1)(deadlock, SIGABRT)"
  fi
  # A mutant that deadlocks leaves its test store behind.
  rm -rf tmp-data/t*
  grep -v "^$m |" "$LOGDIR/summary.txt" > "$LOGDIR/summary.tmp"
  echo "$m | $n | $names" | tee -a "$LOGDIR/summary.tmp"
  mv "$LOGDIR/summary.tmp" "$LOGDIR/summary.txt"
done
