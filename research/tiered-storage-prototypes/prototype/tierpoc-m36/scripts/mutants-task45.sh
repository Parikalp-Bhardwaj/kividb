#!/bin/sh
# Memory-ownership, disk-admission and timeout mutants. Each runs
# the focused test binaries (memory, admission, disk, commands) under
# TIERPOC_ARCH=A; the memory and admission tests loop over A, B and C
# themselves where the path differs. A 10-minute watchdog per mutant turns a
# hang into a failure. Summary in logs/m35/task45/mutants/summary.txt.
set -u
cd "$(dirname "$0")/.."
[ "${OVERWRITE_LOGS:-}" = 1 ] || { echo "refusing: this rewrites published files under logs/; set OVERWRITE_LOGS=1 to run it (git checkout restores them)" >&2; exit 2; }
export CARGO_BUILD_JOBS=2
MUTANTS=${MUTANTS:-"mut_retire_without_transfer mut_install_keeps_charge mut_cancel_releases_charge mut_reserve_before_admission mut_release_permit_on_timeout mut_deadline_per_round mut_reuse_abandoned_range"}
out=logs/m35/task45/mutants
mkdir -p "$out"
[ -f "$out/summary.txt" ] || echo "mutant | failing tests | names" > "$out/summary.txt"
for m in $MUTANTS; do
  log=$out/$m.log
  echo "== cargo test --offline --features $m --test memory --test admission --test disk --test commands --no-fail-fast" > "$log"
  perl -e 'alarm shift; exec @ARGV' 600 nice -n 10 cargo test --offline --features "$m" \
    --test memory --test admission --test disk --test commands --no-fail-fast -- --test-threads=2 >> "$log" 2>&1
  echo "== exit $?" >> "$log"
  n=$(grep -cE '^test .* FAILED$' "$log")
  names=$(grep -E '^test .* FAILED$' "$log" | sed 's/^test //; s/ \.\.\. FAILED$//' | tr '\n' ' ')
  rm -rf tmp-data/t*
  grep -v "^$m |" "$out/summary.txt" > "$out/summary.tmp"
  echo "$m | $n | $names" | tee -a "$out/summary.tmp"
  mv "$out/summary.tmp" "$out/summary.txt"
done
