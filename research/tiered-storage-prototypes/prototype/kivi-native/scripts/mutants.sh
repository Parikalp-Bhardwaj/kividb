#!/usr/bin/env bash
# Builds each deliberate bug and checks that the std tests catch it.
# Each run writes to a new logs/mutants-<stamp>/; logs/mutants/ holds the recorded run.
set -uo pipefail
cd "$(dirname "$0")/.."
out=logs/mutants-$(date +%Y%m%d-%H%M%S)
[ -e "$out" ] && { echo "refusing: $out already exists" >&2; exit 2; }
mkdir -p "$out"
: > "$out/summary.txt"
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2}
for m in $(sed -n 's/^\(mut_[a-z0-9_]*\) = \[\]$/\1/p' Cargo.toml); do
    nice -n 10 cargo test --offline --no-fail-fast --features "$m" --test commands --test counterexamples \
        > "$out/$m.log" 2>&1
    status=$?
    failed=$(grep -h '^test .* FAILED$' "$out/$m.log" | sed 's/^test \(.*\) \.\.\. FAILED$/\1/' | tr '\n' ' ')
    panicked=$(grep -c "panicked" "$out/$m.log")
    if [ -z "$failed" ]; then
        failed="(abort) $(sed -n "s/^thread '\([^']*\)'.*panicked.*/\1/p" "$out/$m.log" | sort -u | tr '\n' ' ')"
    fi
    if [ $status -ne 0 ]; then
        echo "$m: killed ($panicked panics) by: $failed" | tee -a "$out/summary.txt"
    else
        echo "$m: SURVIVED" | tee -a "$out/summary.txt"
    fi
done
