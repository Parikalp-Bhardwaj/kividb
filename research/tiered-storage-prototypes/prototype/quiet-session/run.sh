#!/bin/bash
# One quiet benchmark session: each step waits for a calm machine first.
R=$(cd "$(dirname "$0")/.." && pwd)
# The iso step writes segments to DATA_DIR and deletes them; it must be a dedicated scratch directory.
case "${DATA_DIR:-}" in /*) ;; *) DATA_DIR= ;; esac
if [ -z "$DATA_DIR" ] || [ ! -d "$DATA_DIR" ]; then
  echo "refusing: set DATA_DIR to an existing, dedicated scratch directory with 12 GB free (absolute path)" >&2
  exit 2
fi
export DATA_DIR
load1() { uptime | sed 's/.*averages*: *//' | awk -F'[ ,]+' '{print $1}'; }
calm() {
  for i in $(seq 1 60); do
    l=$(load1); if awk "BEGIN{exit !($l < 1.5)}"; then echo "calm: load $l after ${i}0 s"; return; fi
    sleep 10
  done
  echo "NOT CALM after 10 min: load $(load1); running anyway"
}
power() { if command -v pmset >/dev/null; then pmset -g batt | head -1; else echo "power_supply online: $(cat /sys/class/power_supply/*/online 2>/dev/null | tr '\n' ' ')"; fi; }
step() { echo "=== $1 start $(date '+%F %T') load $(load1) $(power)"; }
done_() { echo "=== $1 end $(date '+%F %T') rc=$2"; }
calm; step native; (cd $R/kivi-native && REPS=5 scripts/native-matrix.sh); done_ native $?
calm; step stores; (cd $R/tierpoc-m36 && PRESET=stores THREADS=1,4,8 SIZES=128,1024 MIXES=100,90 REPS=5 scripts/hotbench-matrix.sh); done_ stores $?
calm; step iso; (cd $R/iso-exp && scripts/iso-quiet.sh); done_ iso $?
# slab-exp reads RSS through macOS-only calls and is not in this bundle.
if [ "$(uname)" = Darwin ] && [ -d "$R/slab-exp" ]; then calm; step slab; (cd $R/slab-exp && scripts/slab-quiet.sh); done_ slab $?; else echo "=== slab skipped: needs macOS and prototype/slab-exp"; fi
calm; step layout; (cd $R/layout-exp && REPS=5 scripts/layout-matrix.sh); done_ layout $?
calm; step ablation; (cd $R/tierpoc-m36 && PRESET=ablation THREADS=1,4 SIZES=128 DISTS=uniform MIXES=100 REPS=5 scripts/hotbench-matrix.sh); done_ ablation $?
calm; step strict; (cd $R/tierpoc-m36 && s=logs/quiet/strict-$(date +%Y%m%d-%H%M%S) && mkdir -p $s && for a in A C; do TIERPOC_ARCH=$a TIERPOC_STRICT_SECS=5 cargo test --offline --release --test strict -- --nocapture --test-threads=1 > $s/strict-release-$a.log 2>&1; done); done_ strict $?
echo "=== SESSION DONE $(date '+%F %T')"
