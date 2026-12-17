# tierpoc-iso: hot/cold isolation experiment

A copy of `../tierpoc-m36/` (architecture C, bounded I/O pool, strict memory) with parked cold reads (`src/park.rs`), a completion callback in `src/io.rs`, `DiskConfig::nocache`, the `tierpoc-iso` harness (`src/bin/iso.rs`), `tests/park.rs` and `scripts/iso-quiet.sh`. Design and results: `../../HOT-COLD-ISOLATION.md`. Everything below describes the crate it was copied from.

# tierpoc: milestones 1–3.6

A standalone prototype of the tiering design in `../../MINIMAL-POC-DESIGN.md` (steps 1–3). It is not part of KiviDB and doesn't touch it. `DESIGN-NOTES.md` explains the design. The milestone-2 crate is frozen in `../tierpoc/` and archived in `../baselines/`; this crate started as a copy of it.

What's here:

- A sharded string store with `get/set/del/incr/append/mget/mset`, modes `RamNoPin`, `Ram` and `Tiered`, striped residency pins, logical versions, and the `run_command` protocol with synchronous fetches (milestones 1–2).
- `PlainStore`, a minimal RAM-only baseline with none of the tiering machinery (`../../BASELINE-CORRECTIONS.md`).
- A cold tier behind one trait with two backends: in memory (used by Loom) and **disk** (append-only immutable segment files, CRC32C records, refcounted extents, a capacity bound; `../../DISK-RECORD-FORMAT.md`).
- A bounded I/O thread pool using positional I/O: limits on operations, bytes and buffers, all-or-nothing admission, resources released only at completion (`../../IO-OWNERSHIP-AND-BOUNDS.md`).
- Per-client and global reply-byte budgets, reserved before any read or write.
- A seeded fault-injecting file (`FaultyFile`): short transfers, EINTR, EIO, ENOSPC, bit flips, delays.
- Tests on both backends, a multi-key history checker, Loom ports, 13 mutants, a hot-path bench and `tierpoc-diskbench`.

Not built (by scope): a budget-driven demoter, parking, read coalescing, GC, durability, io_uring.

## Commands

Everything runs offline from the local cargo cache. The only dependency is `loom = "=0.7.2"`, used only under `--cfg loom`. Docker benchmarks share this machine, so every build runs with `CARGO_BUILD_JOBS=2 nice -n 10`. Test data goes to `tmp-data/` (override with `TIERPOC_DATA`). Each test removes its directory; the disk tier deletes its segment files when the store is dropped. `scripts/run-all.sh` runs all of the following and writes `logs/`.

```sh
export CARGO_BUILD_JOBS=2
# build: std, the bench binary, and the Loom test in its own target dir
nice -n 10 cargo build --offline --all-targets
nice -n 10 cargo build --offline --release --bin tierpoc-diskbench
RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom nice -n 10 cargo build --offline --release --test loom
# all std tests (unit, commands on both tiers, disk/fault, pins, stress)
nice -n 10 cargo test --offline -- --nocapture
# stress tests on one tier only
TIERPOC_BACKENDS=disk nice -n 10 cargo test --offline --test stress -- --nocapture
# loom ports (in-memory tier), preemption bounds 2, 3, 4
for p in 2 3 4; do
  RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom LOOM_MAX_PREEMPTIONS=$p \
    nice -n 10 cargo test --offline --release --test loom -- --test-threads=1 --nocapture
done
# mutants: every std test + loom (bound 3) once per mutant feature
./scripts/mutants.sh                     # or MUTANTS="mut_skip_checksum" ./scripts/mutants.sh
# hot-path microbenchmark (baseline, ram-nopin, ram, tiered-mem)
BENCH_SECS=1 REPS=7 THREADS=1,4 nice -n 10 cargo bench --offline --bench hotpath
# physical I/O experiment (prints JSON; a tiny sanity run)
./target/release/tierpoc-diskbench --keys 5000 --value-size 1024 --resident-budget 1M \
  --data-dir tmp-data --segment-size 1M --samples 20000
```

`tierpoc-diskbench` options: `--keys N`, `--value-size B`, `--resident-budget B` (suffixes K/M/G), `--data-dir DIR` (it works in `DIR/tierpoc-diskbench-<pid>/` and removes it), `--segment-size B` (default 64M), `--max-disk B` (default: 1.25 × the records, rounded up to segments, plus one), `--io-threads N` (4), `--samples N` (100000 per histogram), `--seed N`. It exits 1 if any value read back is wrong. For a large run, pick a value budget well below RAM and a data directory on the device under test. On macOS there is no `O_DIRECT`, so disk-backed reads may be served by the page cache.

Logs in `logs/`: `env.log`, `build.log`, `test.log` (all std tests with counts), `faults.log` (disk and fault tests, one at a time), `pins.log`, `loom-p{2,3,4}.log`, `mutants/<mutant>.log` and `mutants/summary.txt`, `mutants-run.log`, `bench.log`, `diskbench-5000.json`. M2's logs are kept in `logs/m2/`.

## Results (Apple M3 Pro, macOS 25.5, APFS, with Docker load; see `logs/env.log`)

Labels: Model-verified (Loom, exhaustive), Runtime-measured (this machine), Proposal.

- **Tests:** 71 std tests pass (lib 11, commands 28 = 14 × {mem, disk}, disk/fault 20, pins 2, stress 10). Loom: 15/15 at preemption bounds 2, 3 and 4 (1.6 s, 11.1 s, 1 min 20 s). Details are in `../../REAL-DISK-CORRECTNESS.md` and `../../FAULT-INJECTION-RESULTS.md`.
- **Stress (randomized, Runtime-measured):** every history checked as linearizable on both tiers, about 368,000 checked operations in total, including the new multi-key model (GET/SET/DEL/INCR/APPEND/MGET/MSET). The disk tier runs with 20 % short transfers and 10 % EINTR injected. This means no violation was found, not that none exists.
- **Mutants:** 13/13 killed (8 from M2, 5 new disk/budget ones). The six M2 mutants that cause wrong answers are also killed by disk-tier stress alone.
- **Hot path** (`logs/bench.log`, median of 7 × 1 s): GET with 1 thread is 17.9 Mops/s for `PlainStore` and 5.8 for `ram`; with 4 threads, 55.5 vs 21.7. SET with 1 thread is 5.7 vs 3.8. The pin itself costs 3–6 % (`ram` vs `ram-nopin`). The rest of the gap is the protocol around it (`../../BASELINE-CORRECTIONS.md` section 1).
- **Disk bench, tiny** (`logs/diskbench-5000.json`, 5,000 × 1 KiB keys with a 1 MiB budget): 3,976 keys demoted, all 5,000 verified, 0 errors. Resident GET p50/p99 is 83/125 ns. Disk-backed GET p50/p99/p999 is 7.1/16.6/57.6 µs, with one 10 ms outlier (max), probably scheduling under load. The data takes 5 segments and 4.23 MB on disk. Metadata is about 263 B/key (estimate), and RSS is 11.5 MB. Reads probably hit the page cache.

## Milestone 3.5: hot-path ablation and cold-aware handlers

This crate is a copy of milestone 3 (`../tierpoc-m3/`, frozen). It adds:

- `Config.arch`: `Arch::A` (milestone 3, the default), `Arch::B` (cold-aware handlers, `src/cold.rs`) and `Arch::C` (B, plus a pin for an RMW after `max_rounds − 1` captures). The design is in `../../COLD-AWARE-HANDLER-DESIGN.md`, and the comparison in `../../ARCHITECTURE-COMPARISON-M3.5.md`.
- `src/ablation.rs`: a ladder from `PlainStore` to A's hot path, adding one mechanism at a time.
- `tierpoc-hotbench`: a CLI benchmark for the ladder and the stores (`../../HOT-PATH-OVERHEAD-ANALYSIS.md`).
- 14 Loom models for B and C, 5 mutants for B and C, and randomized histories with read faults (`../../M3.5-CORRECTNESS-RESULTS.md`).
- Global memory ownership: hot values that leave the index while a reply holds them are charged as retained until reaped, and a tier read's global charge follows its bytes, including into an abandoned I/O operation (`../../MEMORY-OWNERSHIP-CORRECTIONS.md`).
- Disk admission before offset reservation, `DiskConfig::write_timeout`, one `read_timeout` deadline per command, orphaned-operation and unconsumed-result gauges, and a test gate in `FaultPlan` (`../../DISK-ADMISSION-AND-TIMEOUTS.md`).

```sh
export CARGO_BUILD_JOBS=2
# std tests for one architecture (A is the default); every test file honours TIERPOC_ARCH
for a in A B C; do TIERPOC_ARCH=$a nice -n 10 cargo test --offline -- --nocapture; done
# more stress seeds (default 20)
TIERPOC_ARCH=B TIERPOC_SEEDS=200 nice -n 10 cargo test --offline --release --test stress
# loom, all 29 models (A's 15 + 14 for B/C), bounds 2-4: same command as above
# B/C mutants (std tests under the affected archs + loom bound 3) -> logs/m35/mutants/
./scripts/mutants-m35.sh                 # or MUTANTS=mut_rmw_double_apply ./scripts/mutants-m35.sh
# memory-ownership and disk-admission mutants (focused test binaries) -> logs/m35/task45/mutants/
./scripts/mutants-task45.sh              # or MUTANTS=mut_deadline_per_round ./scripts/mutants-task45.sh
# A's 13 mutants into another log dir
LOGDIR=logs/m35/mutants-a ./scripts/mutants.sh

# hotbench
nice -n 10 cargo build --offline --profile hotbench --bin tierpoc-hotbench
./target/hotbench/tierpoc-hotbench --list                      # every config name
./target/hotbench/tierpoc-hotbench --configs store-a,store-b --threads 1,4 --value-size 128 \
  --dist uniform,zipf:0.99 --mix 100,50 --warmup 0.5 --duration 2 --reps 5 --out runs.jsonl
./target/hotbench/tierpoc-hotbench --summarize runs.jsonl      # median and spread per cell
# the full matrix (>= 5 reps, warm-up, randomized order) -> logs/hotbench/<stamp>/
./scripts/hotbench-matrix.sh             # override with REPS, THREADS, SIZES, DISTS, MIXES, CONFIGS, DURATION, WARMUP
```

`tierpoc-hotbench` options:

- `--configs` takes names or groups: `ladder` (`plain-copy`, `ladder:0`…`ladder:14`), `only` (`only:<mechanism>`), `models` (`model-a`, `model-b`), `stores` (`plainstore`, `plainstore-acct`, `plainstore-entry`, `store-a`, `store-b`, `store-c`, `store-off`) and `all`.
- Workload: `--threads`, `--value-size`, `--dist uniform|zipf|zipf:θ`, `--mix` (read %), `--keys` (100000).
- Run control: `--warmup` and `--duration` (seconds), `--reps`, `--seed`, `--sample-every` (latency sampling), `--alloc-ops` (ops in the single-thread allocation pass).
- Output: `--label`, `--out FILE`.

Each run uses a fresh store and writes one JSON line: ops/s, CPU ns/op (getrusage), allocations/op, and sampled p50/p99. Configs run in a seeded random order. Build with the `hotbench` profile: one codegen unit, fat LTO and line tables, so `/usr/bin/sample` shows source lines.

Logs for 3.5 are in `logs/m35/`:

- `env.log`, `build.log`, `test-{A,B,C}.log`
- `loom-p{2,3,4}.log` and `loom-p{2,3,4}.summary.txt`
- `mutants/` (B/C) and `mutants-a-partial-stopped/` (A, partial)
- `smoke/` (smoke hotbench runs) and `profile/` (`sample` output)
- `task45/`: tests, Loom and mutants after the memory-ownership and disk-admission changes, the before-fix reproduction (`before-fix.log`, `before-fix-test.rs`) and the before/after smoke bench (`smoke/`)

### Results (smoke, loaded laptop; not final)

- **Tests:** 90 std tests pass under each of A, B and C (74 before the memory and admission changes, plus `admission` 9 and `memory` 7; `logs/m35/task45/test-{A,B,C}.log`). Loom: 29/29 at bounds 2, 3 and 4 before the memory and admission changes (1.5 s, 12.6 s, 88 s), and 29/29 at bounds 2 and 3 after them (1.4 s, 12.0 s). The 5 B/C mutants were killed before the memory and admission changes, and the 7 new ones are killed (`logs/m35/task45/mutants/summary.txt`). A's 13 mutants were only partly re-run here (3 killed, then the run was stopped; `logs/m35/mutants-a-partial-stopped/`). All 13 were killed in M3.
- **Memory and admission:** a hot reply that outlived an overwrite was charged nowhere globally; a cancelled cold read released its global charge while its I/O still built the value; a `Busy` disk admission consumed file space; and a retrying command got a fresh `read_timeout` per round. Each was reproduced on the original code (`logs/m35/task45/before-fix.log`) and is fixed. The smoke cost on hot GET and SET is within ±2 %, inside the noise (`logs/m35/task45/smoke/summary.txt`).
- **Starvation:** with two threads reading one key, A blocks 60–61% of demotion attempts on that key and 93–96% on its stripe mate. B and C block none.
- **Hot GET (smoke, 1 thread, uniform, 128 B):** `plainstore` 26.5 Mops/s, `store-a` 9.8, `store-b` 14.8, `store-c` 15.9. The matrix script gives the real numbers on a quiet machine.

## Milestone 3.6: mixed architectures, a strict memory bound, failed operations

This crate started as a copy of `../tierpoc-m35/`, which is unchanged.

- **Mixed mode.** `Arch::Mixed` with `Config::mixed` (one of A, B or C for each of GET, SET, DEL, INCR, APPEND, MGET and MSET) runs every protocol on one store. `Store::run_as` runs a single command with a chosen protocol. Write-up: `../../MIXED-ARCHITECTURE-VALIDATION.md`.
- **Strict memory.** `Config::max_memory` puts resident values, a per-key metadata estimate, retained values, tier-read results and the I/O buffer bound under one cap, and writes are admitted against it (`Error::OutOfMemory`). Off by default. Write-up: `../../GLOBAL-MEMORY-BOUND-VALIDATION.md`.
- **Failed operations in histories.** The stress tests record a command that returned an error as a no-op that may or may not have happened (`kv::Kind::Failed`), instead of dropping it.
- **Bench configs.** `plainstore-acct` and `plainstore-entry` were added to the `stores` group, plus `only:calls`, `only:dispatch` and ladder rungs 13–14. `scripts/hotbench-matrix.sh` gained `PRESET=stores` and `PRESET=ablation`. Notes: `../../HOT-PATH-OVERHEAD-ANALYSIS.md` section 6.

```sh
export CARGO_BUILD_JOBS=2
# std tests under each architecture; M is the default mixed table
for a in A B C M; do TIERPOC_ARCH=$a nice -n 10 cargo test --offline; done
# the strict-memory measurement, longer (default 1 s per mode)
TIERPOC_STRICT_SECS=5 nice -n 10 cargo test --offline --test strict -- --nocapture --test-threads=1
# loom: 40 models (11 new mixed ones), same command as above
# new mutants (mixed, strict, failed RMW) -> logs/m36/mutants/summary.txt
./scripts/mutants-m36.sh
MUTANTS="mut_mixed_store_arch" ./scripts/mutants-m36.sh
# bench presets (quiet machine)
PRESET=stores ./scripts/hotbench-matrix.sh
PRESET=ablation ./scripts/hotbench-matrix.sh
```

Logs for 3.6 are in `logs/m36/`: `env.log`, `build.log`, `test-{A,B,C,M}.log`, `loom-p{2,3}.log`, `strict-5s-{A,C}.log`, `mutants/`, `smoke/` and `profile/`.

### Results (loaded laptop, load average 2.6–7)

- **Tests:** 100 std tests pass under each of A, B, C and M: lib 13, admission 9, commands 28, disk 20, memory 7, mixed 5, pins 4, stress 12 and strict 2. Loom passes 40/40 at bound 2 (2.2 s) and at bound 3 (19.5 s). Bound 4 was not run.
- **Mutants:** all 6 new ones are killed. `mut_mixed_a_no_pin`: 9 failures. `mut_mixed_store_arch`: 1 (Loom). `mut_failed_rmw_applies`: 6. `mut_admit_ignores_limit`: 4. `mut_strict_retain_counts_twice`: 4. `mut_strict_install_releases`: 3. The M3.5 mutants were not re-run here.
- **Mixed:** no counterexample was found. Two rules are needed, and each has a mutant that breaks it: pins are store-wide, and a command's protocol decides C's late pin. In a mixed store, A-style readers still block demotion of their stripe mates (100 % for a C-only mate in one run).
- **Strict memory** (5 s, 1 KiB values, 3 MiB cap): the settled count never passed the cap. The peak live heap from a counting allocator was 3.775 MiB (3.19 MiB in requested sizes). In non-strict mode the same workload peaked at 5.5–5.8 MiB. These are heap numbers, not RSS.

