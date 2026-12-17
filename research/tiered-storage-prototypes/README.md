# Tiered storage research: prototypes and benchmark scripts

Standalone Rust prototypes and benchmark scripts from an independent study of tiered storage for KiviDB, done in December 2026. They are here so the KiviDB team can build them, run their correctness tests and repeat the benchmarks on a Linux machine with NVMe.

Nothing in this directory is part of KiviDB. Each crate is its own Cargo project: none is a workspace member or a dependency of KiviDB, so KiviDB's build, tests, CI and Docker image don't see them.

## Research status: Not a Contribution

**This directory is marked "Not a Contribution" under the KiviDB Contributor License Agreement ([`CLA.md`](../../CLA.md)).** It is shared on this branch only for evaluation and benchmarking. It is not submitted for inclusion in KiviDB, and the branch is not meant to be merged. It stays under the licenses given in [`NOTICE`](NOTICE): AGPL-3.0-only for code, and CC BY 4.0 for documentation and recorded results.

What has and hasn't been checked:

- **Checked by automated runs (2026-12-17):** the builds and tests pass on macOS and on Linux arm64, and every benchmark script completed a smoke run with tiny parameters on Linux arm64 (see "Verification"). Nobody has repeated these runs independently.
- **Not verified:** performance on Linux NVMe, `O_DIRECT` behaviour, and anything on x86-64. No benchmark has been run on Linux at its real parameters.
- **No direct I/O on Linux.** `tierpoc-iso --nocache` sets macOS's `F_NOCACHE` and does nothing on Linux, and no prototype opens files with `O_DIRECT`. On Linux, every read and write goes through the page cache.

## What the prototypes are

They model the **scratch-storage tier** the research recommended: cold string values in segment files, no durable data on the tier, no `fsync`, and segment files discarded on restart. That design has been superseded by the durable disk tier proposed in PR #1225 (disk module) and PR #1214 (engine side).

**The prototypes do not implement the durable design, proposal A or proposal B.** They have no `fsync`, no durable metadata, no crash recovery, no `O_DIRECT` and no io_uring, so on Linux every read and write goes through the page cache. They can measure hot-path cost, RAM per cold key, entry layouts, memory bounds and hot/cold isolation with parked reads. They cannot measure the A and B contracts.

| Path | What it is |
| --- | --- |
| `prototype/tierpoc-m36/` | The final generic tiered store: architectures A, B and C and mixed A/C, a strict memory bound, randomized tests, Loom models, mutants, and the `tierpoc-hotbench` hot-path benchmark |
| `prototype/iso-exp/` | A copy of `tierpoc-m36` with parked cold reads, and the `tierpoc-iso` hot/cold isolation harness |
| `prototype/kivi-native/` | KiviDB's entry layout, copied from KiviDB at `cb78c223`, with a COLD form; the `kivi-bench` size and hot-path benchmark |
| `prototype/layout-exp/` | Size and speed of compact entry layouts (`layout-bench`) |
| `prototype/quiet-session/` | `run.sh`, which runs every benchmark in one session, and `session.log`, the recorded session |

The crates' own `README.md` and `DESIGN-NOTES.md` describe the full research crates. Some scripts, logs and documents they mention are not in this directory (see "Not included").

## Requirements

- Linux or macOS, 64-bit. On Linux only arm64, in a container, has been tested (see "Verification"); x86-64 has not.
- Rust stable. In a KiviDB checkout, KiviDB's `rust-toolchain.toml` (channel `stable`, with rustfmt and clippy) also applies here. The recorded results were built with `rustc 1.99.0-nightly (be8e82435 2026-07-11)`; no crate needs nightly.
- `python3`, `perl` (core `List::Util`), and the usual `awk`, `sed`, `sort`, `paste`, `df` and `uptime`.
- Network access once, for `cargo fetch`. Everything else builds with `--offline`.
- About 2 GB of free space for build output.

For benchmarks:

- A dedicated, otherwise idle Linux machine with a local NVMe device.
- A separate scratch filesystem on that device (ext4 or XFS), mounted for example at `/mnt/tier`, with at least 12 GB free; the isolation step refuses to start with less. Never point a benchmark at the root filesystem or at a disk that holds data you need.
- `fio`, `nvme-cli`, `sysstat` and `util-linux`, to record the environment.

Every command below runs from this directory.

## Build and test

Download the dependencies once:

```sh
for d in prototype/tierpoc-m36 prototype/iso-exp prototype/kivi-native prototype/layout-exp; do (cd "$d" && cargo fetch); done
```

Tests and Loom models:

```sh
(cd prototype/tierpoc-m36 && for a in A B C M; do TIERPOC_ARCH=$a cargo test --offline || exit 1; done)
(cd prototype/tierpoc-m36 && for b in 2 3 4; do RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom LOOM_MAX_PREEMPTIONS=$b cargo test --offline --release --test loom -- --test-threads=4 || exit 1; done)
(cd prototype/kivi-native && cargo test --offline && cargo test --offline --no-default-features)
(cd prototype/kivi-native && for b in 2 3 4; do RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom LOOM_MAX_PREEMPTIONS=$b cargo test --offline --release --test loom -- --test-threads 1 || exit 1; done)
(cd prototype/layout-exp && cargo test --offline)
(cd prototype/iso-exp && cargo test --offline)
```

Expected counts:

| Command | Passing tests |
| --- | --- |
| `tierpoc-m36`, `TIERPOC_ARCH` = A, B, C, M | 100 for each architecture |
| `tierpoc-m36` Loom, bounds 2, 3, 4 | 40 at each bound |
| `kivi-native` with the tier, then `--no-default-features` | 40, then 5 |
| `kivi-native` Loom, bounds 2, 3, 4 | 9 at each bound |
| `layout-exp` | 3 |
| `iso-exp` | 107 |

The recorded runs are in `prototype/tierpoc-m36/logs/final/`, `prototype/kivi-native/logs/final/` and `prototype/iso-exp/logs/test.log`.

Memory sizes are allocator byte counts and don't depend on machine load. This prints one row to compare with the matching row of `prototype/kivi-native/logs/quiet/20261216-090847/sizes.jsonl`:

```sh
(cd prototype/kivi-native && cargo build --offline --profile nativebench --target-dir target/tiered \
  && target/tiered/nativebench/kivi-bench sizes --keys 100000 --value-size 128 --dataset cold80 --ttl 0)
```

On macOS the row matches exactly. On Linux, `requested_per_key` matches, but `usable_per_key` and the fields derived from it come out about 1.2 B per key lower (242.7 against 243.9 on Linux arm64), because they use the C allocator's usable size: `malloc_size` on macOS, `malloc_usable_size` with glibc. The shard count, which follows the number of CPU cores, moves the numbers by about 0.1 B per key.

### Mutation testing

Each mutant is a Cargo feature that plants one bug, and at least one test must fail for it. A full run takes hours:

```sh
(cd prototype/tierpoc-m36 && LOGDIR=logs/new-mutants-a ./scripts/mutants.sh)
(cd prototype/tierpoc-m36 && OVERWRITE_LOGS=1 ./scripts/mutants-m35.sh && OVERWRITE_LOGS=1 ./scripts/mutants-task45.sh && OVERWRITE_LOGS=1 ./scripts/mutants-m36.sh)
(cd prototype/kivi-native && scripts/mutants.sh)
```

No run overwrites a recorded result. `kivi-native`'s script writes each run to a new `logs/mutants-<stamp>/` directory. The `tierpoc-m36` scripts write to directories that aren't committed here, but in the full research repository they rewrite recorded logs, so they refuse to run unless `OVERWRITE_LOGS=1` is set (or, for `mutants.sh`, `LOGDIR` names a new directory). The `tierpoc-m36` scripts accept `MUTANTS="<feature> ..."` to run a subset. The recorded summaries are in `prototype/tierpoc-m36/logs/final/mutant-summaries/` (31 of 31 killed) and `prototype/kivi-native/logs/mutants/summary.txt` (6 of 6).

## Benchmarks on Linux NVMe

These benchmarks have not been run on Linux NVMe. On Linux they have only been smoke-tested, with tiny parameters in a container (see "Verification"); that shows the scripts work there, not what they measure.

1. **Record the environment** before each session:

   ```sh
   uname -a; lscpu; free -g; cat /proc/cmdline
   nvme list; cat /sys/block/nvme0n1/queue/{scheduler,write_cache,logical_block_size}
   findmnt -no SOURCE,FSTYPE,OPTIONS /mnt/tier
   ```

   The scripts also write an `env.txt` next to their results, but on Linux it doesn't include the CPU model, and the isolation step's doesn't include the core count either.

2. **Run the whole session.** It took about 4 hours on the original laptop. Before each step it waits up to 10 minutes for a 1-minute load average below 1.5, then runs anyway with a `NOT CALM` line. It logs each step's start and end, load and power source. The isolation step needs an existing scratch directory, given as an absolute path; it writes about 2 GiB of segments per process there and deletes them at the end.

   ```sh
   mkdir -p /mnt/tier/iso
   DATA_DIR=/mnt/tier/iso prototype/quiet-session/run.sh 2>&1 | tee quiet-session.log
   ```

   Or run the steps one at a time, in the same order:

   ```sh
   (cd prototype/kivi-native && REPS=5 scripts/native-matrix.sh)
   (cd prototype/tierpoc-m36 && PRESET=stores THREADS=1,4,8 SIZES=128,1024 MIXES=100,90 REPS=5 scripts/hotbench-matrix.sh)
   (cd prototype/iso-exp && DATA_DIR=/mnt/tier/iso scripts/iso-quiet.sh)
   (cd prototype/layout-exp && REPS=5 scripts/layout-matrix.sh)
   (cd prototype/tierpoc-m36 && PRESET=ablation THREADS=1,4 SIZES=128 DISTS=uniform MIXES=100 REPS=5 scripts/hotbench-matrix.sh)
   (cd prototype/tierpoc-m36 && for a in A C; do TIERPOC_ARCH=$a TIERPOC_STRICT_SECS=5 cargo test --offline --release --test strict -- --nocapture --test-threads=1; done)
   ```

3. **Keep each run's output directory** with its `env.txt`. New results never overwrite the recorded ones:

   | Step | New results | Recorded result (macOS laptop) |
   | --- | --- | --- |
   | native | `prototype/kivi-native/logs/quiet/<stamp>/` | `prototype/kivi-native/logs/quiet/20261216-090847/` |
   | stores | `prototype/tierpoc-m36/logs/hotbench/<stamp>-stores/` | `prototype/tierpoc-m36/logs/hotbench/20261216-092749-stores/` |
   | iso | `prototype/iso-exp/logs/quiet/<stamp>/` | `prototype/iso-exp/logs/quiet/20261216-102223/` |
   | layout | `prototype/layout-exp/logs/quiet/<stamp>/` | `prototype/layout-exp/logs/quiet/20261216-111350/` |
   | ablation | `prototype/tierpoc-m36/logs/hotbench/<stamp>-ablation/` | `prototype/tierpoc-m36/logs/hotbench/20261216-123234-ablation/` |
   | strict | `prototype/tierpoc-m36/logs/quiet/strict-<stamp>/` (from `run.sh`; run by hand it prints to the terminal) | `prototype/tierpoc-m36/logs/quiet/strict-release-{A,C}.log` |

Before comparing with the recorded results:

- They come from an Apple M3 Pro laptop (12 cores, 18 GB, macOS 26.5, APFS SSD), not Linux or NVMe. Six of the seven steps started `NOT CALM` (load 1.7 to 4.3; see `prototype/quiet-session/session.log`), so compare ratios between configurations rather than absolute numbers. Configurations run in a random order within each matrix.
- `--nocache` does not give direct I/O on Linux. `tierpoc-iso --nocache` only sets macOS's `F_NOCACHE`, and on Linux it does nothing. Both halves of the isolation run therefore read through the page cache. Cold reads reach the device only when the data set is larger than free RAM. An `O_DIRECT` port has not been written.
- The stores step's `summary.txt` shows NaN in its "vs plain" column, because that preset has no `ladder:0` configuration. Compute those ratios from `runs.jsonl`.
- The strict test ignores `TIERPOC_ARCH`, so its two runs are two runs of the same test.

## Verification

Automated checks run on 2026-12-17 (see "Research provenance"), in a copy of the KiviDB tree with this directory added as `research/tiered-storage-prototypes/`: `master` at `49bc2343`, except the final `kivi-native` mutant run, which used `213de5f5`, this branch's base. They show that the commands run and the tests pass. They are not performance measurements, and nobody has repeated them independently:

| Check | macOS 26.5, arm64, rustc 1.97.1 (stable, from KiviDB's `rust-toolchain.toml`) | Linux arm64 (Debian container in Docker Desktop's VM, 12 CPUs), rustc 1.100.0 |
| --- | --- | --- |
| "Build and test" blocks above, as written | 702 passed, 0 failed | 702 passed, 0 failed |
| `cargo build --offline --all-targets` in each crate | builds | builds |
| Memory sizes row | identical to the recorded row | `requested_per_key` identical; `usable_per_key` 242.7 against 243.9 |
| The five benchmark scripts (native, stores, iso, layout, ablation) with tiny parameters, and the strict step's line from `run.sh` | not run | all finished and wrote their output directories; the isolation step left its scratch directory empty |
| `run.sh` refuses without an absolute `DATA_DIR`; its load and power helpers; the slab step is skipped | not run | as intended |
| `tierpoc-m36` mutant scripts refuse without `OVERWRITE_LOGS` or `LOGDIR` | not run | all 4 refused |
| One mutant through each `tierpoc-m36` mutant script; every `kivi-native` mutant | not run | each mutant killed; `kivi-native` 6 of 6, written to a new `logs/mutants-<stamp>/` |

The Linux runs changed no committed file. Not run anywhere: any benchmark at its real parameters, the full session, the full `tierpoc-m36` mutant suites, x86-64, and NVMe.

## Not included

These are in the full research repository, which has not been published yet:

- `slab-exp`: KiviDB's slab allocator and compaction under demotion. It reads memory through macOS-only calls and does not build on Linux, so `run.sh` skips its step.
- `tierpoc`, `tierpoc-m3` and `tierpoc-m35`: the frozen earlier milestones that `tierpoc-m36` was copied from.
- The standalone Loom model of the concurrency counterexamples, the promotion-policy simulator, and the Docker experiments.
- The research documents. The ones that interpret the recorded results here are `KIVIDB-NATIVE-LAYOUT-RESULTS.md`, `HOT-PATH-OVERHEAD-ANALYSIS.md`, `HOT-COLD-ISOLATION.md`, `ENTRY-LAYOUT-BENCHMARKS.md`, `GLOBAL-MEMORY-BOUND-VALIDATION.md` and `FINAL-REGRESSION-RESULTS.md`. Paths like `../../HOT-COLD-ISOLATION.md` in the crates' READMEs and code comments refer to them.
- The other logs of these crates: earlier milestones, smoke runs and the per-mutant logs.

Changes from the research copies: `prototype/quiet-session/run.sh` skips the `slab` step when `prototype/slab-exp` is missing, and writes the strict step's logs to a new `logs/quiet/strict-<stamp>/` directory instead of over the recorded ones. `prototype/kivi-native/scripts/mutants.sh` writes each run to a new `logs/mutants-<stamp>/` directory instead of rewriting `logs/mutants/`, and so no longer needs `OVERWRITE_LOGS`. Comments, two package descriptions and the crate READMEs were also edited, to describe test groups instead of naming internal research tasks and to correct two paths to the KiviDB source (`prototype/kivi-native/NOTICE` records the one in `src/entry.rs`). No code, test or recorded result changed. Every other file is unchanged, apart from this README, `NOTICE` and `.gitignore`, which were written for this directory. The `.gitignore` re-includes `*.log` and `*.txt` files, which KiviDB's root `.gitignore` would otherwise hide.

## Research provenance

- Recorded results are from the original runs on December 15–16, 2026. Local paths and hardware identifiers have been sanitized without changing measured values.
- Timestamps retain their original time zones.
- AI-assisted research and automated verification runs are included. The original `kivi-native` mutant summary was not independently reproduced during the research.
- Linux NVMe performance and direct I/O behaviour remain unverified.

## License

- **Code** (Rust sources, Cargo files, and the shell, Python and Perl scripts): AGPL-3.0-only, the same license as KiviDB. Full text in [`LICENSE`](LICENSE).
- **Documentation** (this README, and the crates' `README.md` and `DESIGN-NOTES.md`): CC BY 4.0. Full text in [`LICENSE-CC-BY-4.0`](LICENSE-CC-BY-4.0).
- **Recorded results and logs:** CC BY 4.0, to the extent the author holds rights in them. Output of third-party programs in them is not relicensed.
- **KiviDB code:** `prototype/kivi-native` contains code adapted from KiviDB at `cb78c223`, Copyright (c) 2026 KIVIDB PRIVATE LIMITED, AGPL-3.0-only. Its `NOTICE` lists the adapted files, their changes and dates, and KiviDB's own notice.

See [`NOTICE`](NOTICE) for details.
