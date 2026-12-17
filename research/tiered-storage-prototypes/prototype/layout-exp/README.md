# layout-exp

Map-entry layouts for the tiered store, side by side. Milestone 3.5
follow-up. Analysis: `../../COMPACT-ENTRY-RESEARCH.md`; numbers:
`../../ENTRY-LAYOUT-BENCHMARKS.md`.

Every layout runs behind the same `Store`: 64 shards, `std::sync::RwLock`,
tierpoc's FxHash (`src/hash.rs` is a copy), `Box<[u8]>` keys, `Arc<[u8]>`
values, the system allocator. Each implements GET, SET, DEL, demotion
(D1 snapshot, D2 record write, D4 install), promotion with or without a
clean copy, and the cold-read capture of architecture C. The tier is an
in-memory stand-in with refcounted extent ids (`src/tier.rs`).

| name | map value | version |
|---|---|---|
| `plain` | `Arc<[u8]>` (PlainStore; no tiering) | none |
| `a` | tierpoc-m35 `shard::Entry`, field for field | eager, every entry |
| `a-min` | A without `id` and `entry_pins`, u32 promotion tick | eager, every entry |
| `b-slab` | `enum { Hot(Arc), Meta(u32) }` + per-shard `Vec<Meta>` | lazy, in `Meta` |
| `b-map` | hot map `Arc` + side map `key -> Side` | lazy, in `Side` |
| `c-enum` | `enum { Hot, Promoted{..}, Cold{..} }` inline | lazy, inline |
| `d-box` | `enum { Hot(Arc), Tiered(Box<Meta>) }` | lazy, in the box |
| `d-split` | `(Option<Arc>, Option<Box<Side>>)` | lazy, in the box |

"Lazy": a value gets its version the first time it is demoted (from the
shard counter, which only grows) and keeps it until it is overwritten or
deleted. D4 checks the snapshot by `Arc` identity, which the demoter's own
clone keeps unique.

## Commands

All cargo commands are offline. On a shared machine add
`CARGO_BUILD_JOBS=2 nice -n 10`.

```sh
cargo test --offline                                   # correctness, all layouts
cargo build --offline --profile layoutbench
B=target/layoutbench/layout-bench
$B types                                               # size_of / align_of
$B sizes --keys 100000,1000000 --value-size 128,1024   # allocated bytes per key (deterministic)
$B bench --layouts all --threads 1,4 --value-size 128,1024 --dist uniform,zipf \
   --op get,set --dataset hot,cold80,clean --warmup 0.5 --duration 2 --reps 5 --out runs.jsonl
$B summarize runs.jsonl
```

The quiet-machine matrix (at least 5 reps, random order every rep, warm-up,
JSON lines, environment, summary):

```sh
scripts/layout-matrix.sh                   # writes logs/quiet/<stamp>/
REPS=7 DURATION=3 scripts/layout-matrix.sh
```

Environment overrides: `REPS WARMUP DURATION KEYS LAYOUTS THREADS SIZES DISTS
OPS DATASETS SEED SIZE_KEYS`. The default matrix is 40 cells x 8 layouts x 5
reps = 1600 runs: about 70 min of timed runs with the default 0.5 s warm-up
and 2 s runs, plus a prefill per run (expect 80-90 min in all).

Datasets: `hot` (every key hot), `cold80` (4 keys in 5 demoted; operations go
to the hot fifth), `clean` (every key demoted then promoted with a clean
copy; GET only), `cold100` (size report only).

## What `sizes` measures

`usable` is what the allocator set aside (`malloc_size` on macOS,
`malloc_usable_size` on Linux), `requested` what was asked for. The tier is
excluded (it stands in for disk). `per_key_usable_minus_values` removes the
hot values' own blocks, leaving keys, tables and metadata.
`table_bytes_est` is computed from `HashMap::capacity()` and hashbrown's
layout; after removals (only `b-map` removes keys from its hot map here)
`capacity()` drops while the table does not, so that estimate is low there.
The measured totals are the ground truth.

Smoke logs from a loaded laptop are in `logs/smoke/`. They are not results.
