# kivi-native

KiviDB's own key layout with a cold tier bolted on, to measure what layout E
(`../../COMPACT-ENTRY-RESEARCH.md` §5.6) costs and to reproduce the
milestone 3.6 counterexamples. Results: `../../KIVIDB-NATIVE-LAYOUT-RESULTS.md`,
`../../IDENTITY-AND-EXTENT-INVARIANTS.md`, `../../INTEGRATION-COUNTEREXAMPLES.md`.

Reproduced from KiviDB at `cb78c223`, with
its unsafe code where the layout needs it (`src/entry.rs`, `src/slab.rs`):

- 8-byte `Slot` (48-bit address, 4-bit size hint, 12-bit hash fragment, prefetch)
- 12-byte entry header, TTL room behind `HAS_TTL`, long keys, inline strings
- keyspace slab classes (exact arithmetic) and a thread-owned slab allocator
- `put` in place or new entry, `set_expires`/`persist`/`remove`, `EntryRef` holds and `holds`
- FNV-1a shard choice, 8 shards per core, parking_lot locks, hashbrown `HashTable`

Added: a `COLD` form, an 8-byte tier room behind `HAS_TIER` (extent id + value
length or promotion tick), refcounted immutable extents (memory or one file,
CRC32C, `(id, generation)` check), architecture C capture/revalidate with a
late pin, demotion and promotion, RENAME/COPY/GETDEL/GETSET/EXPIRE/PERSIST.

Not reproduced: `WHOLE` entries (values must fit inline, up to 4 KiB), the
table's incremental growth, slab regions/compaction/remote frees, access-word
policies, the near/far TTL split.

## Configurations

| name | build | what runs |
|---|---|---|
| `native-ram` | `--no-default-features` | KiviDB-equivalent: the tier terms in `key_at` and the COLD branch fold away |
| `native-tiered` hot | default (`tier`) | same commands, all values resident |
| `native-tiered` cold80 | default | 80 % of keys demoted: the cold-read path |

## Commands

Offline only. On a shared machine prefix `CARGO_BUILD_JOBS=2 nice -n 10`.

```sh
cargo test --offline                          # std tests, tier on
cargo test --offline --no-default-features    # native-ram unit + hot tests
RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
  cargo test --offline --release --test loom -- --nocapture --test-threads 1
scripts/mutants.sh                            # each mut_* feature must fail a test

cargo build --offline --profile nativebench --target-dir target/tiered
B=target/tiered/nativebench/kivi-bench
$B sizes --keys 100000 --value-size 128 --dataset cold80 --ttl 1   # bytes per key
$B bench --dataset hot --op mix --threads 4 --value-size 1024 --dist zipf \
  --keys 100000 --warmup 0.5 --duration 2
$B summarize logs/quiet/<stamp>/runs.jsonl

scripts/native-matrix.sh                      # the quiet run: 5 reps, about 12 min
```

`native-matrix.sh` builds both configurations, warns on load > 1 or battery,
writes `sizes.jsonl`, `runs.jsonl`, `summary.txt` and `env.txt` under
`logs/quiet/<stamp>/`, and refuses settings estimated over 30 minutes.

## Layout of the code

- `src/entry.rs` header, rooms, `Entry`, `EntryRef`, `Taken`, `Slot`
- `src/slab.rs` size classes and allocator
- `src/shard.rs` one shard's table (`put`, `set_expires`, `persist`, `remove`, `swap`)
- `src/tier.rs` extent table, records, file/memory backing, fault injection
- `src/lib.rs` `Store`: commands, capture, RMW, demotion, promotion, pins
- `tests/commands.rs` command correctness hot and cold, file tier, a threaded stress test
- `tests/counterexamples.rs` deterministic interleavings for (a) RENAME and COPY, (b) write-first GETDEL and GETSET, (c) TTL changes and bounded RMW
- `tests/loom.rs` Loom models (`cfg(loom)`)
