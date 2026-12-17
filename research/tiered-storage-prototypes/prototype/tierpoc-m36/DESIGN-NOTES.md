# tierpoc design notes (milestones 1–3.5)

What the code does and why, where it departs from `MINIMAL-POC-DESIGN.md`, and the five design problems it had to settle. File references are to `src/`.

## Layout

| File | Contents |
|---|---|
| `lib.rs` | `Store`, `Config`, `Mode`, `PinKind`, `Promote`, `Error`, public commands, `leaks()` |
| `command.rs` | `run_command` protocol: rounds, pre-check, fetch, install, handlers, fallback (architecture A) |
| `cold.rs` | cold-aware handlers, architectures B and C (`../../COLD-AWARE-HANDLER-DESIGN.md`) |
| `ablation.rs` | benchmark-only ablation ladder (`../../HOT-PATH-OVERHEAD-ANALYSIS.md`) |
| `bin/hotbench.rs` | `tierpoc-hotbench`, the hot-path ablation bench |
| `shard.rs` | `ShardMap` (map + version counter), `Entry`, `Val::{Hot, Cold}`, sorted lock sets |
| `pin.rs` | striped residency-pin table and its RAII guard |
| `tier.rs` | `Tier` trait, extent table with refcounts and id reuse, in-memory backend `MemTier` (used by Loom) |
| `disk.rs` | disk backend: segment files, allocator, capacity bound, publication after the write completes |
| `record.rs` | record format and CRC32C (`../../DISK-RECORD-FORMAT.md`) |
| `io.rs` | bounded I/O thread pool: all-or-nothing admission, completion-owned resources (`../../IO-OWNERSHIP-AND-BOUNDS.md`) |
| `file.rs` | positional `read_full`/`write_full` (short transfers, EINTR) and the seeded `FaultyFile` |
| `plain.rs` | `PlainStore`, the RAM-only baseline with none of the tiering machinery |
| `bin/diskbench.rs` | `tierpoc-diskbench`, the physical-I/O experiment |
| `demoter.rs` | one demotion step (D1 / D2 / D4) |
| `reply.rs` | `Client` reply budget, `Reply` that holds its charge until written or dropped |
| `checker.rs` | per-key linearizability checker (Wing & Gong / Lowe) |
| `sync.rs` | std or loom primitives (`--cfg loom`) |

Modes: `RamNoPin` (no pins, no demoter), `Ram` (pins and pre-check run, no demoter), `Tiered` (demoter allowed). All three run the same `run_command`, so `Ram` vs `RamNoPin` prices the pin alone. `plain::PlainStore` is a separate, minimal code path (one lookup, no entry header, no versions, no reply accounting) and prices everything else (`../../BASELINE-CORRECTIONS.md`).

The cold tier is `Box<dyn Tier>`: `MemTier` or `DiskTier`, picked by `Config::tier`. The command protocol and the demoter are the same for both.

## Residency pins (`pin.rs`)

A fixed array of `pin_stripes` (default 4096) `AtomicU32` counters, each on its own 128-byte line, indexed by the low bits of a 64-bit key hash (the shard index uses the high bits). Pin = `fetch_add`, unpin = `fetch_sub`, demoter check = `load != 0` under the shard write lock.

Why counters and not a per-stripe map of full keys or hashes:

- A shared stripe can only cause a false positive: the demoter skips a key that some other key's command pinned. That delays a demotion and nothing else. A false negative can't happen, because one key always maps to one stripe. Storing keys would buy precision the protocol doesn't need, at the price of a lock or CAS loop per pin on the hot path.
- With 4096 stripes and a few thousand commands in flight, a demotion candidate is falsely blocked with probability about (pins in flight) / 4096, and only for the length of one command. The demoter retries later. `demote_pinned` counts these.
- Counters never block, so pinning several keys in any order can't deadlock. Duplicate stripes in one command just count twice.

Ordering: Relaxed. A command pins before its pre-check takes the shard lock. If the demoter's D4 runs after that pre-check, the lock's release/acquire orders the pin before D4's load. If D4 runs before it, the pre-check sees the key cold. The Loom tests run with Relaxed.

The pin covers the window from the pre-check to the end of the handler, inside one synchronous `run_command` round. It is not held across the fetch, except in the fallback (below).

`PinKind::Entry` is the original proposal, kept as the wrong baseline. The pre-check counts a pin on the entry it saw; a write to a pinned entry gives the key a new, unpinned entry (as KiviDB does for held entries); the demoter installs when the current entry has no pin. Loom and real threads both show the handler then finds the key cold.

**Where a cold-aware handler would plug in.** `Store::value_of` (`command.rs`) is the single place where a handler meets a cold value with no fetched bytes. Today it returns `Error::ColdInHandler` (I5). A cold-aware design would return "need fetch" there and let `run_command` start another round; then `key_pins` could become a no-op. That is the fallback plan if the pin cost (C7) turns out too high.

## Problem 2: logical versions

Each `ShardMap` has a `next: u64` counter, incremented only under that shard's write lock. Every write (SET, DEL+re-create, INCR, APPEND, MSET) stamps the key with a fresh value from it. Demotion and promotion don't change the version: the version names the logical value, not where it is stored.

When the key is absent nothing is stored for it. No tombstone is needed, because the counter belongs to the shard, not the key.

Claim: for a key k, the versions k ever gets are strictly increasing, across DEL and re-create, so no `(k, ver)` pair repeats.

Proof: k always maps to the same shard S (the shard index is a function of the key's hash, and the shard count is fixed). Every version given to k comes from `S.next_ver()`, called under S's write lock, so these calls are totally ordered and each returns a value larger than every earlier one. DEL removes the entry but never touches `S.next`, and `S` lives as long as the store. 2^64 writes per shard are not reachable.

Consequence: when the demoter's D4, a promotion install or a direct reply checks "the key's version is still v", success means no write to k happened since v was read. A value can't come back as a different value with the same version. Matching on the version alone (not the extent id) is therefore enough. Both demotion and installs check it.

Mutant `mut_version_reset` keeps the version in the entry and restarts it at 1 when the key is re-created. Loom `key_pin_protects_incr_from_cold_across_del_set` catches the ABA it causes: the INCR's install succeeds over a re-created key.

## Problem 1: extent lifetime

`segment.rs` keeps a refcount per extent and frees (and reuses) a slot only at zero. Who owns a ref:

| Ref | Taken | Dropped | Lock held |
|---|---|---|---|
| Demoter's | `write()` in D2 (refs = 1) | moved to the index at D4 success; `release` at D4 failure | none for the write; shard write lock at D4 |
| Index's, as `Cold(ext)` | the demoter's ref, moved at D4 | SET/INCR/APPEND/MSET overwrite, DEL (`ShardMap::write` / `remove`), promotion without clean copy | shard write lock |
| Index's, as clean copy (`Hot { clean: Some(ext) }`) | the `Cold` ref, moved by a promotion with `keep_clean_copy` (no refcount change) | any write to the key; moved back to `Cold(ext)` by a demotion that reuses it (no new write) | shard write lock |
| Reader's (pre-check, fallback) | `add_ref` while the pre-check holds the shard read lock and sees `Cold(ext)` | `release` right after the read, with no shard lock | shard read lock for the add, none for the release |
| A disk read operation's own (`OpRef`) | `DiskTier::read`, from the reader's ref being live | by the I/O thread when the operation completes, even if the command stopped waiting | none |

Why the reader's add is safe: under the shard read lock no writer can run, so the index's own ref is still there and `refs ≥ 1` when the reader adds its own. After that, the extent outlives the read even if a DEL or SET drops the index's ref meanwhile. The read checks the key hash and version stored with the record (I2). A reused slot shows up as `Error::Corrupt`, never as wrong data.

Lock order: shard lock, then the segment mutex, never the other way round.

`leaks()` checks this at quiescence: each live extent's refs must equal the number of index entries naming it, and no key pins may be held. Every Loom and stress test calls it.

Mutants: `mut_free_on_del` (DEL frees the extent outright) and `mut_precheck_no_ref` (the reader takes no ref) are both caught as I2 or leak failures.

## Problem 3: MGET / MSET atomicity

- The pre-check pins all keys. Counters can't deadlock, so the order doesn't matter.
- The handler takes the shard locks of all named shards, deduplicated, in **ascending shard index** (`Guards` in `shard.rs`): read locks for MGET, write locks for MSET. Single-key commands take one lock. A thread holds at most one ascending chain at a time, so there is no cycle.
- MGET with cold keys fetches every cold key (no locks), then promotes the ones the policy promotes, then runs the handler once under all its read locks. There a key is hot, absent, or cold with the version that was fetched. Anything else (it changed and was demoted again) means another round.

What is guaranteed (tested):

- **MSET is all-or-nothing for every reader.** Each key is written under its shard's write lock, and all of them are held together, so any GET or MGET that locks one of those shards sees all of the MSET or none of it. MGET reads every key under one set of read locks, so it sees one moment: Loom `mget_sees_one_moment` (with a demotion racing the MGET), stress `mget_never_sees_half_an_mset` (6,000 MSETs vs 6,000 MGETs per promotion policy, demoter running).
- Duplicate keys in MSET: the last pair wins, as in Redis.
- No deadlock between MSETs naming the same keys in opposite orders: Loom `mset_in_opposite_orders_does_not_deadlock` (Loom detects deadlocks) and a real-thread test with a 20 s watchdog. Mutant `mut_lock_order` locks in argument order, and both tests catch it.

Not guaranteed or not modelled: MULTI/EXEC, cross-command isolation, and the cost of holding many shard locks for a large MGET.

## Problem 4: the fallback

After `max_rounds` rounds (default 3), `fallback` in `command.rs`:

1. pins every key and **keeps the pins until the handler is done**,
2. runs the pre-check, which takes reader refs on cold extents,
3. reads them with no shard lock held,
4. runs the handler once with the fetched bytes, under the normal shard locks.

While the key is pinned the demoter can't make it cold. Writers can still run, but a write only makes the key hot or absent. So at step 4 a cold key has exactly the version read at step 2, and the handler always has its bytes. The fallback can't loop and never holds a shard lock across I/O.

Holding a pin across I/O delays demotion of that key, and of keys sharing its stripe, for the duration of the read. That is the only cost. The normal rounds don't hold pins across the fetch, because in the async design that is an await. A dropped future would release the pin through RAII anyway, so this is a choice about not blocking demotion for long, not about leaks.

Loom `fallback_keeps_the_pin_across_the_read` (INCR with `max_rounds = 1` against SET and a demoter) and stress `linearizable_when_every_command_falls_back` cover it. With a promotion floor the fallback isn't reached in the Loom starvation test; without one it is (`rounds_are_bounded_without_floor`).

## Problem 5: returned-buffer accounting

M3 adds a store-wide budget and moves the cold part of the charge before the read; see `../../IO-OWNERSHIP-AND-BOUNDS.md` section 6. The text below is the M2 per-client part, which is unchanged.

`Client` has a byte limit and a `used` counter. A command's reply value (`Bytes` handles, which may be the only thing keeping a just-overwritten or just-read cold value alive) is charged after the handler, and the charge lives inside the returned `Reply<'c>`. It is released when the reply is written (`write_to`) or dropped (client gone). It isn't released when the command returns or, in the async design, when the task is unparked. A reply that would exceed the limit returns `Error::ReplyLimit` and charges nothing. This is the `client-output-buffer-limit` analogue for the `P_max · max_tier_value` term of `MEMORY-BOUNDS.md` 7.1.

The budget is per client, so the hot path pays one uncontended atomic RMW pair. A global cap across clients isn't modelled.

Tests: `reply_bytes_are_charged_until_written_or_dropped`, `reply_outlives_the_value_it_returned`, and the Loom cancellation test (budget back to 0). Mutant `mut_reply_leak` is caught.

## Command protocol as implemented

Each round:

1. Pin all keys (`Mode::RamNoPin`: no-op).
2. Pre-check each key under its shard read lock. Blind commands (SET, DEL, MSET) skip it.
3. If no key is cold, run the handler, unpin, and return.
4. Otherwise unpin, then fetch every cold key with no lock or pin held (reader refs only). A cancelled client stops here.
5. Install the keys the policy promotes (INCR and APPEND always promote): under the write lock, only if the key is still cold with the fetched version.
6. RMW: next round. The unchanged handler then runs pinned, as in KiviDB's re-dispatch. Reads: run the handler with the fetched bytes (direct reply). If it finds a cold value of another version, next round.

Promotion policies: `Never` (direct reply), `Always`, and `OnSecondMiss`, which uses a per-entry ghost bit set by the first cold miss and cleared by demotion. That simplifies the simulator's "missed within the last `cap` misses" window. `keep_clean_copy` keeps the extent after promotion, so re-demoting an unmodified value needs no write (`demoted_clean`). `promote_floor` is counted in demoter ticks.

## Milestone 3 in one page

- **Records and segments** (`../../DISK-RECORD-FORMAT.md`): records `magic | format | flags | klen | vlen | version | key | value | crc32c`, packed with no alignment, in append-only segment files. A read checks lengths, CRC, the full key and the version. Segments are never deleted or reused while the store lives (no GC), capped at `max_disk / segment_size`; over the cap demotion fails with `DiskFull` and the value stays hot.
- **Publication:** the extent exists only after the I/O thread reports the whole record written (and, in verify mode, read back equal). D4 then installs it only if the version is unchanged and no pin is held; otherwise its bytes are garbage. A failed write leaves the RAM value untouched.
- **I/O pool** (`../../IO-OWNERSHIP-AND-BOUNDS.md`): fixed threads; ops, bytes and buffers admitted all-or-nothing and never waited for (`Busy` instead); everything an operation owns is released by the I/O thread at completion. A cancelled or timed-out wait abandons only the result; the operation is then counted as orphaned until it completes. A disk write takes its admission before its file offset, so `Busy` never uses disk space (`../../DISK-ADMISSION-AND-TIMEOUTS.md`).
- **Reply budget:** cold bytes are reserved per client and globally before the read; a refusal happens before any read or write, so INCR/APPEND are never half-done. The global charge follows the bytes read: to the I/O operation if the command stops waiting, into the reply, or away when installed. Hot values that leave the index while a reply holds them are charged as retained (`../../MEMORY-OWNERSHIP-CORRECTIONS.md`).
- **Fallback pins** are held for at most `read_timeout` plus the handler (`Error::Timeout` after that). `read_timeout` is one deadline per command, shared by its keys, rounds and fallback.
- **Not built:** parking, coalescing, budget-driven demotion, GC, durability, io_uring.

## Departures from MINIMAL-POC-DESIGN.md

- The per-worker slot pin variant is not built. Only the striped table (the proposal) and the wrong entry-pin baseline are.
- Fetches are synchronous: the command's thread waits for the I/O thread's completion, with an optional timeout. No parking or coalescing yet (step 4). The in-memory tier is one mutex, as section 4 allows for the Loom stage.
- No `O_DIRECT`/`F_NOCACHE` and no `fallocate`: the disk tier uses plain buffered `pread`/`pwrite`, so reads may be served from the page cache.
- Values are `Arc<[u8]>`, and the map is `std::collections::HashMap<Box<[u8]>, Entry>` behind a std `RwLock`. Entry size is not representative of KiviDB.
- No budget-driven demoter yet (step 5): `demote(key)` is one D1/D2/D4 step on a named key.
- The pre-check takes its own shard read lock, separate from the handler's, to mirror KiviDB (pre-check, then the unchanged handler). This costs a second lookup in every mode.
