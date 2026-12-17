//! Physical-I/O experiment for the disk tier. Loads `--keys` distinct values
//! derived from (key, generation), demotes keys in order until the resident
//! value bytes fit `--resident-budget` (a plain loop, not a demoter), reads
//! every key back and checks its bytes, then times GETs of resident keys and
//! of disk-backed keys separately. Prints one JSON object.
//!
//!   tierpoc-diskbench --keys 5000 --value-size 1024 --resident-budget 1M \
//!       --data-dir tmp-data [--segment-size 64M] [--max-disk 0=auto]
//!       [--io-threads 4] [--samples 100000] [--seed 1]

// The disk tier does not exist in the Loom build.
#[cfg(loom)]
fn main() {}

#[cfg(not(loom))]
fn main() {
    imp::main()
}

#[cfg(not(loom))]
mod imp {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::fmt::Write as _;
    use std::os::unix::fs::MetadataExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::time::Instant;

    use tierpoc::disk::DiskConfig;
    use tierpoc::io::IoConfig;
    use tierpoc::*;

    struct Counting;

    static LIVE: AtomicUsize = AtomicUsize::new(0);

    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            LIVE.fetch_add(l.size(), Relaxed);
            unsafe { System.alloc(l) }
        }

        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            LIVE.fetch_sub(l.size(), Relaxed);
            unsafe { System.dealloc(p, l) }
        }

        unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
            LIVE.fetch_add(new, Relaxed);
            LIVE.fetch_sub(l.size(), Relaxed);
            unsafe { System.realloc(p, l, new) }
        }
    }

    #[global_allocator]
    static ALLOC: Counting = Counting;

    struct Args {
        keys: u64,
        value_size: usize,
        budget: u64,
        data_dir: PathBuf,
        segment_size: u64,
        max_disk: u64,
        io_threads: usize,
        samples: usize,
        seed: u64,
    }

    fn size(s: &str) -> u64 {
        let (num, mul) = match s.as_bytes().last() {
            Some(b'K' | b'k') => (&s[..s.len() - 1], 1 << 10),
            Some(b'M' | b'm') => (&s[..s.len() - 1], 1 << 20),
            Some(b'G' | b'g') => (&s[..s.len() - 1], 1 << 30),
            _ => (s, 1),
        };
        num.parse::<u64>().unwrap_or_else(|_| panic!("bad size {s:?}")) * mul
    }

    fn args() -> Args {
        let mut a = Args {
            keys: 5000,
            value_size: 1024,
            budget: 1 << 20,
            data_dir: PathBuf::from("tmp-data"),
            segment_size: 64 << 20,
            max_disk: 0,
            io_threads: 4,
            samples: 100_000,
            seed: 1,
        };
        let v: Vec<String> = std::env::args().skip(1).collect();
        for p in v.chunks(2) {
            let val = p.get(1).unwrap_or_else(|| panic!("{} needs a value", p[0]));
            match p[0].as_str() {
                "--keys" => a.keys = size(val),
                "--value-size" => a.value_size = size(val) as usize,
                "--resident-budget" => a.budget = size(val),
                "--data-dir" => a.data_dir = PathBuf::from(val),
                "--segment-size" => a.segment_size = size(val),
                "--max-disk" => a.max_disk = size(val),
                "--io-threads" => a.io_threads = val.parse().unwrap(),
                "--samples" => a.samples = val.parse().unwrap(),
                "--seed" => a.seed = val.parse().unwrap(),
                other => panic!("unknown argument {other}"),
            }
        }
        a
    }

    fn key(i: u64) -> Vec<u8> {
        format!("key:{i:012}").into_bytes()
    }

    /// Distinct bytes for every (key, generation).
    fn value(i: u64, generation: u64, len: usize) -> Vec<u8> {
        let mut x = hash_key(&key(i)) ^ generation.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut out = Vec::with_capacity(len + 8);
        while out.len() < len {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            out.extend_from_slice(&x.to_le_bytes());
        }
        out.truncate(len);
        out
    }

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    fn latency(s: &Store, c: &Client, lo: u64, hi: u64, samples: usize, seed: u64) -> (String, u64) {
        if hi <= lo || samples == 0 {
            return ("null".into(), 0);
        }
        let mut rng = Rng(seed | 1);
        let mut ns = Vec::with_capacity(samples);
        let mut errors = 0;
        for _ in 0..samples {
            let k = key(lo + rng.below(hi - lo));
            let t = Instant::now();
            let r = s.get(c, &k);
            ns.push(t.elapsed().as_nanos() as u64);
            errors += r.is_err() as u64;
        }
        ns.sort_unstable();
        let at = |q: f64| ns[((ns.len() as f64 * q) as usize).min(ns.len() - 1)];
        let mean = ns.iter().sum::<u64>() / ns.len() as u64;
        let json = format!(
            "{{\"count\": {}, \"p50\": {}, \"p99\": {}, \"p999\": {}, \"max\": {}, \"mean\": {}}}",
            ns.len(),
            at(0.50),
            at(0.99),
            at(0.999),
            ns[ns.len() - 1],
            mean
        );
        (json, errors)
    }

    fn rss_bytes() -> u64 {
        let out = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output();
        out.ok()
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map_or(0, |kib| kib * 1024)
    }

    #[repr(C)]
    struct RUsage {
        times: [i64; 4],
        maxrss: i64,
        rest: [i64; 13],
    }

    extern "C" {
        fn getrusage(who: i32, usage: *mut RUsage) -> i32;
    }

    fn max_rss_bytes() -> u64 {
        let mut u = RUsage {
            times: [0; 4],
            maxrss: 0,
            rest: [0; 13],
        };
        if unsafe { getrusage(0, &mut u) } != 0 {
            return 0;
        }
        // macOS reports bytes, Linux KiB.
        if cfg!(target_os = "macos") {
            u.maxrss as u64
        } else {
            u.maxrss as u64 * 1024
        }
    }

    pub fn main() {
        let a = args();
        let record = (tierpoc::record::HEADER + 16 + a.value_size + 4) as u64;
        let max_disk = if a.max_disk > 0 {
            a.max_disk
        } else {
            (a.keys * record * 5 / 4).div_ceil(a.segment_size).max(1) * a.segment_size + a.segment_size
        };
        let dir = a.data_dir.join(format!("tierpoc-diskbench-{}", std::process::id()));
        let heap_start = LIVE.load(Relaxed);
        let cfg = Config {
            promote: Promote::Never,
            tier: TierKind::Disk(DiskConfig {
                segment_size: a.segment_size,
                max_disk,
                io: IoConfig {
                    threads: a.io_threads,
                    max_bytes: (8 << 20).max(2 * record as usize),
                    ..IoConfig::default()
                },
                ..DiskConfig::new(&dir)
            }),
            ..Config::default()
        };
        let s = Store::new(cfg.clone());
        let c = Client::new(usize::MAX);

        let t = Instant::now();
        for i in 0..a.keys {
            s.set(&c, &key(i), value(i, 1, a.value_size)).unwrap();
        }
        let load_secs = t.elapsed().as_secs_f64();
        let heap_loaded = LIVE.load(Relaxed);

        let t = Instant::now();
        let mut resident = a.keys * a.value_size as u64;
        let (mut demoted, mut failed) = (0u64, std::collections::BTreeMap::<String, u64>::new());
        let mut next = 0;
        while resident > a.budget && next < a.keys {
            match s.demote(&key(next)) {
                Demote::Done => {
                    demoted += 1;
                    resident -= a.value_size as u64;
                }
                other => *failed.entry(format!("{other:?}")).or_insert(0) += 1,
            }
            next += 1;
        }
        let demote_secs = t.elapsed().as_secs_f64();
        let heap_demoted = LIVE.load(Relaxed);
        let res = s.residency();

        let t = Instant::now();
        let (mut mismatches, mut read_errors) = (0u64, 0u64);
        for i in 0..a.keys {
            match s.get(&c, &key(i)) {
                Ok(r) if r.value == Value::Bulk(value(i, 1, a.value_size).into()) => {}
                Ok(_) => mismatches += 1,
                Err(_) => read_errors += 1,
            }
        }
        let verify_secs = t.elapsed().as_secs_f64();

        let (hot, hot_err) = latency(&s, &c, next, a.keys, a.samples, a.seed);
        let (cold, cold_err) = latency(&s, &c, 0, next, a.samples, a.seed ^ 0xc01d);
        let heap_end = LIVE.load(Relaxed);
        let ts = s.tier_stats();
        let (mut file_bytes, mut alloc_bytes) = (0u64, 0u64);
        for f in &ts.files {
            if let Ok(m) = std::fs::metadata(f) {
                file_bytes += m.len();
                alloc_bytes += m.blocks() * 512;
            }
        }
        let pin_table = cfg.pin_stripes as u64 * 128;
        let metadata = res.map_bytes + res.key_bytes + ts.table_bytes + pin_table;
        let st = s.stats();

        let mut j = String::new();
        let _ = write!(
            j,
            r#"{{
      "config": {{"keys": {}, "value_size": {}, "resident_budget": {}, "data_dir": "{}", "segment_size": {}, "max_disk": {}, "io_threads": {}, "samples": {}, "seed": {}}},
      "load": {{"secs": {load_secs:.3}, "logical_value_bytes": {}}},
      "demote": {{"secs": {demote_secs:.3}, "demoted": {demoted}, "failed": {failed:?}}},
      "verify": {{"secs": {verify_secs:.3}, "keys": {}, "mismatches": {mismatches}, "errors": {read_errors}}},
      "latency_ns": {{"resident_get": {hot}, "disk_get": {cold}}},
      "memory": {{
        "resident_keys": {}, "cold_keys": {}, "resident_value_bytes": {}, "cold_value_bytes": {},
        "metadata_estimate_bytes": {{"map_slots": {}, "key_bytes": {}, "extent_table": {}, "pin_table": {pin_table}, "total": {metadata}, "per_key": {:.1}}},
        "heap_live_bytes": {{"start": {heap_start}, "loaded": {heap_loaded}, "after_demote": {heap_demoted}, "end": {heap_end}}},
        "heap_minus_resident_values_after_demote": {},
        "rss_bytes": {}, "max_rss_bytes": {}
      }},
      "disk": {{"segments": {}, "segment_logical_bytes": {}, "file_bytes": {file_bytes}, "allocated_bytes": {alloc_bytes}, "live_record_bytes": {}, "garbage_bytes": {}, "retained_extents": {}}},
      "io": {{"reads": {}, "writes": {}, "read_bytes": {}, "write_bytes": {}, "errors": {}, "busy": {}, "max_inflight_ops": {}, "max_inflight_bytes": {}, "max_inflight_buffers": {}, "pooled_buffer_bytes": {}}},
      "errors": {{"get_errors_during_timing": {}, "corrupt": {}, "io_errors": {}, "busy": {}, "timeouts": {}, "write_errors": {}, "tier_read_errors": {}, "disk_full": {}}}
    }}"#,
            a.keys,
            a.value_size,
            a.budget,
            dir.display(),
            a.segment_size,
            max_disk,
            a.io_threads,
            a.samples,
            a.seed,
            a.keys * a.value_size as u64,
            a.keys,
            res.hot_keys,
            res.cold_keys,
            res.hot_value_bytes,
            res.cold_value_bytes,
            res.map_bytes,
            res.key_bytes,
            ts.table_bytes,
            metadata as f64 / a.keys.max(1) as f64,
            heap_demoted.saturating_sub(res.hot_value_bytes as usize),
            rss_bytes(),
            max_rss_bytes(),
            ts.segments,
            ts.segment_bytes,
            ts.live_bytes,
            ts.garbage_bytes,
            ts.live_extents,
            ts.io.reads,
            ts.io.writes,
            ts.io.read_bytes,
            ts.io.write_bytes,
            ts.io.errors,
            ts.io.busy,
            ts.io.max_live_ops,
            ts.io.max_live_bytes,
            ts.io.max_live_bufs,
            ts.io.pooled_buffer_bytes,
            hot_err + cold_err,
            st.corrupt,
            st.io_errors,
            st.busy,
            st.timeouts,
            ts.write_errors,
            ts.read_errors,
            ts.disk_full,
        );
        println!("{j}");
        drop(s);
        let _ = std::fs::remove_dir(&dir);
        if mismatches + read_errors > 0 {
            std::process::exit(1);
        }
    }
}
