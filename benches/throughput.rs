//! End-to-end throughput / latency benchmark (run with `cargo bench --bench
//! throughput`).
//!
//! Workload (db_bench style): 16-byte keys, 100-byte values.
//!
//! * `fillseq`     - N puts in ascending key order
//! * `fillrandom`  - N puts in random key order (on a fresh database)
//! * `readrandom`  - N gets of existing keys after compaction settles
//! * `readmissing` - N/5 gets of absent keys inside the key range (bloom)
//! * `readrandom (4 threads)` - concurrent gets
//! * `scan`        - one full ordered scan
//!
//! Each operation is timed individually to report latency percentiles.
//! Set `LSMKV_BENCH_N` to change N (default 1,000,000).

use std::sync::Arc;
use std::time::{Duration, Instant};

use lsmkv::{Db, Options};

const VALUE_LEN: usize = 100;

/// SplitMix64 finaliser: a bijection on u64, used to scatter key order.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// 16-byte key for logical index `i`.
fn key(i: u64) -> [u8; 16] {
    let mut k = [0u8; 16];
    k.copy_from_slice(format!("{i:016x}").as_bytes());
    k
}

fn value(i: u64) -> [u8; VALUE_LEN] {
    let mut v = [0u8; VALUE_LEN];
    for (j, b) in v.iter_mut().enumerate() {
        *b = b'a' + ((i as usize + j) % 26) as u8;
    }
    v
}

struct Report {
    name: String,
    ops: u64,
    elapsed: Duration,
    lat_ns: Vec<u32>,
}

impl Report {
    fn percentile(&self, p: f64) -> f64 {
        if self.lat_ns.is_empty() {
            return 0.0;
        }
        let idx = ((self.lat_ns.len() as f64 - 1.0) * p).round() as usize;
        f64::from(self.lat_ns[idx]) / 1000.0
    }

    fn row(&mut self) -> String {
        self.lat_ns.sort_unstable();
        let secs = self.elapsed.as_secs_f64();
        let ops_s = self.ops as f64 / secs;
        let mb_s = self.ops as f64 * (16 + VALUE_LEN) as f64 / secs / 1e6;
        if self.lat_ns.is_empty() {
            return format!(
                "| {} | {} | {:.0} | {:.1} | - | - | - | - |",
                self.name, self.ops, ops_s, mb_s
            );
        }
        format!(
            "| {} | {} | {:.0} | {:.1} | {:.2} | {:.2} | {:.2} | {:.1} |",
            self.name,
            self.ops,
            ops_s,
            mb_s,
            self.percentile(0.50),
            self.percentile(0.99),
            self.percentile(0.999),
            f64::from(*self.lat_ns.last().unwrap_or(&0)) / 1000.0,
        )
    }
}

fn timed(name: &str, ops: u64, mut f: impl FnMut(u64)) -> Report {
    let mut lat_ns = Vec::with_capacity(ops as usize);
    let start = Instant::now();
    for i in 0..ops {
        let t = Instant::now();
        f(i);
        lat_ns.push(t.elapsed().as_nanos().min(u128::from(u32::MAX)) as u32);
    }
    Report {
        name: name.to_string(),
        ops,
        elapsed: start.elapsed(),
        lat_ns,
    }
}

fn dir_size(path: &std::path::Path) -> u64 {
    std::fs::read_dir(path)
        .map(|rd| {
            rd.filter_map(Result::ok)
                .filter_map(|e| e.metadata().ok())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

fn main() {
    // `cargo bench` passes `--bench`; a filter argument that does not
    // mention this benchmark skips it (e.g. `cargo bench bloom`).
    let args: Vec<String> = std::env::args().skip(1).collect();
    // Under `cargo test --benches` there is no `--bench` flag: just smoke
    // test with a small N instead of running the full benchmark.
    let default_n = if args.iter().any(|a| a == "--bench") {
        1_000_000
    } else {
        10_000
    };
    let filter: Vec<&String> = args.iter().filter(|a| !a.starts_with('-')).collect();
    if !filter.is_empty() && !filter.iter().any(|f| "throughput".contains(f.as_str())) {
        return;
    }
    let n: u64 = std::env::var("LSMKV_BENCH_N")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default_n);
    let opts = Options::default();
    println!(
        "lsmkv throughput benchmark: N={n}, key=16B, value={VALUE_LEN}B, memtable={}MiB, \
         sync_writes={}, block={}KiB, bloom={} bits/key",
        opts.memtable_size >> 20,
        opts.sync_writes,
        opts.block_size >> 10,
        opts.bloom_bits_per_key
    );
    let mut rows = Vec::new();

    // ---- fillseq -------------------------------------------------------
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Db::open(dir.path(), opts.clone()).expect("open");
        let mut r = timed("fillseq", n, |i| {
            db.put(key(i), value(i)).expect("put");
        });
        rows.push(r.row());
        db.compact().expect("compact");
        let s = db.stats();
        println!(
            "fillseq: write amplification {:.2} (SSTables only) / {:.2} (incl. WAL), \
             {} flushes, {} compactions, {} trivial moves",
            s.write_amplification(),
            s.total_write_amplification(),
            s.flushes,
            s.compactions,
            s.trivial_moves
        );
    }

    // ---- fillrandom + reads ---------------------------------------------
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Arc::new(Db::open(dir.path(), opts.clone()).expect("open"));
    // mix() is a bijection, so this writes N distinct keys in random order.
    let mut fill = timed("fillrandom", n, |i| {
        db.put(key(mix(i)), value(i)).expect("put");
    });
    rows.push(fill.row());
    let during = db.stats();
    let t = Instant::now();
    db.compact().expect("compact");
    let settle = t.elapsed();
    let s = db.stats();
    let write_amp = format!(
        "fillrandom: write amplification {:.2} at end of load, {:.2} after compaction settles \
         ({:.2} incl. WAL); {} flushes, {} compactions, {} trivial moves, {} write stalls; \
         settle took {:.2}s; {} SSTables, {:.1} MiB on disk (user data {:.1} MiB); levels: {}",
        during.write_amplification(),
        s.write_amplification(),
        s.total_write_amplification(),
        s.flushes,
        s.compactions,
        s.trivial_moves,
        s.write_stalls,
        settle.as_secs_f64(),
        s.total_files(),
        dir_size(dir.path()) as f64 / (1 << 20) as f64,
        s.user_bytes_written as f64 / (1 << 20) as f64,
        s.levels
            .iter()
            .filter(|l| l.files > 0)
            .map(|l| format!(
                "L{}={} files/{:.1}MiB",
                l.level,
                l.files,
                l.bytes as f64 / (1 << 20) as f64
            ))
            .collect::<Vec<_>>()
            .join(", ")
    );

    // Uniformly random existing keys.
    let mut r = timed("readrandom", n, |i| {
        let idx = mix(i ^ 0x5eed) % n;
        let v = db.get(key(mix(idx))).expect("get");
        assert!(v.is_some(), "key #{idx} must exist");
    });
    rows.push(r.row());

    let mut r = timed("readmissing", n / 5, |i| {
        // mix() is a bijection, so indices >= N were never written; these
        // keys fall inside every table's key range, so only the bloom
        // filters can rule them out without a block read.
        assert!(db.get(key(mix(n + i))).expect("get").is_none());
    });
    rows.push(r.row());

    {
        let threads = 4u64;
        let per = n / threads;
        let start = Instant::now();
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let db = db.clone();
                std::thread::spawn(move || {
                    let mut lat = Vec::with_capacity(per as usize);
                    for i in 0..per {
                        let idx = mix((i * threads + t) ^ 0xfeed) % n;
                        let s = Instant::now();
                        let v = db.get(key(mix(idx))).expect("get");
                        lat.push(s.elapsed().as_nanos() as u32);
                        assert!(v.is_some());
                    }
                    lat
                })
            })
            .collect();
        let mut lat_ns = Vec::new();
        for h in handles {
            lat_ns.extend(h.join().expect("reader thread"));
        }
        let mut r = Report {
            name: format!("readrandom ({threads} threads)"),
            ops: per * threads,
            elapsed: start.elapsed(),
            lat_ns,
        };
        rows.push(r.row());
    }

    {
        let start = Instant::now();
        let mut count = 0u64;
        for item in db.iter() {
            let _ = item.expect("scan");
            count += 1;
        }
        let mut r = Report {
            name: "scan (full, ordered)".into(),
            ops: count,
            elapsed: start.elapsed(),
            lat_ns: Vec::new(),
        };
        rows.push(r.row());
    }

    println!();
    println!("| workload | ops | ops/s | MB/s | p50 (us) | p99 (us) | p99.9 (us) | max (us) |");
    println!("|---|---:|---:|---:|---:|---:|---:|---:|");
    for row in rows {
        println!("{row}");
    }
    println!();
    println!("{write_amp}");
    let s = db.stats();
    let lookups = s.block_cache_hits + s.block_cache_misses;
    println!(
        "block cache: {} hits / {} lookups ({:.1}% hit rate)",
        s.block_cache_hits,
        lookups,
        100.0 * s.block_cache_hits as f64 / lookups.max(1) as f64
    );
}
