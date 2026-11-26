//! Criterion micro-benchmarks for the hot paths (run with
//! `cargo bench --bench micro`).

use std::hint::black_box;

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use lsmkv::server::resp::{Frame, parse};
use lsmkv::{Db, Options};

fn key(i: u64) -> Vec<u8> {
    format!("{:016x}", i.wrapping_mul(0x9e37_79b9_7f4a_7c15)).into_bytes()
}

fn bench_db(c: &mut Criterion) {
    let mut g = c.benchmark_group("db");
    g.throughput(Throughput::Elements(1));

    // Writes into a memtable large enough that no flush happens mid-run.
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(
        dir.path(),
        Options {
            memtable_size: 1 << 30,
            ..Options::default()
        },
    )
    .unwrap();
    let value = [7u8; 100];
    let mut i = 0u64;
    g.bench_function("put (memtable + WAL)", |b| {
        b.iter(|| {
            i += 1;
            db.put(key(i), value).unwrap();
        })
    });
    g.bench_function("get (hit, memtable)", |b| {
        let mut j = 0u64;
        b.iter(|| {
            j = j % i + 1;
            black_box(db.get(key(j)).unwrap());
        })
    });
    drop(db);

    // Reads served from SSTables (100k keys, flushed and compacted).
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::default()).unwrap();
    let n = 100_000u64;
    for i in 0..n {
        db.put(key(i), value).unwrap();
    }
    db.compact().unwrap();
    g.bench_function("get (hit, sstable)", |b| {
        let mut j = 0u64;
        b.iter(|| {
            j = (j + 7919) % n;
            black_box(db.get(key(j)).unwrap());
        })
    });
    g.bench_function("get (miss, bloom filtered)", |b| {
        let mut j = 0u64;
        b.iter(|| {
            j += 1;
            black_box(db.get(format!("missing-{j}")).unwrap());
        })
    });
    g.throughput(Throughput::Elements(100));
    g.bench_function("scan 100 keys", |b| {
        let mut j = 0u64;
        b.iter(|| {
            j = (j + 7919) % n;
            let start = key(j);
            black_box(db.scan(start.as_slice()..).take(100).count());
        })
    });
    g.finish();
}

fn bench_resp(c: &mut Criterion) {
    let mut g = c.benchmark_group("resp");
    let set = Frame::command([&b"SET"[..], b"key:000000000001", &[b'v'; 100]]).to_bytes();
    g.throughput(Throughput::Bytes(set.len() as u64));
    g.bench_function("parse SET command", |b| {
        b.iter(|| black_box(parse(black_box(&set)).unwrap()))
    });
    let reply = Frame::Array(
        (0..100)
            .map(|i| Frame::bulk(format!("value-{i}")))
            .collect(),
    );
    g.bench_function("encode 100-element array", |b| {
        b.iter_batched(
            || Vec::with_capacity(2048),
            |mut out| {
                reply.encode(&mut out);
                out
            },
            BatchSize::SmallInput,
        )
    });
    g.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(30)
        .warm_up_time(std::time::Duration::from_millis(500))
        .measurement_time(std::time::Duration::from_secs(2));
    targets = bench_db, bench_resp
}
criterion_main!(benches);
