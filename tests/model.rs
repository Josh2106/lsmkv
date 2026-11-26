//! Property-style tests: drive the engine with long random operation
//! sequences and compare every observable result against a `BTreeMap`
//! model. Tiny memtable and level sizes force constant flushing and
//! multi-level compaction, so this mostly tests compaction correctness
//! (newest-wins merging, tombstone handling, trivial moves, file cutting).
//!
//! Set `LSMKV_TEST_SEED` to replay a specific failing seed.

mod common;

use std::collections::BTreeMap;
use std::ops::{Bound, RangeBounds};

use common::{Rng, tiny_options};
use lsmkv::{Db, WriteBatch};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn random_key(rng: &mut Rng, space: u64) -> Vec<u8> {
    // Mix short and long keys so blocks split at uneven boundaries.
    let i = rng.below(space);
    if i.is_multiple_of(5) {
        format!("k{i:06}-{}", "x".repeat((i % 40) as usize)).into_bytes()
    } else {
        format!("k{i:06}").into_bytes()
    }
}

fn check_point_reads(db: &Db, model: &Model, rng: &mut Rng, space: u64, samples: usize) {
    for _ in 0..samples {
        let k = random_key(rng, space);
        assert_eq!(
            db.get(&k).unwrap().as_deref(),
            model.get(&k).map(Vec::as_slice),
            "get({})",
            String::from_utf8_lossy(&k)
        );
    }
}

fn check_scan(db: &Db, model: &Model, lo: Bound<Vec<u8>>, hi: Bound<Vec<u8>>) {
    let got: Vec<(Vec<u8>, Vec<u8>)> = db
        .scan::<Vec<u8>, _>((lo.clone(), hi.clone()))
        .map(|r| {
            let (k, v) = r.unwrap();
            (k.to_vec(), v.to_vec())
        })
        .collect();
    // Filter instead of BTreeMap::range, which panics on inverted bounds;
    // the engine must simply return nothing for those.
    let bounds = (lo.clone(), hi.clone());
    let want: Vec<(Vec<u8>, Vec<u8>)> = model
        .iter()
        .filter(|(k, _)| bounds.contains(*k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(got.len(), want.len(), "scan {lo:?}..{hi:?} length");
    assert_eq!(got, want, "scan {lo:?}..{hi:?}");
}

fn random_bound(rng: &mut Rng, space: u64) -> Bound<Vec<u8>> {
    match rng.below(4) {
        0 => Bound::Unbounded,
        1 => Bound::Excluded(random_key(rng, space)),
        _ => Bound::Included(random_key(rng, space)),
    }
}

fn run(seed: u64, background: bool, ops: usize, space: u64) {
    eprintln!("model test: seed={seed} background={background}");
    let dir = tempfile::tempdir().unwrap();
    let mut rng = Rng::new(seed);
    let mut model = Model::new();
    let mut db = Db::open(dir.path(), tiny_options(background)).unwrap();
    // Engine counters restart at every open, so accumulate them.
    let (mut flushes, mut compactions) = (0, 0);

    for op in 0..ops {
        match rng.below(100) {
            0..=54 => {
                let k = random_key(&mut rng, space);
                let len = rng.below(120) as usize;
                let v = rng.bytes(len);
                db.put(&k, &v).unwrap();
                model.insert(k, v);
            }
            55..=74 => {
                let k = random_key(&mut rng, space);
                db.delete(&k).unwrap();
                model.remove(&k);
            }
            75..=84 => {
                let mut batch = WriteBatch::new();
                for _ in 0..rng.below(20) {
                    let k = random_key(&mut rng, space);
                    if rng.chance(30) {
                        batch.delete(k.clone());
                        model.remove(&k);
                    } else {
                        let v = format!("batch-{op}").into_bytes();
                        batch.put(k.clone(), v.clone());
                        model.insert(k, v);
                    }
                }
                db.write(&batch).unwrap();
            }
            85..=94 => check_point_reads(&db, &model, &mut rng, space, 5),
            95..=97 => {
                let (lo, hi) = (random_bound(&mut rng, space), random_bound(&mut rng, space));
                check_scan(&db, &model, lo, hi);
            }
            98 => db.flush().unwrap(),
            _ if !rng.chance(25) => {}
            _ => {
                // Close and reopen: recovery must reproduce the same state.
                let s = db.stats();
                flushes += s.flushes;
                compactions += s.compactions;
                drop(db);
                db = Db::open(dir.path(), tiny_options(background)).unwrap();
            }
        }
    }

    db.compact().unwrap();
    let stats = db.stats();
    flushes += stats.flushes;
    compactions += stats.compactions;
    assert!(flushes > 5, "test should exercise flushes: {flushes}");
    assert!(
        compactions > 5,
        "test should exercise compactions: {compactions}"
    );
    assert!(
        stats.levels.iter().skip(2).any(|l| l.files > 0),
        "test should reach L2 or deeper: {stats:?}"
    );
    check_scan(&db, &model, Bound::Unbounded, Bound::Unbounded);
    for k in model.keys().take(2000) {
        assert_eq!(
            db.get(k).unwrap().as_deref(),
            model.get(k).map(Vec::as_slice)
        );
    }
    drop(db);
    let db = Db::open(dir.path(), tiny_options(background)).unwrap();
    check_scan(&db, &model, Bound::Unbounded, Bound::Unbounded);
}

#[test]
fn random_ops_match_btreemap_inline_compaction() {
    let base = common::seed(0xC0FFEE);
    for s in 0..2 {
        run(base + s, false, 15_000, 4_000);
    }
}

#[test]
fn random_ops_match_btreemap_background_compaction() {
    let base = common::seed(0xBEEF);
    for s in 0..2 {
        run(base + s, true, 15_000, 4_000);
    }
}

#[test]
fn overwrite_heavy_workload_shrinks_after_compaction() {
    // 50 rounds over the same 500 keys: compaction must drop the shadowed
    // versions, so the live data is a small fraction of what was written.
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), tiny_options(false)).unwrap();
    for round in 0..50u32 {
        for i in 0..500u64 {
            db.put(
                common::key(i),
                format!("round-{round:04}-{}", "v".repeat(40)),
            )
            .unwrap();
        }
    }
    db.compact().unwrap();
    let stats = db.stats();
    assert!(
        stats.total_bytes() < stats.user_bytes_written / 5,
        "live bytes {} vs written {}",
        stats.total_bytes(),
        stats.user_bytes_written
    );
    for i in 0..500u64 {
        let v = db.get(common::key(i)).unwrap().unwrap();
        assert!(v.starts_with(b"round-0049-"));
    }
}

#[test]
fn deleting_everything_leaves_no_live_keys() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), tiny_options(false)).unwrap();
    for i in 0..5000u64 {
        db.put(common::key(i), [7u8; 50]).unwrap();
    }
    db.compact().unwrap();
    for i in 0..5000u64 {
        db.delete(common::key(i)).unwrap();
    }
    db.compact().unwrap();
    assert_eq!(db.iter().count(), 0);
    assert!(db.get(common::key(42)).unwrap().is_none());
}
