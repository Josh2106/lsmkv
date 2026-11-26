//! Crash-safety tests: writes must survive the process going away at any
//! point, and damaged log tails must be cut off cleanly.

mod common;

use std::fs;
use std::path::{Path, PathBuf};

use common::{key, tiny_options};
use lsmkv::{Db, Options, WriteBatch};

fn opts_no_flush() -> Options {
    // Large memtable: everything stays in the WAL, so recovery is all replay.
    Options {
        memtable_size: 64 << 20,
        background_compaction: false,
        ..Options::default()
    }
}

fn files_with_ext(dir: &Path, ext: &str) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == ext))
        .collect();
    v.sort();
    v
}

/// Writes `n` single-key batches `key(i) = value(i)` and drops the handle
/// without flushing, i.e. the data exists only in the WAL.
fn write_and_crash(dir: &Path, n: u64) {
    let db = Db::open(dir, opts_no_flush()).unwrap();
    for i in 0..n {
        db.put(key(i), format!("value-{i}")).unwrap();
    }
    assert_eq!(db.stats().flushes, 0);
    drop(db);
}

/// Returns how many leading keys `0..` exist, and asserts that no key
/// beyond that prefix exists (recovery must yield a prefix of the writes).
fn recovered_prefix(db: &Db, n: u64) -> u64 {
    let mut prefix = 0;
    while prefix < n && db.get(key(prefix)).unwrap().is_some() {
        prefix += 1;
    }
    for i in prefix..n {
        assert!(
            db.get(key(i)).unwrap().is_none(),
            "key {i} survived although an earlier key ({prefix}) was lost"
        );
    }
    for i in 0..prefix {
        assert_eq!(
            db.get(key(i)).unwrap().unwrap(),
            format!("value-{i}").as_bytes()
        );
    }
    prefix
}

#[test]
fn unflushed_writes_survive_drop() {
    let dir = tempfile::tempdir().unwrap();
    write_and_crash(dir.path(), 5_000);
    let db = Db::open(dir.path(), opts_no_flush()).unwrap();
    assert_eq!(recovered_prefix(&db, 5_000), 5_000);
    assert_eq!(db.stats().recovered_bytes_dropped, 0);
    // Recovery turned the WAL into an L0 table and started a fresh WAL.
    assert_eq!(db.stats().levels[0].files, 1);
}

#[test]
fn truncated_wal_recovers_a_clean_prefix_at_every_cut() {
    let n = 200;
    let template = tempfile::tempdir().unwrap();
    write_and_crash(template.path(), n);
    let wal = files_with_ext(template.path(), "wal");
    assert_eq!(wal.len(), 1);
    let full = fs::read(&wal[0]).unwrap();

    // Try a spread of cut points, including mid-header and mid-payload.
    let mut cuts: Vec<usize> = (0..=full.len()).step_by(37).collect();
    cuts.extend([full.len() - 1, full.len()]);
    cuts.sort_unstable();
    cuts.dedup();
    let mut last_prefix = 0;
    for cut in cuts {
        let dir = tempfile::tempdir().unwrap();
        for entry in fs::read_dir(template.path()).unwrap() {
            let p = entry.unwrap().path();
            if p.file_name().is_some_and(|n| n != "LOCK") {
                fs::copy(&p, dir.path().join(p.file_name().unwrap())).unwrap();
            }
        }
        let wal_copy = dir.path().join(wal[0].file_name().unwrap());
        fs::write(&wal_copy, &full[..cut]).unwrap();

        let db = Db::open(dir.path(), opts_no_flush()).unwrap();
        let prefix = recovered_prefix(&db, n);
        if cut == full.len() {
            assert_eq!(prefix, n);
        } else {
            assert!(prefix < n, "cut at {cut} cannot keep every record");
        }
        assert!(prefix >= last_prefix, "a longer log can never recover less");
        last_prefix = prefix;
        // New writes after recovery must also be durable.
        db.put("after", "crash").unwrap();
        drop(db);
        let db = Db::open(dir.path(), opts_no_flush()).unwrap();
        assert_eq!(db.get("after").unwrap().unwrap(), "crash".as_bytes());
        assert_eq!(recovered_prefix(&db, n), prefix);
    }
}

#[test]
fn garbage_and_bit_flips_in_the_wal_are_cut_off() {
    let dir = tempfile::tempdir().unwrap();
    write_and_crash(dir.path(), 100);
    let wal = files_with_ext(dir.path(), "wal").remove(0);
    let mut data = fs::read(&wal).unwrap();
    // Flip a bit roughly in the middle of the log.
    let mid = data.len() / 2;
    data[mid] ^= 0x10;
    data.extend_from_slice(b"\x00\x00\x00\x00garbage");
    fs::write(&wal, &data).unwrap();

    let db = Db::open(dir.path(), opts_no_flush()).unwrap();
    let prefix = recovered_prefix(&db, 100);
    assert!(
        prefix > 30 && prefix < 70,
        "prefix {prefix} should stop near the flip"
    );
    assert!(db.stats().recovered_bytes_dropped > 0);
}

#[test]
fn batches_are_atomic_across_a_torn_tail() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), opts_no_flush()).unwrap();
        for b in 0..50u64 {
            let mut batch = WriteBatch::new();
            for i in 0..10 {
                batch.put(key(b * 10 + i), format!("value-{}", b * 10 + i));
            }
            db.write(&batch).unwrap();
        }
    }
    let wal = files_with_ext(dir.path(), "wal").remove(0);
    let data = fs::read(&wal).unwrap();
    fs::write(&wal, &data[..data.len() - 20]).unwrap(); // tear the last batch

    let db = Db::open(dir.path(), opts_no_flush()).unwrap();
    let prefix = recovered_prefix(&db, 500);
    assert_eq!(prefix, 490, "the torn batch must vanish entirely");
}

#[test]
fn deletes_survive_recovery() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), tiny_options(false)).unwrap();
        for i in 0..1000 {
            db.put(key(i), b"x").unwrap();
        }
        db.flush().unwrap(); // the puts are now in SSTables
        for i in (0..1000).step_by(2) {
            db.delete(key(i)).unwrap(); // the tombstones only in the WAL
        }
    }
    let db = Db::open(dir.path(), tiny_options(false)).unwrap();
    for i in 0..1000 {
        assert_eq!(db.get(key(i)).unwrap().is_some(), i % 2 == 1, "key {i}");
    }
}

#[test]
fn orphaned_tables_from_an_interrupted_compaction_are_removed() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), tiny_options(false)).unwrap();
        for i in 0..2000 {
            db.put(key(i), format!("value-{i}")).unwrap();
        }
        db.compact().unwrap();
    }
    // Simulate a compaction that wrote an output but crashed before the
    // manifest edit: a well-formed table file nobody references.
    let tables = files_with_ext(dir.path(), "sst");
    let orphan = dir.path().join("999999.sst");
    fs::copy(&tables[0], &orphan).unwrap();
    // ...and a half-written manifest snapshot.
    fs::write(dir.path().join("MANIFEST.tmp"), b"partial").unwrap();

    let db = Db::open(dir.path(), tiny_options(false)).unwrap();
    assert!(!orphan.exists(), "orphan table must be garbage collected");
    assert!(!dir.path().join("MANIFEST.tmp").exists());
    for i in 0..2000 {
        assert_eq!(
            db.get(key(i)).unwrap().unwrap(),
            format!("value-{i}").as_bytes()
        );
    }
}

#[test]
fn torn_manifest_tail_is_ignored() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), tiny_options(false)).unwrap();
        for i in 0..3000 {
            db.put(key(i), format!("value-{i}")).unwrap();
        }
        db.compact().unwrap();
    }
    let manifest = dir.path().join("MANIFEST");
    let mut data = fs::read(&manifest).unwrap();
    data.extend_from_slice(&[0x13, 0x37, 0x00, 0x00, 0xff, 0x00]);
    fs::write(&manifest, data).unwrap();

    let db = Db::open(dir.path(), tiny_options(false)).unwrap();
    assert_eq!(db.iter().count(), 3000);
}

#[test]
fn missing_table_file_is_reported_as_corruption() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), tiny_options(false)).unwrap();
        for i in 0..2000 {
            db.put(key(i), b"v").unwrap();
        }
        db.flush().unwrap();
    }
    let tables = files_with_ext(dir.path(), "sst");
    fs::remove_file(&tables[0]).unwrap();
    let err = Db::open(dir.path(), tiny_options(false)).unwrap_err();
    assert!(matches!(err, lsmkv::Error::Corruption(_)), "{err}");
}

#[test]
fn many_crash_restart_cycles_with_background_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut expected: std::collections::BTreeMap<Vec<u8>, Vec<u8>> = Default::default();
    let mut rng = common::Rng::new(common::seed(7));
    for round in 0..8 {
        let db = Db::open(dir.path(), tiny_options(true)).unwrap();
        // Everything written before the previous "crash" is still there.
        for (k, v) in &expected {
            assert_eq!(
                db.get(k).unwrap().as_deref(),
                Some(v.as_slice()),
                "round {round}"
            );
        }
        for _ in 0..1500 {
            let k = key(rng.below(3000));
            if rng.chance(20) {
                db.delete(&k).unwrap();
                expected.remove(&k);
            } else {
                let len = rng.below(64) as usize;
                let v = rng.bytes(len);
                db.put(&k, &v).unwrap();
                expected.insert(k, v);
            }
        }
        drop(db); // no flush: whatever is in the memtable lives only in the WAL
    }
    let db = Db::open(dir.path(), tiny_options(true)).unwrap();
    let all: Vec<(Vec<u8>, Vec<u8>)> = db
        .iter()
        .map(|r| {
            let (k, v) = r.unwrap();
            (k.to_vec(), v.to_vec())
        })
        .collect();
    let model: Vec<(Vec<u8>, Vec<u8>)> = expected.into_iter().collect();
    assert_eq!(all, model);
}
