//! Concurrent readers and writers with background compaction.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::tiny_options;
use lsmkv::{Db, WriteBatch};

fn counter_key(writer: u64, slot: u64) -> Vec<u8> {
    format!("w{writer}/slot{slot:04}").into_bytes()
}

fn parse_counter(v: &[u8]) -> u64 {
    std::str::from_utf8(v).unwrap().parse().unwrap()
}

/// Each writer repeatedly overwrites its own slots with an increasing
/// counter. Readers check that (a) a slot's value never goes backwards
/// and (b) scans are sorted and never show a value older than one the
/// reader already saw. Meanwhile flushes and compactions run constantly.
#[test]
fn readers_never_observe_time_going_backwards() {
    const WRITERS: u64 = 4;
    const READERS: u64 = 4;
    const SLOTS: u64 = 200;
    const ROUNDS: u64 = 60;

    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(dir.path(), tiny_options(true)).unwrap());
    let done = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicU64::new(0));

    let writers: Vec<_> = (0..WRITERS)
        .map(|w| {
            let db = db.clone();
            thread::spawn(move || {
                for round in 1..=ROUNDS {
                    for slot in 0..SLOTS {
                        db.put(counter_key(w, slot), round.to_string()).unwrap();
                    }
                }
            })
        })
        .collect();

    let readers: Vec<_> = (0..READERS)
        .map(|r| {
            let db = db.clone();
            let done = done.clone();
            let reads = reads.clone();
            thread::spawn(move || {
                let mut seen = vec![0u64; (WRITERS * SLOTS) as usize];
                let mut rng = common::Rng::new(r);
                while !done.load(Ordering::Acquire) {
                    if rng.chance(10) {
                        let w = rng.below(WRITERS);
                        let prefix = format!("w{w}/");
                        let end = format!("w{w}0");
                        let mut prev: Option<Vec<u8>> = None;
                        for item in db.scan(prefix.as_str()..end.as_str()) {
                            let (k, v) = item.unwrap();
                            if let Some(p) = &prev {
                                assert!(p.as_slice() < k.as_ref(), "scan out of order");
                            }
                            let slot: u64 = std::str::from_utf8(&k[prefix.len() + 4..])
                                .unwrap()
                                .parse()
                                .unwrap();
                            let idx = (w * SLOTS + slot) as usize;
                            let val = parse_counter(&v);
                            assert!(val >= seen[idx], "scan went back in time");
                            seen[idx] = val;
                            prev = Some(k.to_vec());
                        }
                    } else {
                        let w = rng.below(WRITERS);
                        let slot = rng.below(SLOTS);
                        let idx = (w * SLOTS + slot) as usize;
                        if let Some(v) = db.get(counter_key(w, slot)).unwrap() {
                            let val = parse_counter(&v);
                            assert!(
                                val >= seen[idx],
                                "w{w} slot{slot}: read {val} after {}",
                                seen[idx]
                            );
                            seen[idx] = val;
                        }
                    }
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();

    for w in writers {
        w.join().unwrap();
    }
    done.store(true, Ordering::Release);
    for r in readers {
        r.join().unwrap();
    }

    for w in 0..WRITERS {
        for slot in 0..SLOTS {
            let v = db.get(counter_key(w, slot)).unwrap().unwrap();
            assert_eq!(parse_counter(&v), ROUNDS);
        }
    }
    let stats = db.stats();
    assert!(stats.flushes > 0 && stats.compactions + stats.trivial_moves > 0);
    assert!(reads.load(Ordering::Relaxed) > 0);
}

/// Batches must be atomic for concurrent readers: a batch moves one unit
/// between two accounts, so the sum is invariant.
#[test]
fn batches_are_atomic_for_concurrent_readers() {
    const ACCOUNTS: u64 = 20;
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(dir.path(), tiny_options(true)).unwrap());
    let mut init = WriteBatch::new();
    for a in 0..ACCOUNTS {
        init.put(format!("acct{a:02}"), "1000");
    }
    db.write(&init).unwrap();

    let done = Arc::new(AtomicBool::new(false));
    let checker = {
        let (db, done) = (db.clone(), done.clone());
        thread::spawn(move || {
            let mut checks = 0;
            while !done.load(Ordering::Acquire) {
                let total: u64 = db
                    .scan("acct".."acct~")
                    .map(|r| parse_counter(&r.unwrap().1))
                    .sum();
                assert_eq!(total, ACCOUNTS * 1000, "a scan saw half a batch");
                checks += 1;
            }
            checks
        })
    };

    // A single writer thread, so read-modify-write needs no extra locking.
    let mut rng = common::Rng::new(99);
    let mut balances = vec![1000u64; ACCOUNTS as usize];
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut transfers = 0;
    while Instant::now() < deadline || transfers < 2000 {
        let from = rng.below(ACCOUNTS) as usize;
        let to = rng.below(ACCOUNTS) as usize;
        if from == to || balances[from] == 0 {
            continue;
        }
        balances[from] -= 1;
        balances[to] += 1;
        let mut b = WriteBatch::new();
        b.put(format!("acct{from:02}"), balances[from].to_string());
        b.put(format!("acct{to:02}"), balances[to].to_string());
        // Padding so the memtable fills up and flushes happen mid-test.
        b.put(format!("pad{transfers:08}"), vec![0u8; 64]);
        db.write(&b).unwrap();
        transfers += 1;
    }
    done.store(true, Ordering::Release);
    assert!(checker.join().unwrap() > 0);
    assert!(db.stats().flushes > 0);
}

#[test]
fn iterator_outlives_compaction_of_its_tables() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), tiny_options(false)).unwrap();
    for i in 0..3000u64 {
        db.put(common::key(i), format!("v{i}")).unwrap();
    }
    db.flush().unwrap();
    let mut it = db.iter();
    let first = it.next().unwrap().unwrap();
    assert_eq!(first.0.as_ref(), common::key(0).as_slice());
    // Rewrite everything and compact: the tables the iterator is reading
    // are retired (and would be deleted if not for the iterator's refs).
    for i in 0..3000u64 {
        db.put(common::key(i), "new").unwrap();
    }
    db.compact().unwrap();
    let rest: Vec<_> = it.map(|r| r.unwrap()).collect();
    assert_eq!(rest.len(), 2999);
    assert!(
        rest.iter().all(|(_, v)| v.starts_with(b"v")),
        "snapshot view"
    );
    assert_eq!(db.get(common::key(5)).unwrap().unwrap(), "new".as_bytes());
}
