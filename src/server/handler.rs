//! Command dispatch: turns parsed RESP commands into engine calls.
//!
//! Read-modify-write commands (`INCR`, `SET NX`, `DEL` counting, ...) must
//! be atomic with respect to each other. Rather than one global lock, keys
//! hash onto a fixed set of striped mutexes; every *write* command takes the
//! stripes of the keys it touches (in ascending stripe order, so multi-key
//! commands cannot deadlock). Plain reads take no stripe lock at all.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};

use super::glob::{glob_match, literal_prefix, prefix_upper_bound};
use super::resp::Frame;
use super::value::{StoredValue, now_ms};
use crate::{Db, WriteBatch};

const NUM_STRIPES: usize = 256;
const FLUSH_BATCH: usize = 1024;

/// Commands that may touch many keys; the server runs them on the blocking
/// thread pool so they cannot stall the async workers.
pub fn is_heavy_command(name: &[u8]) -> bool {
    const HEAVY: [&[u8]; 7] = [
        b"keys",
        b"range",
        b"dbsize",
        b"flushall",
        b"flushdb",
        b"save",
        b"bgsave",
    ];
    HEAVY.iter().any(|h| h.eq_ignore_ascii_case(name))
}

/// Server-wide counters reported by `INFO`.
#[derive(Debug, Default)]
pub struct ServerCounters {
    /// Currently open client connections.
    pub connected_clients: AtomicU64,
    /// Connections accepted since start.
    pub total_connections: AtomicU64,
    /// Commands executed since start.
    pub total_commands: AtomicU64,
}

/// Executes commands against a shared [`Db`].
pub struct Handler {
    db: Arc<Db>,
    stripes: Vec<Mutex<()>>,
    started: Instant,
    port: u16,
    /// Counters shared with the connection loop.
    pub counters: ServerCounters,
}

impl std::fmt::Debug for Handler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Handler")
            .field("db", &self.db)
            .finish_non_exhaustive()
    }
}

type Reply = Frame;

fn err(msg: impl Into<String>) -> Reply {
    Frame::error(msg)
}

fn wrong_args(cmd: &str) -> Reply {
    err(format!("ERR wrong number of arguments for '{cmd}' command"))
}

fn syntax_error() -> Reply {
    err("ERR syntax error")
}

fn not_integer() -> Reply {
    err("ERR value is not an integer or out of range")
}

fn db_error(e: crate::Error) -> Reply {
    err(format!("ERR {e}"))
}

/// Parses a signed 64-bit integer the way Redis does: optional `-`, digits,
/// no `+`, no whitespace.
fn parse_i64(b: &[u8]) -> Option<i64> {
    let s = std::str::from_utf8(b).ok()?;
    if s.is_empty() || s.starts_with('+') || s.trim() != s {
        return None;
    }
    s.parse().ok()
}

impl Handler {
    /// Creates a handler. `port` is only used for `INFO`.
    pub fn new(db: Arc<Db>, port: u16) -> Self {
        Handler {
            db,
            stripes: (0..NUM_STRIPES).map(|_| Mutex::new(())).collect(),
            started: Instant::now(),
            port,
            counters: ServerCounters::default(),
        }
    }

    /// The underlying database.
    pub fn db(&self) -> &Arc<Db> {
        &self.db
    }

    fn stripe(key: &[u8]) -> usize {
        (crate::sstable::hash64(key) % NUM_STRIPES as u64) as usize
    }

    /// Locks the stripes covering `keys` in ascending order.
    fn lock_keys<'a>(&'a self, keys: &[&[u8]]) -> Vec<MutexGuard<'a, ()>> {
        let mut idx: Vec<usize> = keys.iter().map(|k| Self::stripe(k)).collect();
        idx.sort_unstable();
        idx.dedup();
        idx.into_iter().map(|i| self.stripes[i].lock()).collect()
    }

    /// Reads `key`, treating expired values as absent.
    fn read_live(&self, key: &[u8], now: u64) -> crate::Result<Option<StoredValue>> {
        Ok(self
            .db
            .get(key)?
            .map(StoredValue::decode)
            .filter(|v| !v.is_expired(now)))
    }

    /// Deletes `key` if it is (still) expired. Best effort.
    fn reap_expired(&self, key: &[u8]) {
        let _g = self.lock_keys(&[key]);
        if let Ok(Some(raw)) = self.db.get(key)
            && StoredValue::decode(raw).is_expired(now_ms())
        {
            let _ = self.db.delete(key);
        }
    }

    /// Executes one command. Returns the reply and whether the connection
    /// should be closed afterwards.
    pub fn execute(&self, args: &[Bytes]) -> (Reply, bool) {
        self.counters.total_commands.fetch_add(1, Ordering::Relaxed);
        let Some(name) = args.first() else {
            return (err("ERR empty command"), false);
        };
        let cmd = String::from_utf8_lossy(name).to_ascii_lowercase();
        let a = &args[1..];
        let reply = match cmd.as_str() {
            "ping" => match a {
                [] => Frame::Simple("PONG".into()),
                [msg] => Frame::Bulk(msg.clone()),
                _ => wrong_args(&cmd),
            },
            "echo" => match a {
                [msg] => Frame::Bulk(msg.clone()),
                _ => wrong_args(&cmd),
            },
            "quit" => return (Frame::ok(), true),
            "get" => match a {
                [key] => self.get(key),
                _ => wrong_args(&cmd),
            },
            "set" if a.len() >= 2 => self.set(&a[0], &a[1], &a[2..]),
            "mget" if !a.is_empty() => self.mget(a),
            "mset" if !a.is_empty() && a.len().is_multiple_of(2) => self.mset(a),
            "del" | "unlink" if !a.is_empty() => self.del(a),
            "exists" if !a.is_empty() => self.exists(a),
            "incr" | "decr" => match a {
                [key] => self.incr_by(key, if cmd == "incr" { 1 } else { -1 }),
                _ => wrong_args(&cmd),
            },
            "incrby" | "decrby" => match a {
                [key, delta] => match parse_i64(delta) {
                    Some(d) if cmd == "incrby" => self.incr_by(key, d),
                    Some(d) => match d.checked_neg() {
                        Some(n) => self.incr_by(key, n),
                        None => err("ERR decrement would overflow"),
                    },
                    None => not_integer(),
                },
                _ => wrong_args(&cmd),
            },
            "ttl" | "pttl" => match a {
                [key] => self.ttl(key, cmd == "pttl"),
                _ => wrong_args(&cmd),
            },
            "expire" | "pexpire" => match a {
                [key, t] => match parse_i64(t) {
                    Some(t) => self.expire(key, t, cmd == "pexpire"),
                    None => not_integer(),
                },
                _ => wrong_args(&cmd),
            },
            "persist" => match a {
                [key] => self.persist(key),
                _ => wrong_args(&cmd),
            },
            "keys" => match a {
                [pattern] => self.keys(pattern),
                _ => wrong_args(&cmd),
            },
            "range" if a.len() == 2 || a.len() == 4 => self.range(a),
            "dbsize" if a.is_empty() => self.dbsize(),
            "flushall" | "flushdb" if a.len() <= 1 => self.flushall(),
            "save" | "bgsave" if a.is_empty() => match self.db.flush() {
                Ok(()) => Frame::ok(),
                Err(e) => db_error(e),
            },
            "info" if a.len() <= 1 => Frame::Bulk(Bytes::from(self.info(a.first()))),
            "select" => match a {
                [db] if db.as_ref() == b"0" => Frame::ok(),
                [_] => err("ERR DB index is out of range"),
                _ => wrong_args(&cmd),
            },
            // Introspection that redis-cli / client libraries send on
            // connect. Answer with harmless empty replies.
            "command" => match a.first().map(|s| s.to_ascii_lowercase()) {
                Some(sub) if sub == b"count" => Frame::Integer(COMMANDS.len() as i64),
                _ => Frame::Array(vec![]),
            },
            "client" | "readonly" => Frame::ok(),
            "config" => Frame::Array(vec![]),
            "set" | "mget" | "mset" | "del" | "unlink" | "exists" | "range" | "dbsize"
            | "flushall" | "flushdb" | "save" | "bgsave" | "info" => wrong_args(&cmd),
            _ => {
                let preview: Vec<String> = a
                    .iter()
                    .take(3)
                    .map(|s| format!("'{}'", String::from_utf8_lossy(s)))
                    .collect();
                err(format!(
                    "ERR unknown command '{}', with args beginning with: {}",
                    String::from_utf8_lossy(name),
                    preview.join(" ")
                ))
            }
        };
        (reply, false)
    }

    fn get(&self, key: &[u8]) -> Reply {
        match self.db.get(key) {
            Ok(None) => Frame::Null,
            Ok(Some(raw)) => {
                let v = StoredValue::decode(raw);
                if v.is_expired(now_ms()) {
                    self.reap_expired(key);
                    Frame::Null
                } else {
                    Frame::Bulk(v.data)
                }
            }
            Err(e) => db_error(e),
        }
    }

    fn set(&self, key: &Bytes, value: &Bytes, opts: &[Bytes]) -> Reply {
        let (mut nx, mut xx, mut keep_ttl, mut get) = (false, false, false, false);
        let mut ttl_ms: Option<i64> = None;
        let mut i = 0;
        while i < opts.len() {
            let o = opts[i].to_ascii_uppercase();
            match o.as_slice() {
                b"NX" if !xx => nx = true,
                b"XX" if !nx => xx = true,
                b"GET" => get = true,
                b"KEEPTTL" if ttl_ms.is_none() => keep_ttl = true,
                b"EX" | b"PX" if ttl_ms.is_none() && !keep_ttl => {
                    let Some(n) = opts.get(i + 1).and_then(|n| parse_i64(n)) else {
                        return if opts.get(i + 1).is_some() {
                            not_integer()
                        } else {
                            syntax_error()
                        };
                    };
                    let ms = if o.as_slice() == b"EX" {
                        n.checked_mul(1000)
                    } else {
                        Some(n)
                    };
                    match ms {
                        Some(ms) if ms > 0 => ttl_ms = Some(ms),
                        _ => return err("ERR invalid expire time in 'set' command"),
                    }
                    i += 1;
                }
                _ => return syntax_error(),
            }
            i += 1;
        }

        let now = now_ms();
        let _g = self.lock_keys(&[key]);
        let old = if nx || xx || keep_ttl || get {
            match self.read_live(key, now) {
                Ok(v) => v,
                Err(e) => return db_error(e),
            }
        } else {
            None
        };
        let old_reply = || match &old {
            Some(v) => Frame::Bulk(v.data.clone()),
            None => Frame::Null,
        };
        if (nx && old.is_some()) || (xx && old.is_none()) {
            return if get { old_reply() } else { Frame::Null };
        }
        let expire_at = match ttl_ms {
            Some(ms) => Some(now.saturating_add(ms as u64)),
            None if keep_ttl => old.as_ref().and_then(|v| v.expire_at_ms),
            None => None,
        };
        match self.db.put(key, StoredValue::encode(value, expire_at)) {
            Ok(()) if get => old_reply(),
            Ok(()) => Frame::ok(),
            Err(e) => db_error(e),
        }
    }

    fn mget(&self, keys: &[Bytes]) -> Reply {
        let now = now_ms();
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            match self.read_live(k, now) {
                Ok(Some(v)) => out.push(Frame::Bulk(v.data)),
                Ok(None) => out.push(Frame::Null),
                Err(e) => return db_error(e),
            }
        }
        Frame::Array(out)
    }

    fn mset(&self, kv: &[Bytes]) -> Reply {
        let keys: Vec<&[u8]> = kv.iter().step_by(2).map(|k| k.as_ref()).collect();
        let _g = self.lock_keys(&keys);
        let mut batch = WriteBatch::new();
        for [key, value] in kv.as_chunks::<2>().0 {
            batch.put(key.clone(), StoredValue::encode(value, None));
        }
        match self.db.write(&batch) {
            Ok(()) => Frame::ok(),
            Err(e) => db_error(e),
        }
    }

    fn del(&self, keys: &[Bytes]) -> Reply {
        let mut unique: Vec<&[u8]> = keys.iter().map(|k| k.as_ref()).collect();
        unique.sort_unstable();
        unique.dedup();
        let _g = self.lock_keys(&unique);
        let now = now_ms();
        let mut count = 0;
        let mut batch = WriteBatch::new();
        for k in &unique {
            match self.read_live(k, now) {
                Ok(Some(_)) => count += 1,
                Ok(None) => {}
                Err(e) => return db_error(e),
            }
            batch.delete(Bytes::copy_from_slice(k));
        }
        match self.db.write(&batch) {
            Ok(()) => Frame::Integer(count),
            Err(e) => db_error(e),
        }
    }

    fn exists(&self, keys: &[Bytes]) -> Reply {
        let now = now_ms();
        let mut count = 0;
        for k in keys {
            match self.read_live(k, now) {
                Ok(Some(_)) => count += 1,
                Ok(None) => {}
                Err(e) => return db_error(e),
            }
        }
        Frame::Integer(count)
    }

    fn incr_by(&self, key: &[u8], delta: i64) -> Reply {
        let _g = self.lock_keys(&[key]);
        let old = match self.read_live(key, now_ms()) {
            Ok(v) => v,
            Err(e) => return db_error(e),
        };
        let (current, expire_at) = match &old {
            None => (0, None),
            Some(v) => match parse_i64(&v.data) {
                Some(n) => (n, v.expire_at_ms),
                None => return not_integer(),
            },
        };
        let Some(next) = current.checked_add(delta) else {
            return err("ERR increment or decrement would overflow");
        };
        let encoded = StoredValue::encode(next.to_string().as_bytes(), expire_at);
        match self.db.put(key, encoded) {
            Ok(()) => Frame::Integer(next),
            Err(e) => db_error(e),
        }
    }

    fn ttl(&self, key: &[u8], millis: bool) -> Reply {
        let now = now_ms();
        match self.read_live(key, now) {
            Ok(None) => Frame::Integer(-2),
            Ok(Some(StoredValue {
                expire_at_ms: None, ..
            })) => Frame::Integer(-1),
            Ok(Some(StoredValue {
                expire_at_ms: Some(at),
                ..
            })) => {
                let left = at.saturating_sub(now);
                let v = if millis { left } else { (left + 500) / 1000 };
                Frame::Integer(v as i64)
            }
            Err(e) => db_error(e),
        }
    }

    fn expire(&self, key: &[u8], t: i64, millis: bool) -> Reply {
        let _g = self.lock_keys(&[key]);
        let now = now_ms();
        let old = match self.read_live(key, now) {
            Ok(Some(v)) => v,
            Ok(None) => return Frame::Integer(0),
            Err(e) => return db_error(e),
        };
        let ms = if millis { Some(t) } else { t.checked_mul(1000) };
        let Some(ms) = ms else {
            return err("ERR invalid expire time in 'expire' command");
        };
        let result = if ms <= 0 {
            self.db.delete(key)
        } else {
            let at = now.saturating_add(ms as u64);
            self.db.put(key, StoredValue::encode(&old.data, Some(at)))
        };
        match result {
            Ok(()) => Frame::Integer(1),
            Err(e) => db_error(e),
        }
    }

    fn persist(&self, key: &[u8]) -> Reply {
        let _g = self.lock_keys(&[key]);
        match self.read_live(key, now_ms()) {
            Ok(Some(v)) if v.expire_at_ms.is_some() => {
                match self.db.put(key, StoredValue::encode(&v.data, None)) {
                    Ok(()) => Frame::Integer(1),
                    Err(e) => db_error(e),
                }
            }
            Ok(_) => Frame::Integer(0),
            Err(e) => db_error(e),
        }
    }

    /// Visits live keys in `[start, end)` (`None` = unbounded), stopping
    /// when `f` returns `false`.
    fn for_each_live(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        mut f: impl FnMut(Bytes, StoredValue) -> bool,
    ) -> crate::Result<()> {
        use std::ops::Bound;
        let lo = start.map_or(Bound::Unbounded, Bound::Included);
        let hi = end.map_or(Bound::Unbounded, Bound::Excluded);
        let now = now_ms();
        for item in self.db.scan::<[u8], _>((lo, hi)) {
            let (k, raw) = item?;
            let v = StoredValue::decode(raw);
            if v.is_expired(now) {
                continue;
            }
            if !f(k, v) {
                break;
            }
        }
        Ok(())
    }

    fn keys(&self, pattern: &[u8]) -> Reply {
        let prefix = literal_prefix(pattern);
        let end = prefix_upper_bound(&prefix);
        let mut out = Vec::new();
        let start = (!prefix.is_empty()).then_some(prefix.as_slice());
        let res = self.for_each_live(start, end.as_deref(), |k, _| {
            if glob_match(pattern, &k) {
                out.push(Frame::Bulk(k));
            }
            true
        });
        match res {
            Ok(()) => Frame::Array(out),
            Err(e) => db_error(e),
        }
    }

    /// `RANGE start end [LIMIT n]`: live pairs with `start <= key < end`
    /// as a flat `[k1, v1, k2, v2, ...]` array. `-` and `+` mean unbounded.
    fn range(&self, a: &[Bytes]) -> Reply {
        let bound = |b: &Bytes, open: &[u8]| (b.as_ref() != open).then(|| b.clone());
        let start = bound(&a[0], b"-");
        let end = bound(&a[1], b"+");
        let limit = if a.len() == 4 {
            if !a[2].eq_ignore_ascii_case(b"LIMIT") {
                return syntax_error();
            }
            match parse_i64(&a[3]) {
                Some(n) if n >= 0 => n as usize,
                _ => return err("ERR LIMIT must be a non-negative integer"),
            }
        } else {
            usize::MAX
        };
        if limit == 0 {
            return Frame::Array(vec![]);
        }
        if let (Some(s), Some(e)) = (&start, &end)
            && s >= e
        {
            return Frame::Array(vec![]);
        }
        let mut out = Vec::new();
        let mut n = 0usize;
        let res = self.for_each_live(start.as_deref(), end.as_deref(), |k, v| {
            out.push(Frame::Bulk(k));
            out.push(Frame::Bulk(v.data));
            n += 1;
            n < limit
        });
        match res {
            Ok(()) => Frame::Array(out),
            Err(e) => db_error(e),
        }
    }

    fn dbsize(&self) -> Reply {
        let mut n = 0i64;
        match self.for_each_live(None, None, |_, _| {
            n += 1;
            true
        }) {
            Ok(()) => Frame::Integer(n),
            Err(e) => db_error(e),
        }
    }

    fn flushall(&self) -> Reply {
        // Deletes every key in bounded batches. Writes that race with
        // FLUSHALL may survive it (Redis would serialise them).
        let mut batch = WriteBatch::new();
        for item in self.db.iter() {
            let (k, _) = match item {
                Ok(kv) => kv,
                Err(e) => return db_error(e),
            };
            batch.delete(k);
            if batch.len() >= FLUSH_BATCH {
                if let Err(e) = self.db.write(&batch) {
                    return db_error(e);
                }
                batch.clear();
            }
        }
        match self.db.write(&batch) {
            Ok(()) => Frame::ok(),
            Err(e) => db_error(e),
        }
    }

    fn info(&self, section: Option<&Bytes>) -> String {
        let section = section
            .map(|s| String::from_utf8_lossy(s).to_ascii_lowercase())
            .unwrap_or_else(|| "default".into());
        let want = |name: &str| {
            matches!(section.as_str(), "default" | "all" | "everything") || section == name
        };
        let stats = self.db.stats();
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let c = &self.counters;
        let mut s = String::new();
        if want("server") {
            header(&mut s, "Server");
            kv(&mut s, "lsmkv_version", env!("CARGO_PKG_VERSION"));
            kv(&mut s, "redis_version", "7.0.0");
            kv(&mut s, "os", std::env::consts::OS);
            kv(&mut s, "arch_bits", usize::BITS);
            kv(&mut s, "process_id", std::process::id());
            kv(&mut s, "tcp_port", self.port);
            kv(
                &mut s,
                "uptime_in_seconds",
                self.started.elapsed().as_secs(),
            );
        }
        if want("clients") {
            header(&mut s, "Clients");
            kv(&mut s, "connected_clients", load(&c.connected_clients));
        }
        if want("stats") {
            header(&mut s, "Stats");
            kv(
                &mut s,
                "total_connections_received",
                load(&c.total_connections),
            );
            kv(&mut s, "total_commands_processed", load(&c.total_commands));
        }
        if want("storage") {
            header(&mut s, "Storage");
            kv(&mut s, "data_dir", self.db.path().display());
            kv(&mut s, "memtable_bytes", stats.memtable_bytes);
            kv(&mut s, "immutable_memtables", stats.immutable_memtables);
            kv(&mut s, "sstable_files", stats.total_files());
            kv(&mut s, "sstable_bytes", stats.total_bytes());
            for l in stats.levels.iter().filter(|l| l.files > 0) {
                kv(
                    &mut s,
                    &format!("level{}", l.level),
                    format_args!("files={},bytes={},score={:.2}", l.files, l.bytes, l.score),
                );
            }
            kv(&mut s, "user_bytes_written", stats.user_bytes_written);
            kv(&mut s, "wal_bytes_written", stats.wal_bytes_written);
            kv(&mut s, "flushes", stats.flushes);
            kv(&mut s, "compactions", stats.compactions);
            kv(&mut s, "trivial_moves", stats.trivial_moves);
            kv(&mut s, "write_stalls", stats.write_stalls);
            kv(
                &mut s,
                "write_amplification",
                format_args!("{:.2}", stats.write_amplification()),
            );
        }
        if want("keyspace") {
            header(&mut s, "Keyspace");
            kv(
                &mut s,
                "db0",
                format_args!("approx_entries={}", self.db.approximate_num_entries()),
            );
        }
        s
    }
}

fn header(s: &mut String, name: &str) {
    if !s.is_empty() {
        s.push_str("\r\n");
    }
    s.push_str("# ");
    s.push_str(name);
    s.push_str("\r\n");
}

fn kv(s: &mut String, key: &str, value: impl std::fmt::Display) {
    use std::fmt::Write;
    let _ = write!(s, "{key}:{value}\r\n");
}

/// Commands understood by the server (for `COMMAND COUNT` and docs).
pub const COMMANDS: &[&str] = &[
    "PING", "ECHO", "QUIT", "GET", "SET", "MGET", "MSET", "DEL", "UNLINK", "EXISTS", "INCR",
    "DECR", "INCRBY", "DECRBY", "TTL", "PTTL", "EXPIRE", "PEXPIRE", "PERSIST", "KEYS", "RANGE",
    "DBSIZE", "FLUSHALL", "FLUSHDB", "SAVE", "BGSAVE", "INFO", "SELECT", "COMMAND", "CLIENT",
    "CONFIG",
];

#[cfg(test)]
mod tests {
    use super::*;

    fn handler() -> (tempfile::TempDir, Handler) {
        let dir = tempfile::tempdir().unwrap();
        let opts = crate::Options {
            background_compaction: false,
            ..Default::default()
        };
        let db = Arc::new(Db::open(dir.path(), opts).unwrap());
        (dir, Handler::new(db, 0))
    }

    fn run(h: &Handler, cmd: &str) -> Frame {
        let args: Vec<Bytes> = super::super::resp::split_args(cmd.as_bytes())
            .unwrap()
            .into_iter()
            .map(Bytes::from)
            .collect();
        h.execute(&args).0
    }

    fn bulk(s: &str) -> Frame {
        Frame::Bulk(Bytes::copy_from_slice(s.as_bytes()))
    }

    #[test]
    fn strings_and_counters() {
        let (_d, h) = handler();
        assert_eq!(run(&h, "PING"), Frame::Simple("PONG".into()));
        assert_eq!(run(&h, "SET k v"), Frame::ok());
        assert_eq!(run(&h, "get k"), bulk("v"));
        assert_eq!(run(&h, "GET missing"), Frame::Null);
        assert_eq!(run(&h, "SET k v2 NX"), Frame::Null);
        assert_eq!(run(&h, "SET new v XX"), Frame::Null);
        assert_eq!(run(&h, "SET k v3 XX GET"), bulk("v"));
        assert_eq!(run(&h, "GET k"), bulk("v3"));
        assert_eq!(run(&h, "INCR n"), Frame::Integer(1));
        assert_eq!(run(&h, "INCRBY n 41"), Frame::Integer(42));
        assert_eq!(run(&h, "DECR n"), Frame::Integer(41));
        assert_eq!(run(&h, "INCR k"), not_integer());
        assert_eq!(run(&h, "SET big 9223372036854775807"), Frame::ok());
        assert!(matches!(run(&h, "INCR big"), Frame::Error(_)));
        assert_eq!(run(&h, "EXISTS k n missing k"), Frame::Integer(3));
        assert_eq!(run(&h, "DEL k k missing"), Frame::Integer(1));
        assert_eq!(run(&h, "MSET a 1 b 2"), Frame::ok());
        assert_eq!(
            run(&h, "MGET a b zz"),
            Frame::Array(vec![bulk("1"), bulk("2"), Frame::Null])
        );
    }

    #[test]
    fn expiry() {
        let (_d, h) = handler();
        assert_eq!(run(&h, "SET t v PX 30"), Frame::ok());
        assert_eq!(run(&h, "TTL nope"), Frame::Integer(-2));
        assert!(matches!(run(&h, "PTTL t"), Frame::Integer(n) if n > 0 && n <= 30));
        assert_eq!(run(&h, "SET p v"), Frame::ok());
        assert_eq!(run(&h, "TTL p"), Frame::Integer(-1));
        assert_eq!(run(&h, "EXPIRE p 100"), Frame::Integer(1));
        assert!(matches!(run(&h, "TTL p"), Frame::Integer(100)));
        assert_eq!(run(&h, "PERSIST p"), Frame::Integer(1));
        assert_eq!(run(&h, "TTL p"), Frame::Integer(-1));
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert_eq!(run(&h, "GET t"), Frame::Null);
        assert_eq!(run(&h, "EXISTS t"), Frame::Integer(0));
        assert_eq!(run(&h, "DBSIZE"), Frame::Integer(1));
        assert_eq!(
            run(&h, "SET x v EX 0"),
            err("ERR invalid expire time in 'set' command")
        );
        assert_eq!(run(&h, "SET x v EX 10 PX 10"), syntax_error());
        assert_eq!(run(&h, "SET x v EX"), syntax_error());
        assert_eq!(run(&h, "SET x v EX abc"), not_integer());
    }

    #[test]
    fn keys_range_dbsize_flushall() {
        let (_d, h) = handler();
        for k in ["user:1", "user:2", "user:10", "order:1", "u"] {
            assert_eq!(run(&h, &format!("SET {k} val-{k}")), Frame::ok());
        }
        assert_eq!(
            run(&h, "KEYS user:?"),
            Frame::Array(vec![bulk("user:1"), bulk("user:2")])
        );
        assert_eq!(
            run(&h, "KEYS *:1*"),
            Frame::Array(vec![bulk("order:1"), bulk("user:1"), bulk("user:10")])
        );
        assert_eq!(
            run(&h, "RANGE user: user:2"),
            Frame::Array(vec![
                bulk("user:1"),
                bulk("val-user:1"),
                bulk("user:10"),
                bulk("val-user:10")
            ])
        );
        assert_eq!(
            run(&h, "RANGE - + LIMIT 1"),
            Frame::Array(vec![bulk("order:1"), bulk("val-order:1")])
        );
        assert_eq!(run(&h, "RANGE z a"), Frame::Array(vec![]));
        assert_eq!(
            run(&h, "RANGE a b LIMIT x"),
            err("ERR LIMIT must be a non-negative integer")
        );
        assert_eq!(run(&h, "DBSIZE"), Frame::Integer(5));
        assert_eq!(run(&h, "FLUSHALL"), Frame::ok());
        assert_eq!(run(&h, "DBSIZE"), Frame::Integer(0));
    }

    #[test]
    fn errors_and_misc() {
        let (_d, h) = handler();
        assert!(matches!(run(&h, "GET"), Frame::Error(e) if e.contains("wrong number")));
        assert!(matches!(run(&h, "SET k"), Frame::Error(e) if e.contains("wrong number")));
        assert!(matches!(run(&h, "MSET a"), Frame::Error(e) if e.contains("wrong number")));
        assert!(matches!(run(&h, "NOPE x"), Frame::Error(e) if e.contains("unknown command")));
        assert_eq!(run(&h, "SET k v BOGUS"), syntax_error());
        assert_eq!(run(&h, "SELECT 0"), Frame::ok());
        assert!(matches!(run(&h, "SELECT 1"), Frame::Error(_)));
        assert_eq!(run(&h, "ECHO hi"), bulk("hi"));
        assert!(matches!(run(&h, "INFO"), Frame::Bulk(b) if b.starts_with(b"# Server")));
        assert!(matches!(run(&h, "INFO storage"), Frame::Bulk(b) if b.starts_with(b"# Storage")));
        assert_eq!(
            h.execute(&[Bytes::from_static(b"QUIT")]),
            (Frame::ok(), true)
        );
        assert_eq!(run(&h, "SAVE"), Frame::ok());
    }

    #[test]
    fn integer_parsing_matches_redis() {
        assert_eq!(parse_i64(b"-12"), Some(-12));
        assert_eq!(parse_i64(b"+12"), None);
        assert_eq!(parse_i64(b" 1"), None);
        assert_eq!(parse_i64(b""), None);
        assert_eq!(parse_i64(b"99999999999999999999"), None);
    }
}
