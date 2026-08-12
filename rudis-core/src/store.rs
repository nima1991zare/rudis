//! In-memory key-value storage.
//!
//! The store is split into [`NUM_SHARDS`] independent `RwLock<HashMap>`
//! shards. Each key hashes to exactly one shard, so writes to different keys
//! almost never contend on the same lock.
//!
//! Expiration uses the same two mechanisms as Redis:
//! * **lazy** — every read checks the entry's deadline and treats expired
//!   entries as missing (removing them opportunistically);
//! * **active** — the server calls [`Store::sweep_expired`] every 100 ms from
//!   a background task.
//!
//! [`SingleLockStore`] is kept as the naive baseline; the criterion benchmark
//! in `benches/store_bench.rs` compares the two under thread contention.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;

use crate::error::StoreError;

/// Number of independent shards. A power of two keeps the modulo cheap and
/// 16 comfortably exceeds typical core counts.
pub const NUM_SHARDS: usize = 16;

/// Milliseconds since the Unix epoch. Absolute timestamps (not `Instant`)
/// are used for expiration so deadlines survive AOF replay and snapshots.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The value stored at a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    String(Bytes),
    List(VecDeque<Bytes>),
}

/// A stored value plus its optional expiration deadline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub value: Value,
    /// Absolute deadline in ms since the Unix epoch; `None` = persistent.
    pub expires_at_ms: Option<u64>,
}

impl Entry {
    fn expired(&self, now: u64) -> bool {
        self.expires_at_ms.is_some_and(|at| at <= now)
    }
}

/// Result of a TTL query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ttl {
    /// Key does not exist (`TTL` returns -2).
    Missing,
    /// Key exists but has no expiration (`TTL` returns -1).
    Persistent,
    /// Key expires in this many milliseconds.
    ExpiresIn(u64),
}

/// Acquire a read guard, recovering from lock poisoning (a panicked holder
/// cannot leave the map logically inconsistent here, since every critical
/// section is a handful of map operations with no unwinding in between).
fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}

type Shard = RwLock<HashMap<String, Entry>>;

/// Removes `key` if its entry is expired, then returns a live mutable ref.
fn live_mut<'a>(
    map: &'a mut HashMap<String, Entry>,
    key: &str,
    now: u64,
) -> Option<&'a mut Entry> {
    if map.get(key).is_some_and(|e| e.expired(now)) {
        map.remove(key);
    }
    map.get_mut(key)
}

/// A thread-safe, sharded in-memory key-value store.
#[derive(Debug)]
pub struct Store {
    shards: Vec<Shard>,
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

impl Store {
    pub fn new() -> Self {
        Self {
            shards: (0..NUM_SHARDS).map(|_| RwLock::new(HashMap::new())).collect(),
        }
    }

    /// Maps a key to its shard index.
    fn shard_index(key: &str) -> usize {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) % NUM_SHARDS
    }

    fn shard(&self, key: &str) -> &Shard {
        &self.shards[Self::shard_index(key)]
    }

    /// GET: returns the string value, `None` if missing/expired, or
    /// `WrongType` if the key holds a list.
    pub fn get(&self, key: &str) -> Result<Option<Bytes>, StoreError> {
        let now = now_ms();
        // Fast path under the read lock.
        {
            let map = read(self.shard(key));
            match map.get(key) {
                None => return Ok(None),
                Some(e) if e.expired(now) => {} // fall through to lazy removal
                Some(e) => {
                    return match &e.value {
                        Value::String(b) => Ok(Some(b.clone())),
                        _ => Err(StoreError::WrongType),
                    }
                }
            }
        }
        // Lazy expiration: upgrade to a write lock and re-check.
        let mut map = write(self.shard(key));
        if map.get(key).is_some_and(|e| e.expired(now)) {
            map.remove(key);
        }
        Ok(None)
    }

    /// SET: stores a string value, replacing any previous value and TTL.
    pub fn set(&self, key: String, value: Bytes, expires_at_ms: Option<u64>) {
        write(self.shard(&key)).insert(key, Entry { value: Value::String(value), expires_at_ms });
    }

    /// Restores a raw entry (used when loading snapshots).
    pub fn restore(&self, key: String, entry: Entry) {
        write(self.shard(&key)).insert(key, entry);
    }

    /// Removes the given keys, returning how many existed (and were live).
    pub fn del(&self, keys: &[String]) -> i64 {
        let now = now_ms();
        keys.iter()
            .filter(|k| {
                let mut map = write(self.shard(k));
                match map.remove(*k) {
                    Some(e) => !e.expired(now),
                    None => false,
                }
            })
            .count() as i64
    }

    /// Counts how many of the given keys exist (duplicates counted twice,
    /// matching Redis semantics). Expired keys count as missing.
    pub fn exists(&self, keys: &[String]) -> i64 {
        let now = now_ms();
        keys.iter()
            .filter(|k| read(self.shard(k)).get(*k).is_some_and(|e| !e.expired(now)))
            .count() as i64
    }

    /// INCRBY / DECRBY: atomically adds `delta` to the integer stored at
    /// `key` (initialising to 0 when missing). The TTL is preserved.
    pub fn incr_by(&self, key: &str, delta: i64) -> Result<i64, StoreError> {
        let now = now_ms();
        let mut map = write(self.shard(key));
        match live_mut(&mut map, key, now) {
            None => {
                map.insert(
                    key.to_string(),
                    Entry {
                        value: Value::String(Bytes::from(delta.to_string())),
                        expires_at_ms: None,
                    },
                );
                Ok(delta)
            }
            Some(entry) => {
                let Value::String(raw) = &entry.value else {
                    return Err(StoreError::WrongType);
                };
                let current = std::str::from_utf8(raw)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or(StoreError::NotAnInteger)?;
                let next = current.checked_add(delta).ok_or(StoreError::Overflow)?;
                entry.value = Value::String(Bytes::from(next.to_string()));
                Ok(next)
            }
        }
    }

    /// TTL query in milliseconds.
    pub fn ttl_ms(&self, key: &str) -> Ttl {
        let now = now_ms();
        let map = read(self.shard(key));
        match map.get(key) {
            None => Ttl::Missing,
            Some(e) if e.expired(now) => Ttl::Missing,
            Some(Entry { expires_at_ms: None, .. }) => Ttl::Persistent,
            Some(Entry { expires_at_ms: Some(at), .. }) => Ttl::ExpiresIn(at - now),
        }
    }

    /// Sets an absolute expiration deadline. Returns `false` if the key does
    /// not exist. A deadline in the past deletes the key immediately (and
    /// returns `true`), matching `EXPIRE` semantics.
    pub fn expire_at(&self, key: &str, at_ms: u64) -> bool {
        let now = now_ms();
        let mut map = write(self.shard(key));
        match live_mut(&mut map, key, now) {
            None => false,
            Some(entry) => {
                if at_ms <= now {
                    map.remove(key);
                } else {
                    entry.expires_at_ms = Some(at_ms);
                }
                true
            }
        }
    }

    /// LPUSH / RPUSH: prepends or appends values, creating the list if
    /// needed. Returns the new list length.
    pub fn push(&self, key: &str, values: Vec<Bytes>, front: bool) -> Result<i64, StoreError> {
        let now = now_ms();
        let mut map = write(self.shard(key));
        if map.get(key).is_some_and(|e| e.expired(now)) {
            map.remove(key);
        }
        let entry = map
            .entry(key.to_string())
            .or_insert_with(|| Entry { value: Value::List(VecDeque::new()), expires_at_ms: None });
        let Value::List(list) = &mut entry.value else {
            return Err(StoreError::WrongType);
        };
        for v in values {
            if front {
                list.push_front(v);
            } else {
                list.push_back(v);
            }
        }
        Ok(list.len() as i64)
    }

    /// LRANGE with Redis index semantics: negative indices count from the
    /// tail, out-of-range indices are clamped, inverted ranges are empty.
    pub fn lrange(&self, key: &str, start: i64, stop: i64) -> Result<Vec<Bytes>, StoreError> {
        let now = now_ms();
        let map = read(self.shard(key));
        let entry = match map.get(key) {
            None => return Ok(Vec::new()),
            Some(e) if e.expired(now) => return Ok(Vec::new()),
            Some(e) => e,
        };
        let Value::List(list) = &entry.value else {
            return Err(StoreError::WrongType);
        };

        let len = list.len() as i64;
        let mut start = if start < 0 { len + start } else { start };
        let mut stop = if stop < 0 { len + stop } else { stop };
        if start < 0 {
            start = 0;
        }
        if stop >= len {
            stop = len - 1;
        }
        if len == 0 || start > stop || start >= len {
            return Ok(Vec::new());
        }
        Ok(list
            .iter()
            .skip(start as usize)
            .take((stop - start + 1) as usize)
            .cloned()
            .collect())
    }

    /// Active expiration: removes every expired entry. Called from the
    /// server's background sweeper every 100 ms. Returns the removed count.
    pub fn sweep_expired(&self) -> usize {
        let now = now_ms();
        let mut removed = 0;
        for shard in &self.shards {
            let mut map = write(shard);
            let before = map.len();
            map.retain(|_, e| !e.expired(now));
            removed += before - map.len();
        }
        removed
    }

    /// Clones all live entries, shard by shard (used by BGSAVE snapshots).
    /// Only one shard is read-locked at a time, so writers stay unblocked.
    pub fn dump(&self) -> Vec<(String, Entry)> {
        let now = now_ms();
        let mut out = Vec::new();
        for shard in &self.shards {
            let map = read(shard);
            out.extend(
                map.iter()
                    .filter(|(_, e)| !e.expired(now))
                    .map(|(k, e)| (k.clone(), e.clone())),
            );
        }
        out
    }

    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| read(s).len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The Phase 1 baseline: one big lock around the whole map. Every write
/// blocks all other clients. Kept for benchmarking against [`Store`].
#[derive(Debug, Default)]
pub struct SingleLockStore {
    map: RwLock<HashMap<String, Bytes>>,
}

impl SingleLockStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &str) -> Option<Bytes> {
        read(&self.map).get(key).cloned()
    }

    pub fn set(&self, key: String, value: Bytes) {
        write(&self.map).insert(key, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_then_get() {
        let store = Store::new();
        store.set("k".into(), Bytes::from_static(b"v"), None);
        assert_eq!(store.get("k"), Ok(Some(Bytes::from_static(b"v"))));
        assert_eq!(store.get("missing"), Ok(None));
    }

    #[test]
    fn del_counts_removed_across_shards() {
        let store = Store::new();
        for i in 0..100 {
            store.set(format!("key-{i}"), Bytes::from_static(b"x"), None);
        }
        let keys: Vec<String> = (0..100).map(|i| format!("key-{i}")).collect();
        assert_eq!(store.del(&keys), 100);
        assert!(store.is_empty());
    }

    #[test]
    fn keys_spread_over_multiple_shards() {
        let mut used = [false; NUM_SHARDS];
        for i in 0..1000 {
            used[Store::shard_index(&format!("key-{i}"))] = true;
        }
        let count = used.iter().filter(|&&u| u).count();
        assert!(count >= NUM_SHARDS / 2, "only {count} shards used");
    }

    #[test]
    fn concurrent_writers_do_not_lose_data() {
        use std::sync::Arc;
        let store = Arc::new(Store::new());
        let mut handles = Vec::new();
        for t in 0..8 {
            let store = Arc::clone(&store);
            handles.push(std::thread::spawn(move || {
                for i in 0..500 {
                    store.set(format!("t{t}-k{i}"), Bytes::from_static(b"v"), None);
                }
            }));
        }
        for h in handles {
            h.join().expect("writer thread panicked");
        }
        assert_eq!(store.len(), 8 * 500);
    }

    // ---- expiration ----

    #[test]
    fn expired_key_reads_as_missing() {
        let store = Store::new();
        store.set("k".into(), Bytes::from_static(b"v"), Some(now_ms() - 1));
        assert_eq!(store.get("k"), Ok(None));
        assert_eq!(store.exists(&["k".into()]), 0);
        assert_eq!(store.ttl_ms("k"), Ttl::Missing);
    }

    #[test]
    fn live_key_with_deadline_reports_ttl() {
        let store = Store::new();
        store.set("k".into(), Bytes::from_static(b"v"), Some(now_ms() + 10_000));
        match store.ttl_ms("k") {
            Ttl::ExpiresIn(ms) => assert!(ms > 9_000 && ms <= 10_000, "ttl was {ms}"),
            other => panic!("expected ExpiresIn, got {other:?}"),
        }
        assert_eq!(store.get("k"), Ok(Some(Bytes::from_static(b"v"))));
    }

    #[test]
    fn key_without_deadline_is_persistent() {
        let store = Store::new();
        store.set("k".into(), Bytes::from_static(b"v"), None);
        assert_eq!(store.ttl_ms("k"), Ttl::Persistent);
    }

    #[test]
    fn expire_at_sets_and_deletes() {
        let store = Store::new();
        assert!(!store.expire_at("missing", now_ms() + 1000));

        store.set("k".into(), Bytes::from_static(b"v"), None);
        assert!(store.expire_at("k", now_ms() + 10_000));
        assert!(matches!(store.ttl_ms("k"), Ttl::ExpiresIn(_)));

        // Past deadline deletes immediately.
        assert!(store.expire_at("k", now_ms().saturating_sub(5)));
        assert_eq!(store.get("k"), Ok(None));
    }

    #[test]
    fn sweep_removes_expired_entries() {
        let store = Store::new();
        for i in 0..50 {
            store.set(format!("dead-{i}"), Bytes::from_static(b"x"), Some(now_ms() - 1));
        }
        for i in 0..50 {
            store.set(format!("live-{i}"), Bytes::from_static(b"x"), None);
        }
        let removed = store.sweep_expired();
        assert_eq!(removed, 50);
        assert_eq!(store.len(), 50);
    }

    // ---- counters ----

    #[test]
    fn incr_initialises_missing_key() {
        let store = Store::new();
        assert_eq!(store.incr_by("n", 1), Ok(1));
        assert_eq!(store.incr_by("n", 1), Ok(2));
        assert_eq!(store.incr_by("n", -3), Ok(-1));
        assert_eq!(store.get("n"), Ok(Some(Bytes::from_static(b"-1"))));
    }

    #[test]
    fn incr_preserves_ttl() {
        let store = Store::new();
        store.set("n".into(), Bytes::from_static(b"5"), Some(now_ms() + 60_000));
        assert_eq!(store.incr_by("n", 1), Ok(6));
        assert!(matches!(store.ttl_ms("n"), Ttl::ExpiresIn(_)));
    }

    #[test]
    fn incr_rejects_non_integers() {
        let store = Store::new();
        store.set("s".into(), Bytes::from_static(b"hello"), None);
        assert_eq!(store.incr_by("s", 1), Err(StoreError::NotAnInteger));

        store.set("f".into(), Bytes::from_static(b"1.5"), None);
        assert_eq!(store.incr_by("f", 1), Err(StoreError::NotAnInteger));
    }

    #[test]
    fn incr_detects_overflow() {
        let store = Store::new();
        store.set("n".into(), Bytes::from(i64::MAX.to_string()), None);
        assert_eq!(store.incr_by("n", 1), Err(StoreError::Overflow));
    }

    // ---- lists ----

    #[test]
    fn lpush_prepends_rpush_appends() {
        let store = Store::new();
        assert_eq!(store.push("l", vec![Bytes::from_static(b"b")], true), Ok(1));
        assert_eq!(store.push("l", vec![Bytes::from_static(b"a")], true), Ok(2));
        assert_eq!(store.push("l", vec![Bytes::from_static(b"c")], false), Ok(3));
        assert_eq!(
            store.lrange("l", 0, -1),
            Ok(vec![
                Bytes::from_static(b"a"),
                Bytes::from_static(b"b"),
                Bytes::from_static(b"c"),
            ])
        );
    }

    #[test]
    fn lrange_index_semantics() {
        let store = Store::new();
        let vals: Vec<Bytes> = (0..5).map(|i| Bytes::from(i.to_string())).collect();
        assert_eq!(store.push("l", vals, false), Ok(5));

        // Sub-range.
        assert_eq!(
            store.lrange("l", 1, 3),
            Ok(vec![
                Bytes::from_static(b"1"),
                Bytes::from_static(b"2"),
                Bytes::from_static(b"3"),
            ])
        );
        // Negative indices.
        assert_eq!(
            store.lrange("l", -2, -1),
            Ok(vec![Bytes::from_static(b"3"), Bytes::from_static(b"4")])
        );
        // Clamped past the end.
        assert_eq!(store.lrange("l", 3, 100), Ok(vec![
            Bytes::from_static(b"3"),
            Bytes::from_static(b"4"),
        ]));
        // Inverted range is empty.
        assert_eq!(store.lrange("l", 3, 1), Ok(vec![]));
        // Missing key is empty.
        assert_eq!(store.lrange("nope", 0, -1), Ok(vec![]));
    }

    #[test]
    fn type_errors_between_strings_and_lists() {
        let store = Store::new();
        store.set("s".into(), Bytes::from_static(b"v"), None);
        assert_eq!(
            store.push("s", vec![Bytes::from_static(b"x")], false),
            Err(StoreError::WrongType)
        );

        store.push("l", vec![Bytes::from_static(b"x")], false).expect("push");
        assert_eq!(store.get("l"), Err(StoreError::WrongType));
        assert_eq!(store.incr_by("l", 1), Err(StoreError::WrongType));
    }
}
