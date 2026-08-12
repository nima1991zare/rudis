//! In-memory key-value storage.
//!
//! Phase 2: the store is split into [`NUM_SHARDS`] independent
//! `RwLock<HashMap>` shards. Each key hashes to exactly one shard, so
//! writes to different keys almost never contend on the same lock.
//!
//! [`SingleLockStore`] is kept as the naive baseline; the criterion benchmark
//! in `benches/store_bench.rs` compares the two under thread contention.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use bytes::Bytes;

/// Number of independent shards. A power of two keeps the modulo cheap and
/// 16 comfortably exceeds typical core counts.
pub const NUM_SHARDS: usize = 16;

/// Acquire a read guard, recovering from lock poisoning (a panicked holder
/// cannot leave the map logically inconsistent here, since every critical
/// section is a single map operation).
fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}

type Shard = RwLock<HashMap<String, Bytes>>;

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

    pub fn get(&self, key: &str) -> Option<Bytes> {
        read(self.shard(key)).get(key).cloned()
    }

    pub fn set(&self, key: String, value: Bytes) {
        write(self.shard(&key)).insert(key, value);
    }

    /// Removes the given keys, returning how many existed. Each key locks
    /// only its own shard.
    pub fn del(&self, keys: &[String]) -> i64 {
        keys.iter()
            .filter(|k| write(self.shard(k)).remove(*k).is_some())
            .count() as i64
    }

    /// Counts how many of the given keys exist (duplicates counted twice,
    /// matching Redis semantics).
    pub fn exists(&self, keys: &[String]) -> i64 {
        keys.iter()
            .filter(|k| read(self.shard(k)).contains_key(*k))
            .count() as i64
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

    pub fn del(&self, keys: &[String]) -> i64 {
        let mut map = write(&self.map);
        keys.iter().filter(|k| map.remove(*k).is_some()).count() as i64
    }

    pub fn exists(&self, keys: &[String]) -> i64 {
        let map = read(&self.map);
        keys.iter().filter(|k| map.contains_key(*k)).count() as i64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_then_get() {
        let store = Store::new();
        store.set("k".into(), Bytes::from_static(b"v"));
        assert_eq!(store.get("k"), Some(Bytes::from_static(b"v")));
        assert_eq!(store.get("missing"), None);
    }

    #[test]
    fn set_overwrites() {
        let store = Store::new();
        store.set("k".into(), Bytes::from_static(b"a"));
        store.set("k".into(), Bytes::from_static(b"b"));
        assert_eq!(store.get("k"), Some(Bytes::from_static(b"b")));
    }

    #[test]
    fn del_counts_removed_across_shards() {
        let store = Store::new();
        for i in 0..100 {
            store.set(format!("key-{i}"), Bytes::from_static(b"x"));
        }
        let keys: Vec<String> = (0..100).map(|i| format!("key-{i}")).collect();
        assert_eq!(store.del(&keys), 100);
        assert!(store.is_empty());
    }

    #[test]
    fn exists_counts_duplicates() {
        let store = Store::new();
        store.set("a".into(), Bytes::from_static(b"1"));
        let n = store.exists(&["a".into(), "a".into(), "nope".into()]);
        assert_eq!(n, 2);
    }

    #[test]
    fn keys_spread_over_multiple_shards() {
        // Sanity check: hashing 1000 keys must touch many shards, otherwise
        // sharding buys nothing.
        let mut used = [false; NUM_SHARDS];
        for i in 0..1000 {
            used[Store::shard_index(&format!("key-{i}"))] = true;
        }
        let count = used.iter().filter(|&&u| u).count();
        assert!(count >= NUM_SHARDS / 2, "only {count} shards used");
    }

    #[test]
    fn same_key_always_hits_same_shard() {
        assert_eq!(Store::shard_index("stable"), Store::shard_index("stable"));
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
                    store.set(format!("t{t}-k{i}"), Bytes::from_static(b"v"));
                }
            }));
        }
        for h in handles {
            h.join().expect("writer thread panicked");
        }
        assert_eq!(store.len(), 8 * 500);
    }
}
