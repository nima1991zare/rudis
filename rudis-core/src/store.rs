//! In-memory key-value storage.
//!
//! Phase 1: a single `HashMap<String, Bytes>` behind one `RwLock`.

use std::collections::HashMap;
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use bytes::Bytes;

/// Acquire a read guard, recovering from lock poisoning (a panicked writer
/// cannot leave the map in a logically inconsistent state here, since every
/// critical section is a single map operation).
fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}

/// A thread-safe in-memory key-value store.
#[derive(Debug, Default)]
pub struct Store {
    map: RwLock<HashMap<String, Bytes>>,
}

impl Store {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &str) -> Option<Bytes> {
        read(&self.map).get(key).cloned()
    }

    pub fn set(&self, key: String, value: Bytes) {
        write(&self.map).insert(key, value);
    }

    /// Removes the given keys, returning how many existed.
    pub fn del(&self, keys: &[String]) -> i64 {
        let mut map = write(&self.map);
        keys.iter().filter(|k| map.remove(*k).is_some()).count() as i64
    }

    /// Counts how many of the given keys exist (duplicates counted twice,
    /// matching Redis semantics).
    pub fn exists(&self, keys: &[String]) -> i64 {
        let map = read(&self.map);
        keys.iter().filter(|k| map.contains_key(*k)).count() as i64
    }

    pub fn len(&self) -> usize {
        read(&self.map).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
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
    fn del_counts_removed() {
        let store = Store::new();
        store.set("a".into(), Bytes::from_static(b"1"));
        store.set("b".into(), Bytes::from_static(b"2"));
        let removed = store.del(&["a".into(), "b".into(), "ghost".into()]);
        assert_eq!(removed, 2);
        assert!(store.is_empty());
    }

    #[test]
    fn exists_counts_duplicates() {
        let store = Store::new();
        store.set("a".into(), Bytes::from_static(b"1"));
        let n = store.exists(&["a".into(), "a".into(), "nope".into()]);
        assert_eq!(n, 2);
    }
}
