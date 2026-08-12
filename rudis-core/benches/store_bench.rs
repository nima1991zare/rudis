//! Benchmark: single global RwLock vs 16-shard storage under contention.
//!
//! Each measured iteration runs `THREADS` OS threads in parallel; every
//! thread performs one SET and one GET on a key drawn from a shared keyspace.
//! With a single lock, all writers serialize; with 16 shards, writers to
//! different keys proceed in parallel.
//!
//! Run with: `cargo bench -p rudis-core`

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, Bencher, Criterion, Throughput};
use rudis_core::store::{SingleLockStore, Store};

const THREADS: usize = 8;
const KEYSPACE: usize = 1024;
/// Ops each thread performs per measured criterion iteration. Large enough
/// that lock contention (not thread spawning) dominates the measurement.
const OPS_PER_ITER: usize = 4096;

/// Minimal store abstraction so both backends share one bench body.
trait Kv: Send + Sync + 'static {
    fn kv_set(&self, key: String, value: Bytes);
    fn kv_get(&self, key: &str) -> Option<Bytes>;
}

impl Kv for Store {
    fn kv_set(&self, key: String, value: Bytes) {
        self.set(key, value, None)
    }
    fn kv_get(&self, key: &str) -> Option<Bytes> {
        self.get(key).ok().flatten()
    }
}

impl Kv for SingleLockStore {
    fn kv_set(&self, key: String, value: Bytes) {
        self.set(key, value)
    }
    fn kv_get(&self, key: &str) -> Option<Bytes> {
        self.get(key)
    }
}

/// Pre-generated keys so key formatting isn't part of the measurement.
fn keys() -> Arc<Vec<String>> {
    Arc::new((0..KEYSPACE).map(|i| format!("key-{i:05}")).collect())
}

fn bench_backend<S: Kv>(b: &mut Bencher<'_>, store: Arc<S>, keys: Arc<Vec<String>>) {
    let value = Bytes::from_static(b"benchmark-value-benchmark-value!");

    b.iter_custom(|iters| {
        let mut total = Duration::ZERO;
        for round in 0..iters {
            let start = Instant::now();
            std::thread::scope(|scope| {
                for t in 0..THREADS {
                    let store = Arc::clone(&store);
                    let keys = Arc::clone(&keys);
                    let value = value.clone();
                    scope.spawn(move || {
                        // Each thread walks the keyspace with a different
                        // stride so threads mostly hit *different* keys —
                        // the case sharding is designed to speed up.
                        let mut idx = (round as usize).wrapping_mul(31) + t * 131;
                        for _ in 0..OPS_PER_ITER {
                            idx = (idx + 61) % KEYSPACE;
                            let key = &keys[idx];
                            store.kv_set(key.clone(), value.clone());
                            std::hint::black_box(store.kv_get(key));
                        }
                    });
                }
            });
            total += start.elapsed();
        }
        total
    });
}

fn contention_benchmark(c: &mut Criterion) {
    let keys = keys();

    let mut group = c.benchmark_group("store_contention_8_threads");
    group.sample_size(30);
    // 8 threads, each doing OPS_PER_ITER * 2 ops (SET + GET) per iteration.
    group.throughput(Throughput::Elements((THREADS * OPS_PER_ITER * 2) as u64));

    group.bench_function("single_lock", |b| {
        bench_backend(b, Arc::new(SingleLockStore::new()), Arc::clone(&keys));
    });
    group.bench_function("sharded_16", |b| {
        bench_backend(b, Arc::new(Store::new()), Arc::clone(&keys));
    });

    group.finish();
}

criterion_group!(benches, contention_benchmark);
criterion_main!(benches);
