//! Persistence: append-only file (AOF) and BGSAVE-style snapshots.
//!
//! Both formats are simply streams of RESP command frames:
//!
//! * The **AOF** is the history of every write command, appended as it
//!   happens. The store is the log's fold: replaying the file rebuilds it.
//! * A **snapshot** is a *compacted* log — one `SET`/`RPUSH` per live key —
//!   produced without blocking writers (shard-by-shard clone, then encode
//!   and write off to the side, then atomic rename).
//!
//! TTLs are always persisted as absolute `PXAT`/`PEXPIREAT` deadlines, so a
//! replay hours later cannot resurrect keys that should have expired.

use std::path::{Path, PathBuf};

use bytes::{Bytes, BytesMut};
use tokio::fs::{File, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::command::Command;
use crate::error::RudisError;
use crate::resp;
use crate::store::{now_ms, Store, Value};

/// Handle for appending write commands to the AOF.
///
/// Appends are queued on an unbounded channel and written by a dedicated
/// task, so client latency is decoupled from disk latency.
#[derive(Debug)]
pub struct Aof {
    tx: mpsc::UnboundedSender<Bytes>,
}

impl Aof {
    /// Opens (creating if needed) the AOF at `path` and spawns the writer task.
    pub async fn open(path: impl Into<PathBuf>) -> Result<Aof, RudisError> {
        let path = path.into();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(writer_task(file, rx, path));
        Ok(Aof { tx })
    }

    /// Queues one command (already rewritten with absolute TTLs) for append.
    pub fn append(&self, args: &[Bytes]) {
        let mut buf = BytesMut::new();
        resp::encode_command(args.iter(), &mut buf);
        // A send error means the writer task died; it has already logged why.
        let _ = self.tx.send(buf.freeze());
    }
}

/// Receives encoded commands and appends them to the file, batching whatever
/// is queued and syncing after each batch.
async fn writer_task(mut file: File, mut rx: mpsc::UnboundedReceiver<Bytes>, path: PathBuf) {
    let mut batch = BytesMut::with_capacity(16 * 1024);
    while let Some(first) = rx.recv().await {
        batch.clear();
        batch.extend_from_slice(&first);
        // Drain everything already queued so one write covers many commands.
        while let Ok(more) = rx.try_recv() {
            batch.extend_from_slice(&more);
        }
        if let Err(err) = write_batch(&mut file, &batch).await {
            error!(path = %path.display(), %err, "AOF write failed; stopping AOF writer");
            return;
        }
    }
}

async fn write_batch(file: &mut File, batch: &[u8]) -> std::io::Result<()> {
    file.write_all(batch).await?;
    file.sync_data().await
}

/// Applies a write command to the store (used during replay). Non-write
/// commands are ignored. Per-command errors (e.g. INCR on a value that was
/// later overwritten) cannot happen in a well-formed log, but are tolerated.
pub fn apply_write(store: &Store, cmd: Command) {
    match cmd {
        Command::Set { key, value, expire } => {
            let deadline = expire.map(|e| e.to_deadline_ms(now_ms()));
            store.set(key, value, deadline);
        }
        Command::Del(keys) => {
            store.del(&keys);
        }
        Command::Incr(key) => {
            let _ = store.incr_by(&key, 1);
        }
        Command::Decr(key) => {
            let _ = store.incr_by(&key, -1);
        }
        Command::Expire { key, seconds } => {
            if seconds <= 0 {
                store.del(&[key]);
            } else {
                let at = now_ms().saturating_add((seconds as u64).saturating_mul(1000));
                store.expire_at(&key, at);
            }
        }
        Command::PExpireAt { key, at_ms } => {
            store.expire_at(&key, at_ms);
        }
        Command::LPush { key, values } => {
            let _ = store.push(&key, values, true);
        }
        Command::RPush { key, values } => {
            let _ = store.push(&key, values, false);
        }
        _ => {} // reads, pub/sub, etc. never appear in a log
    }
}

/// Replays a RESP command log (AOF or snapshot) into `store`.
///
/// Returns the number of commands applied. A truncated final command (e.g.
/// the process died mid-append) is tolerated with a warning, matching
/// Redis's `aof-load-truncated` behaviour.
pub async fn replay_file(path: &Path, store: &Store) -> Result<u64, RudisError> {
    let data = tokio::fs::read(path).await?;
    let mut offset = 0usize;
    let mut applied = 0u64;

    while offset < data.len() {
        match resp::parse(&data[offset..]) {
            Ok(Some((frame, consumed))) => {
                offset += consumed;
                match Command::from_frame(frame) {
                    Ok(cmd) => {
                        apply_write(store, cmd);
                        applied += 1;
                    }
                    Err(err) => {
                        warn!(path = %path.display(), %err, "skipping unparseable log entry");
                    }
                }
            }
            Ok(None) => {
                warn!(
                    path = %path.display(),
                    offset,
                    "log ends with a truncated command; ignoring the tail"
                );
                break;
            }
            Err(err) => {
                error!(path = %path.display(), offset, %err, "corrupt log entry; stopping replay");
                break;
            }
        }
    }

    info!(path = %path.display(), applied, keys = store.len(), "log replayed");
    Ok(applied)
}

/// Encodes one live store entry as replayable command records.
fn entry_records(key: &str, value: &Value, expires_at_ms: Option<u64>, buf: &mut BytesMut) {
    match value {
        Value::String(data) => {
            let mut args: Vec<Bytes> = vec![
                Bytes::from_static(b"SET"),
                Bytes::copy_from_slice(key.as_bytes()),
                data.clone(),
            ];
            if let Some(at) = expires_at_ms {
                args.push(Bytes::from_static(b"PXAT"));
                args.push(Bytes::from(at.to_string()));
            }
            resp::encode_command(args.iter(), buf);
        }
        Value::List(items) => {
            let mut args: Vec<Bytes> = Vec::with_capacity(items.len() + 2);
            args.push(Bytes::from_static(b"RPUSH"));
            args.push(Bytes::copy_from_slice(key.as_bytes()));
            args.extend(items.iter().cloned());
            resp::encode_command(args.iter(), buf);

            if let Some(at) = expires_at_ms {
                let expire: Vec<Bytes> = vec![
                    Bytes::from_static(b"PEXPIREAT"),
                    Bytes::copy_from_slice(key.as_bytes()),
                    Bytes::from(at.to_string()),
                ];
                resp::encode_command(expire.iter(), buf);
            }
        }
    }
}

/// BGSAVE: serialises the current store contents to `path` without blocking
/// writers.
///
/// 1. [`Store::dump`] clones entries one shard at a time (cheap `Bytes`
///    clones; only one shard is read-locked at any moment);
/// 2. the snapshot is encoded and written to `<path>.tmp`;
/// 3. the temp file is fsynced and atomically renamed over `path`.
///
/// Returns the number of keys saved.
pub async fn save_snapshot(store: &Store, path: &Path) -> Result<usize, RudisError> {
    let entries = store.dump();
    let count = entries.len();

    let mut buf = BytesMut::with_capacity(64 * 1024);
    for (key, entry) in &entries {
        entry_records(key, &entry.value, entry.expires_at_ms, &mut buf);
    }

    let tmp = path.with_extension("tmp");
    {
        let mut file = File::create(&tmp).await?;
        file.write_all(&buf).await?;
        file.sync_all().await?;
    }
    tokio::fs::rename(&tmp, path).await?;

    info!(path = %path.display(), keys = count, "snapshot saved");
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// Unique temp path per test to keep tests independent and parallel-safe.
    fn temp_path(tag: &str) -> PathBuf {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "rudis-test-{}-{tag}-{n}.log",
            std::process::id()
        ))
    }

    fn record(args: &[&str]) -> Bytes {
        let mut buf = BytesMut::new();
        resp::encode_command(args.iter(), &mut buf);
        buf.freeze()
    }

    #[tokio::test]
    async fn replay_rebuilds_store() {
        let path = temp_path("replay");
        let mut log = BytesMut::new();
        log.extend_from_slice(&record(&["SET", "a", "1"]));
        log.extend_from_slice(&record(&["SET", "b", "2"]));
        log.extend_from_slice(&record(&["INCR", "a"]));
        log.extend_from_slice(&record(&["DEL", "b"]));
        log.extend_from_slice(&record(&["RPUSH", "l", "x", "y"]));
        log.extend_from_slice(&record(&["LPUSH", "l", "w"]));
        tokio::fs::write(&path, &log).await.expect("write log");

        let store = Store::new();
        let applied = replay_file(&path, &store).await.expect("replay");
        assert_eq!(applied, 6);

        assert_eq!(store.get("a"), Ok(Some(Bytes::from_static(b"2"))));
        assert_eq!(store.get("b"), Ok(None));
        assert_eq!(
            store.lrange("l", 0, -1),
            Ok(vec![
                Bytes::from_static(b"w"),
                Bytes::from_static(b"x"),
                Bytes::from_static(b"y"),
            ])
        );

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn replay_respects_absolute_ttls() {
        let path = temp_path("ttl");
        let past = now_ms() - 10_000;
        let future = now_ms() + 60_000;
        let mut log = BytesMut::new();
        log.extend_from_slice(&record(&["SET", "dead", "x", "PXAT", &past.to_string()]));
        log.extend_from_slice(&record(&["SET", "alive", "y", "PXAT", &future.to_string()]));
        tokio::fs::write(&path, &log).await.expect("write log");

        let store = Store::new();
        replay_file(&path, &store).await.expect("replay");

        assert_eq!(store.get("dead"), Ok(None), "expired key must not resurrect");
        assert_eq!(store.get("alive"), Ok(Some(Bytes::from_static(b"y"))));

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn replay_tolerates_truncated_tail() {
        let path = temp_path("truncated");
        let mut log = BytesMut::new();
        log.extend_from_slice(&record(&["SET", "ok", "v"]));
        // Simulate a crash mid-append: half a command at the end.
        log.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$4\r\nhal");
        tokio::fs::write(&path, &log).await.expect("write log");

        let store = Store::new();
        let applied = replay_file(&path, &store).await.expect("replay");
        assert_eq!(applied, 1);
        assert_eq!(store.get("ok"), Ok(Some(Bytes::from_static(b"v"))));
        assert_eq!(store.get("hal"), Ok(None));

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn aof_appends_are_replayable() {
        let path = temp_path("aof");
        {
            let aof = Aof::open(&path).await.expect("open aof");
            aof.append(&[
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"k"),
                Bytes::from_static(b"v"),
            ]);
            aof.append(&[Bytes::from_static(b"INCR"), Bytes::from_static(b"n")]);
            // Give the writer task a moment to flush.
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        }

        let store = Store::new();
        let applied = replay_file(&path, &store).await.expect("replay");
        assert_eq!(applied, 2);
        assert_eq!(store.get("k"), Ok(Some(Bytes::from_static(b"v"))));
        assert_eq!(store.get("n"), Ok(Some(Bytes::from_static(b"1"))));

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn snapshot_roundtrip() {
        let path = temp_path("snapshot");
        let store = Store::new();
        store.set("s".into(), Bytes::from_static(b"string-value"), None);
        store.set("t".into(), Bytes::from_static(b"with-ttl"), Some(now_ms() + 60_000));
        store
            .push("l", vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")], false)
            .expect("push");

        let saved = save_snapshot(&store, &path).await.expect("save");
        assert_eq!(saved, 3);

        let restored = Store::new();
        replay_file(&path, &restored).await.expect("load");

        assert_eq!(restored.get("s"), Ok(Some(Bytes::from_static(b"string-value"))));
        assert_eq!(restored.get("t"), Ok(Some(Bytes::from_static(b"with-ttl"))));
        assert!(matches!(
            restored.ttl_ms("t"),
            crate::store::Ttl::ExpiresIn(_)
        ));
        assert_eq!(
            restored.lrange("l", 0, -1),
            Ok(vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")])
        );

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn snapshot_overwrites_previous_snapshot() {
        let path = temp_path("overwrite");
        let store = Store::new();
        store.set("v1".into(), Bytes::from_static(b"x"), None);
        save_snapshot(&store, &path).await.expect("first save");

        store.del(&["v1".into()]);
        store.set("v2".into(), Bytes::from_static(b"y"), None);
        save_snapshot(&store, &path).await.expect("second save");

        let restored = Store::new();
        replay_file(&path, &restored).await.expect("load");
        assert_eq!(restored.get("v1"), Ok(None));
        assert_eq!(restored.get("v2"), Ok(Some(Bytes::from_static(b"y"))));

        let _ = tokio::fs::remove_file(&path).await;
    }
}
