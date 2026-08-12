//! Phase 4 integration tests: AOF replay and BGSAVE snapshots, exercised by
//! actually restarting servers against the same files.

mod common;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::TestClient;
use rudis_core::resp::Frame;
use rudis_server::{Config, Server};
use tokio::task::JoinHandle;

fn bulk(s: &str) -> Frame {
    Frame::Bulk(Bytes::copy_from_slice(s.as_bytes()))
}

/// Unique temp file per test so parallel tests never collide.
fn temp_file(tag: &str) -> PathBuf {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("rudis-itest-{}-{tag}-{n}", std::process::id()))
}

/// Spawns a server with persistence options; returns (addr, abort-handle).
async fn spawn_persistent(
    aof: Option<PathBuf>,
    snapshot: Option<PathBuf>,
) -> (SocketAddr, JoinHandle<()>) {
    let server = Server::bind(Config {
        addr: "127.0.0.1:0".into(),
        aof_path: aof,
        snapshot_path: snapshot,
    })
    .await
    .expect("bind test server");
    let addr = server.local_addr().expect("local addr");
    let handle = tokio::spawn(async move {
        let _ = server.run().await;
    });
    (addr, handle)
}

/// Give the async AOF writer a moment to fsync before we "crash" the server.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(400)).await;
}

#[tokio::test]
async fn aof_replay_restores_state_after_restart() {
    let aof = temp_file("aof-basic");

    // Server #1: write some state, then die.
    let (addr, handle) = spawn_persistent(Some(aof.clone()), None).await;
    {
        let mut client = TestClient::connect(addr).await;
        client.cmd(&["SET", "user:1", "alice"]).await;
        client.cmd(&["INCR", "visits"]).await;
        client.cmd(&["INCR", "visits"]).await;
        client.cmd(&["RPUSH", "queue", "job1", "job2"]).await;
        client.cmd(&["SET", "doomed", "bye"]).await;
        client.cmd(&["DEL", "doomed"]).await;
    }
    settle().await;
    handle.abort();

    // Server #2: same AOF; the fold of the log must equal the old state.
    let (addr2, handle2) = spawn_persistent(Some(aof.clone()), None).await;
    {
        let mut client = TestClient::connect(addr2).await;
        assert_eq!(client.cmd(&["GET", "user:1"]).await, bulk("alice"));
        assert_eq!(client.cmd(&["GET", "visits"]).await, bulk("2"));
        assert_eq!(
            client.cmd(&["LRANGE", "queue", "0", "-1"]).await,
            Frame::Array(vec![bulk("job1"), bulk("job2")])
        );
        assert_eq!(client.cmd(&["GET", "doomed"]).await, Frame::Null);
    }
    handle2.abort();

    let _ = tokio::fs::remove_file(&aof).await;
}

#[tokio::test]
async fn aof_replay_does_not_resurrect_expired_keys() {
    let aof = temp_file("aof-ttl");

    let (addr, handle) = spawn_persistent(Some(aof.clone()), None).await;
    {
        let mut client = TestClient::connect(addr).await;
        client.cmd(&["SET", "short", "x", "PX", "100"]).await;
        client.cmd(&["SET", "long", "y", "EX", "3600"]).await;
    }
    settle().await; // also lets the 100 ms TTL lapse
    handle.abort();

    let (addr2, handle2) = spawn_persistent(Some(aof.clone()), None).await;
    {
        let mut client = TestClient::connect(addr2).await;
        // The SET was logged with an absolute PXAT deadline that has passed.
        assert_eq!(client.cmd(&["GET", "short"]).await, Frame::Null);
        // The long-lived key survives with its TTL intact.
        assert_eq!(client.cmd(&["GET", "long"]).await, bulk("y"));
        match client.cmd(&["TTL", "long"]).await {
            Frame::Integer(n) => assert!((3500..=3600).contains(&n), "ttl was {n}"),
            other => panic!("expected integer, got {other:?}"),
        }
    }
    handle2.abort();

    let _ = tokio::fs::remove_file(&aof).await;
}

#[tokio::test]
async fn failed_writes_are_not_logged() {
    let aof = temp_file("aof-errors");

    let (addr, handle) = spawn_persistent(Some(aof.clone()), None).await;
    {
        let mut client = TestClient::connect(addr).await;
        client.cmd(&["SET", "text", "hello"]).await;
        // These fail and must not pollute the log.
        client.cmd(&["INCR", "text"]).await;
        client.cmd(&["LPUSH", "text", "x"]).await;
    }
    settle().await;
    handle.abort();

    let (addr2, handle2) = spawn_persistent(Some(aof.clone()), None).await;
    {
        let mut client = TestClient::connect(addr2).await;
        assert_eq!(client.cmd(&["GET", "text"]).await, bulk("hello"));
    }
    handle2.abort();

    let _ = tokio::fs::remove_file(&aof).await;
}

#[tokio::test]
async fn bgsave_snapshot_and_reload() {
    let snapshot = temp_file("snap-basic");

    let (addr, handle) = spawn_persistent(None, Some(snapshot.clone())).await;
    {
        let mut client = TestClient::connect(addr).await;
        client.cmd(&["SET", "alpha", "1"]).await;
        client.cmd(&["RPUSH", "list", "a", "b", "c"]).await;
        assert_eq!(
            client.cmd(&["BGSAVE"]).await,
            Frame::Simple("Background saving started".into())
        );
    }
    settle().await; // snapshot task writes + renames
    handle.abort();

    // Restart from the snapshot only (no AOF).
    let (addr2, handle2) = spawn_persistent(None, Some(snapshot.clone())).await;
    {
        let mut client = TestClient::connect(addr2).await;
        assert_eq!(client.cmd(&["GET", "alpha"]).await, bulk("1"));
        assert_eq!(
            client.cmd(&["LRANGE", "list", "0", "-1"]).await,
            Frame::Array(vec![bulk("a"), bulk("b"), bulk("c")])
        );
    }
    handle2.abort();

    let _ = tokio::fs::remove_file(&snapshot).await;
}

#[tokio::test]
async fn bgsave_does_not_block_writes() {
    let snapshot = temp_file("snap-nonblocking");

    let (addr, handle) = spawn_persistent(None, Some(snapshot.clone())).await;
    let mut client = TestClient::connect(addr).await;

    // Seed enough data that the snapshot isn't instantaneous.
    for i in 0..500 {
        client.cmd(&["SET", &format!("seed:{i}"), "value"]).await;
    }

    assert_eq!(
        client.cmd(&["BGSAVE"]).await,
        Frame::Simple("Background saving started".into())
    );

    // Writes keep working immediately after BGSAVE returns.
    assert_eq!(
        client.cmd(&["SET", "during-save", "yes"]).await,
        Frame::Simple("OK".into())
    );
    assert_eq!(client.cmd(&["GET", "during-save"]).await, bulk("yes"));

    settle().await;
    handle.abort();
    let _ = tokio::fs::remove_file(&snapshot).await;
}

#[tokio::test]
async fn bgsave_without_snapshot_path_errors() {
    let (addr, handle) = spawn_persistent(None, None).await;
    let mut client = TestClient::connect(addr).await;
    match client.cmd(&["BGSAVE"]).await {
        Frame::Error(msg) => assert!(msg.contains("--snapshot"), "got: {msg}"),
        other => panic!("expected error, got {other:?}"),
    }
    handle.abort();
}

#[tokio::test]
async fn aof_takes_precedence_over_snapshot() {
    let aof = temp_file("mixed-aof");
    let snapshot = temp_file("mixed-snap");

    let (addr, handle) = spawn_persistent(Some(aof.clone()), Some(snapshot.clone())).await;
    {
        let mut client = TestClient::connect(addr).await;
        client.cmd(&["SET", "k", "old"]).await;
        client.cmd(&["BGSAVE"]).await; // snapshot captures k=old
        tokio::time::sleep(Duration::from_millis(300)).await;
        client.cmd(&["SET", "k", "new"]).await; // only the AOF has this
    }
    settle().await;
    handle.abort();

    let (addr2, handle2) = spawn_persistent(Some(aof.clone()), Some(snapshot.clone())).await;
    {
        let mut client = TestClient::connect(addr2).await;
        // AOF is the full history — it must win over the stale snapshot.
        assert_eq!(client.cmd(&["GET", "k"]).await, bulk("new"));
    }
    handle2.abort();

    let _ = tokio::fs::remove_file(&aof).await;
    let _ = tokio::fs::remove_file(&snapshot).await;
}
