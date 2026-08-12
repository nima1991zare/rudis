//! Phase 1 integration tests: PING, ECHO, GET, SET, DEL, EXISTS over real TCP.

mod common;

use bytes::Bytes;
use common::{spawn_server, TestClient};
use rudis_core::resp::Frame;

#[tokio::test]
async fn ping_pong() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    assert_eq!(client.cmd(&["PING"]).await, Frame::Simple("PONG".into()));
    assert_eq!(
        client.cmd(&["PING", "hello"]).await,
        Frame::Bulk(Bytes::from_static(b"hello"))
    );
}

#[tokio::test]
async fn echo_roundtrip() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    assert_eq!(
        client.cmd(&["ECHO", "hello world"]).await,
        Frame::Bulk(Bytes::from_static(b"hello world"))
    );
}

#[tokio::test]
async fn set_get_del_exists() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    assert_eq!(client.cmd(&["GET", "foo"]).await, Frame::Null);
    assert_eq!(client.cmd(&["SET", "foo", "bar"]).await, Frame::Simple("OK".into()));
    assert_eq!(
        client.cmd(&["GET", "foo"]).await,
        Frame::Bulk(Bytes::from_static(b"bar"))
    );
    assert_eq!(client.cmd(&["EXISTS", "foo", "nope"]).await, Frame::Integer(1));
    assert_eq!(client.cmd(&["DEL", "foo", "nope"]).await, Frame::Integer(1));
    assert_eq!(client.cmd(&["GET", "foo"]).await, Frame::Null);
    assert_eq!(client.cmd(&["EXISTS", "foo"]).await, Frame::Integer(0));
}

#[tokio::test]
async fn data_is_shared_between_connections() {
    let addr = spawn_server().await;
    let mut writer = TestClient::connect(addr).await;
    let mut reader = TestClient::connect(addr).await;

    writer.send(&["SET", "shared", "42"]).await;
    assert_eq!(writer.read_reply().await, Frame::Simple("OK".into()));

    assert_eq!(
        reader.cmd(&["GET", "shared"]).await,
        Frame::Bulk(Bytes::from_static(b"42"))
    );
}

#[tokio::test]
async fn split_frame_across_tcp_writes() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    // Send `SET foo bar` byte-dribbled across several writes with pauses, so
    // the server must buffer partial frames.
    let full = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
    for chunk in full.chunks(5) {
        client.send_raw(chunk).await;
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    assert_eq!(client.read_reply().await, Frame::Simple("OK".into()));
    assert_eq!(
        client.cmd(&["GET", "foo"]).await,
        Frame::Bulk(Bytes::from_static(b"bar"))
    );
}

#[tokio::test]
async fn pipelined_commands() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    // Two commands in a single TCP write.
    client
        .send_raw(b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n*2\r\n$3\r\nGET\r\n$1\r\na\r\n")
        .await;
    assert_eq!(client.read_reply().await, Frame::Simple("OK".into()));
    assert_eq!(client.read_reply().await, Frame::Bulk(Bytes::from_static(b"1")));
}

#[tokio::test]
async fn unknown_command_returns_error_but_keeps_connection() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    match client.cmd(&["WAT", "x"]).await {
        Frame::Error(msg) => assert!(msg.starts_with("ERR unknown command"), "got: {msg}"),
        other => panic!("expected error frame, got {other:?}"),
    }
    // Connection still usable afterwards.
    assert_eq!(client.cmd(&["PING"]).await, Frame::Simple("PONG".into()));
}

#[tokio::test]
async fn wrong_arity_returns_error() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    match client.cmd(&["GET"]).await {
        Frame::Error(msg) => {
            assert!(msg.contains("wrong number of arguments"), "got: {msg}")
        }
        other => panic!("expected error frame, got {other:?}"),
    }
}

#[tokio::test]
async fn binary_safe_values() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    // Value contains CRLF and NUL bytes — must survive round-trip.
    client
        .send_raw(b"*3\r\n$3\r\nSET\r\n$3\r\nbin\r\n$6\r\na\r\nb\x00c\r\n")
        .await;
    assert_eq!(client.read_reply().await, Frame::Simple("OK".into()));
    assert_eq!(
        client.cmd(&["GET", "bin"]).await,
        Frame::Bulk(Bytes::from_static(b"a\r\nb\x00c"))
    );
}

#[tokio::test]
async fn many_concurrent_clients() {
    let addr = spawn_server().await;
    let mut tasks = Vec::new();
    for i in 0..32 {
        tasks.push(tokio::spawn(async move {
            let mut client = TestClient::connect(addr).await;
            let key = format!("key-{i}");
            let val = format!("val-{i}");
            assert_eq!(
                client.cmd(&["SET", &key, &val]).await,
                Frame::Simple("OK".into())
            );
            assert_eq!(
                client.cmd(&["GET", &key]).await,
                Frame::Bulk(Bytes::from(val.into_bytes()))
            );
        }));
    }
    for task in tasks {
        task.await.expect("client task panicked");
    }
}
