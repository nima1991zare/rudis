//! Phase 3 integration tests: TTL, counters, lists, pub/sub — over real TCP.

mod common;

use std::time::Duration;

use bytes::Bytes;
use common::{spawn_server, TestClient};
use rudis_core::resp::Frame;

fn bulk(s: &str) -> Frame {
    Frame::Bulk(Bytes::copy_from_slice(s.as_bytes()))
}

// ---- TTL / expiration ----

#[tokio::test]
async fn set_with_px_expires() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    assert_eq!(
        client.cmd(&["SET", "temp", "v", "PX", "80"]).await,
        Frame::Simple("OK".into())
    );
    assert_eq!(client.cmd(&["GET", "temp"]).await, bulk("v"));

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(client.cmd(&["GET", "temp"]).await, Frame::Null);
    assert_eq!(client.cmd(&["EXISTS", "temp"]).await, Frame::Integer(0));
    assert_eq!(client.cmd(&["TTL", "temp"]).await, Frame::Integer(-2));
}

#[tokio::test]
async fn set_with_ex_reports_ttl() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    client.cmd(&["SET", "k", "v", "EX", "100"]).await;
    match client.cmd(&["TTL", "k"]).await {
        Frame::Integer(n) => assert!((95..=100).contains(&n), "ttl was {n}"),
        other => panic!("expected integer, got {other:?}"),
    }
}

#[tokio::test]
async fn ttl_semantics() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    // Missing key.
    assert_eq!(client.cmd(&["TTL", "nope"]).await, Frame::Integer(-2));

    // Key without expiration.
    client.cmd(&["SET", "k", "v"]).await;
    assert_eq!(client.cmd(&["TTL", "k"]).await, Frame::Integer(-1));

    // EXPIRE sets a deadline.
    assert_eq!(client.cmd(&["EXPIRE", "k", "50"]).await, Frame::Integer(1));
    match client.cmd(&["TTL", "k"]).await {
        Frame::Integer(n) => assert!((45..=50).contains(&n), "ttl was {n}"),
        other => panic!("expected integer, got {other:?}"),
    }

    // EXPIRE on missing key returns 0.
    assert_eq!(client.cmd(&["EXPIRE", "ghost", "10"]).await, Frame::Integer(0));

    // Non-positive TTL deletes immediately.
    assert_eq!(client.cmd(&["EXPIRE", "k", "-1"]).await, Frame::Integer(1));
    assert_eq!(client.cmd(&["GET", "k"]).await, Frame::Null);
}

#[tokio::test]
async fn background_sweeper_removes_expired_keys() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    client.cmd(&["SET", "doomed", "v", "PX", "50"]).await;
    // Wait well past the deadline + a few sweep intervals. The sweeper (not
    // just lazy reads) should have physically removed the key by now, but
    // over TCP we can only observe logical absence — which is still the
    // contract that matters to clients.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(client.cmd(&["EXISTS", "doomed"]).await, Frame::Integer(0));
}

#[tokio::test]
async fn set_ex_rejects_bad_values() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    match client.cmd(&["SET", "k", "v", "EX", "0"]).await {
        Frame::Error(msg) => assert!(msg.contains("invalid expire"), "got: {msg}"),
        other => panic!("expected error, got {other:?}"),
    }
}

// ---- counters ----

#[tokio::test]
async fn incr_decr_roundtrip() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    assert_eq!(client.cmd(&["INCR", "n"]).await, Frame::Integer(1));
    assert_eq!(client.cmd(&["INCR", "n"]).await, Frame::Integer(2));
    assert_eq!(client.cmd(&["DECR", "n"]).await, Frame::Integer(1));
    assert_eq!(client.cmd(&["GET", "n"]).await, bulk("1"));
}

#[tokio::test]
async fn incr_on_non_integer_errors() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    client.cmd(&["SET", "s", "not-a-number"]).await;
    match client.cmd(&["INCR", "s"]).await {
        Frame::Error(msg) => {
            assert!(msg.contains("not an integer"), "got: {msg}")
        }
        other => panic!("expected error, got {other:?}"),
    }
}

// ---- lists ----

#[tokio::test]
async fn list_push_and_range() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    assert_eq!(client.cmd(&["RPUSH", "l", "b", "c"]).await, Frame::Integer(2));
    assert_eq!(client.cmd(&["LPUSH", "l", "a"]).await, Frame::Integer(3));
    assert_eq!(
        client.cmd(&["LRANGE", "l", "0", "-1"]).await,
        Frame::Array(vec![bulk("a"), bulk("b"), bulk("c")])
    );
    assert_eq!(
        client.cmd(&["LRANGE", "l", "1", "1"]).await,
        Frame::Array(vec![bulk("b")])
    );
    assert_eq!(
        client.cmd(&["LRANGE", "l", "5", "10"]).await,
        Frame::Array(vec![])
    );
}

#[tokio::test]
async fn wrongtype_between_lists_and_strings() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    client.cmd(&["SET", "s", "v"]).await;
    match client.cmd(&["LPUSH", "s", "x"]).await {
        Frame::Error(msg) => assert!(msg.starts_with("WRONGTYPE"), "got: {msg}"),
        other => panic!("expected WRONGTYPE, got {other:?}"),
    }

    client.cmd(&["RPUSH", "l", "x"]).await;
    match client.cmd(&["GET", "l"]).await {
        Frame::Error(msg) => assert!(msg.starts_with("WRONGTYPE"), "got: {msg}"),
        other => panic!("expected WRONGTYPE, got {other:?}"),
    }
}

// ---- pub/sub ----

#[tokio::test]
async fn subscribe_publish_receive() {
    let addr = spawn_server().await;
    let mut subscriber = TestClient::connect(addr).await;
    let mut publisher = TestClient::connect(addr).await;

    // Subscribe and check the confirmation frame.
    assert_eq!(
        subscriber.cmd(&["SUBSCRIBE", "news"]).await,
        Frame::Array(vec![bulk("subscribe"), bulk("news"), Frame::Integer(1)])
    );

    // Publish from another connection; one subscriber must be reported.
    assert_eq!(
        publisher.cmd(&["PUBLISH", "news", "breaking"]).await,
        Frame::Integer(1)
    );

    // The subscriber receives the message frame.
    assert_eq!(
        subscriber.read_reply().await,
        Frame::Array(vec![bulk("message"), bulk("news"), bulk("breaking")])
    );
}

#[tokio::test]
async fn publish_without_subscribers_returns_zero() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;
    assert_eq!(client.cmd(&["PUBLISH", "void", "x"]).await, Frame::Integer(0));
}

#[tokio::test]
async fn multiple_subscribers_all_receive() {
    let addr = spawn_server().await;
    let mut sub1 = TestClient::connect(addr).await;
    let mut sub2 = TestClient::connect(addr).await;
    let mut publisher = TestClient::connect(addr).await;

    sub1.cmd(&["SUBSCRIBE", "fan"]).await;
    sub2.cmd(&["SUBSCRIBE", "fan"]).await;

    assert_eq!(publisher.cmd(&["PUBLISH", "fan", "out"]).await, Frame::Integer(2));

    let expected = Frame::Array(vec![bulk("message"), bulk("fan"), bulk("out")]);
    assert_eq!(sub1.read_reply().await, expected);
    assert_eq!(sub2.read_reply().await, expected);
}

#[tokio::test]
async fn subscriber_only_gets_its_channels() {
    let addr = spawn_server().await;
    let mut subscriber = TestClient::connect(addr).await;
    let mut publisher = TestClient::connect(addr).await;

    subscriber.cmd(&["SUBSCRIBE", "mine"]).await;

    publisher.cmd(&["PUBLISH", "other", "not-for-you"]).await;
    publisher.cmd(&["PUBLISH", "mine", "for-you"]).await;

    assert_eq!(
        subscriber.read_reply().await,
        Frame::Array(vec![bulk("message"), bulk("mine"), bulk("for-you")])
    );
}

#[tokio::test]
async fn unsubscribe_returns_to_command_mode() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    client.cmd(&["SUBSCRIBE", "ch"]).await;
    assert_eq!(
        client.cmd(&["UNSUBSCRIBE", "ch"]).await,
        Frame::Array(vec![bulk("unsubscribe"), bulk("ch"), Frame::Integer(0)])
    );

    // Regular commands work again.
    assert_eq!(client.cmd(&["SET", "k", "v"]).await, Frame::Simple("OK".into()));
    assert_eq!(client.cmd(&["GET", "k"]).await, bulk("v"));
}

#[tokio::test]
async fn subscriber_mode_rejects_normal_commands() {
    let addr = spawn_server().await;
    let mut client = TestClient::connect(addr).await;

    client.cmd(&["SUBSCRIBE", "ch"]).await;
    match client.cmd(&["GET", "k"]).await {
        Frame::Error(msg) => assert!(msg.contains("subscribe mode"), "got: {msg}"),
        other => panic!("expected error, got {other:?}"),
    }
    // PING is still allowed.
    assert_eq!(client.cmd(&["PING"]).await, Frame::Simple("PONG".into()));
}
