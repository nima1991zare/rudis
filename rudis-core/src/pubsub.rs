//! Publish/subscribe built on tokio broadcast channels.
//!
//! Each channel name maps to one `broadcast::Sender`. Every subscribing
//! connection holds a `broadcast::Receiver`, so `receiver_count` equals the
//! number of live subscribers — exactly what `PUBLISH` must return.

use std::collections::HashMap;
use std::sync::{PoisonError, RwLock};

use bytes::Bytes;
use tokio::sync::broadcast;

/// Buffered messages per channel before slow subscribers start lagging
/// (lagging subscribers skip messages rather than blocking publishers).
const CHANNEL_CAPACITY: usize = 1024;

#[derive(Debug, Default)]
pub struct PubSub {
    channels: RwLock<HashMap<String, broadcast::Sender<Bytes>>>,
}

impl PubSub {
    pub fn new() -> Self {
        Self::default()
    }

    /// Subscribes to `channel`, creating it on first use.
    pub fn subscribe(&self, channel: &str) -> broadcast::Receiver<Bytes> {
        let mut map = self
            .channels
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        map.entry(channel.to_string())
            .or_insert_with(|| broadcast::channel(CHANNEL_CAPACITY).0)
            .subscribe()
    }

    /// Publishes `message` to `channel`, returning the number of subscribers
    /// that received it.
    pub fn publish(&self, channel: &str, message: Bytes) -> usize {
        let delivered = {
            let map = self
                .channels
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            match map.get(channel) {
                // send() errors when there are no receivers — that's 0 deliveries.
                Some(tx) => tx.send(message).unwrap_or(0),
                None => 0,
            }
        };

        // Opportunistic cleanup: drop the sender once all subscribers left,
        // so abandoned channels don't leak.
        if delivered == 0 {
            let mut map = self
                .channels
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if map.get(channel).is_some_and(|tx| tx.receiver_count() == 0) {
                map.remove(channel);
            }
        }
        delivered
    }

    /// Number of channels with at least one subscriber (for introspection).
    pub fn channel_count(&self) -> usize {
        self.channels
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn publish_reaches_all_subscribers() {
        let pubsub = PubSub::new();
        let mut rx1 = pubsub.subscribe("news");
        let mut rx2 = pubsub.subscribe("news");

        assert_eq!(pubsub.publish("news", Bytes::from_static(b"hello")), 2);
        assert_eq!(rx1.recv().await, Ok(Bytes::from_static(b"hello")));
        assert_eq!(rx2.recv().await, Ok(Bytes::from_static(b"hello")));
    }

    #[tokio::test]
    async fn publish_without_subscribers_returns_zero() {
        let pubsub = PubSub::new();
        assert_eq!(pubsub.publish("void", Bytes::from_static(b"x")), 0);
    }

    #[tokio::test]
    async fn channels_are_isolated() {
        let pubsub = PubSub::new();
        let mut rx = pubsub.subscribe("a");
        pubsub.publish("b", Bytes::from_static(b"for-b"));
        pubsub.publish("a", Bytes::from_static(b"for-a"));
        assert_eq!(rx.recv().await, Ok(Bytes::from_static(b"for-a")));
    }

    #[tokio::test]
    async fn dead_channels_are_cleaned_up() {
        let pubsub = PubSub::new();
        {
            let _rx = pubsub.subscribe("temp");
            assert_eq!(pubsub.channel_count(), 1);
        } // receiver dropped here
        assert_eq!(pubsub.publish("temp", Bytes::from_static(b"x")), 0);
        assert_eq!(pubsub.channel_count(), 0);
    }
}
