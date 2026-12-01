use crate::{EventPublisher, EventSubscriber, WorkflowError};
use async_trait::async_trait;
use dashmap::DashMap;
use futures::stream::BoxStream;
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::BroadcastStream;

/// Broadcast-based event bus — the default event adapter.
///
/// Uses Tokio broadcast channels for in-process event delivery. Each event
/// carries an optional `correlation_id` alongside its payload. Subscribers
/// with a matching correlation ID receive only their events; subscribers with
/// `None` receive all events (fan-out for Registry subscriptions).
pub struct MemoryEventBus {
    channels: DashMap<String, broadcast::Sender<(Option<String>, serde_json::Value)>>,
}

impl MemoryEventBus {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            channels: DashMap::new(),
        })
    }

    fn sender_for(&self, name: &str) -> broadcast::Sender<(Option<String>, serde_json::Value)> {
        self.channels
            .entry(name.to_string())
            .or_insert_with(|| broadcast::channel(256).0)
            .clone()
    }
}

impl Default for MemoryEventBus {
    fn default() -> Self {
        Self {
            channels: DashMap::new(),
        }
    }
}

#[async_trait]
impl EventPublisher for MemoryEventBus {
    async fn publish(
        &self,
        name: &str,
        correlation_id: Option<&str>,
        payload: serde_json::Value,
    ) -> Result<(), WorkflowError> {
        let tx = self.sender_for(name);
        // `send` fails only when no subscriber is listening; publishing to an
        // event nobody waits on is a normal no-op, not an error.
        let _ = tx.send((correlation_id.map(|s| s.to_string()), payload));
        Ok(())
    }
}

#[async_trait]
impl EventSubscriber for MemoryEventBus {
    async fn subscribe(
        &self,
        name: &str,
        correlation_id: Option<&str>,
    ) -> Result<BoxStream<'static, Result<serde_json::Value, WorkflowError>>, WorkflowError> {
        let tx = self.sender_for(name);
        let rx = tx.subscribe();
        let owned_id: Option<String> = correlation_id.map(|s| s.to_string());
        let event_name = name.to_string();
        let stream = BroadcastStream::new(rx).filter_map(move |r| match r {
            Ok(item) => filter_correlated(&owned_id, item),
            Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(skipped)) => {
                // A slow consumer missed events. Surface it — silently
                // resuming would leave waiters blocked on an event that was
                // dropped (e.g. their correlated payload).
                tracing::warn!(event = %event_name, skipped, "subscriber lagged; surfacing gap");
                Some(Err(WorkflowError::Internal(format!(
                    "event '{event_name}': subscriber lagged and missed {skipped} event(s)"
                ))))
            }
        });
        Ok(Box::pin(stream))
    }
}

fn filter_correlated(
    owned_id: &Option<String>,
    (event_cid, payload): (Option<String>, serde_json::Value),
) -> Option<Result<serde_json::Value, WorkflowError>> {
    let matches = match (owned_id, &event_cid) {
        // Subscriber wants all → always deliver
        (None, _) => true,
        // Subscriber wants specific ID → only deliver if it matches
        (Some(wanted), Some(got)) => wanted == got,
        // Subscriber wants specific ID but event has none → skip
        (Some(_), None) => false,
    };
    matches.then_some(Ok(payload))
}

#[cfg(test)]
mod test {
    use super::*;

    /// A subscriber that falls more than the channel capacity behind must see
    /// an explicit error — not a silent gap that leaves correlated waiters
    /// hanging on events that were dropped.
    #[tokio::test]
    async fn lag_is_surfaced_as_error_not_silently_skipped() {
        let bus = MemoryEventBus::new();
        let mut stream = bus.subscribe("laggy", None).await.unwrap();

        // Capacity is 256; overflow it while the subscriber isn't polling.
        for i in 0..400 {
            bus.publish("laggy", None, serde_json::json!(i))
                .await
                .unwrap();
        }

        let first = futures::StreamExt::next(&mut stream)
            .await
            .expect("stream should yield");
        let err = first.expect_err("overflow must surface as an error, not a skipped event");
        assert!(
            err.to_string().contains("missed"),
            "error should report the gap: {err}"
        );

        // Delivery resumes after the reported gap — broadcast retains the last
        // `capacity` (256) messages, so of 0..400 the window starts at 144.
        let second = futures::StreamExt::next(&mut stream)
            .await
            .expect("stream continues")
            .expect("value after gap");
        assert_eq!(second, serde_json::json!(144));
    }

    /// Correlation filtering still works through the Result-carrying stream.
    #[tokio::test]
    async fn correlation_filtering_unchanged() {
        let bus = MemoryEventBus::new();
        let mut stream = bus.subscribe("corr", Some("abc")).await.unwrap();

        bus.publish("corr", Some("other"), serde_json::json!("noise"))
            .await
            .unwrap();
        bus.publish("corr", Some("abc"), serde_json::json!("mine"))
            .await
            .unwrap();

        let got = futures::StreamExt::next(&mut stream)
            .await
            .expect("yield")
            .expect("ok value");
        assert_eq!(got, serde_json::json!("mine"));
    }
}
