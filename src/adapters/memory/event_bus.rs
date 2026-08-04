use crate::{EventPublisher, EventSubscriber, WorkflowError};
use async_trait::async_trait;
use dashmap::DashMap;
use futures::stream::BoxStream;
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt as _;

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
    ) -> Result<BoxStream<'static, serde_json::Value>, WorkflowError> {
        let tx = self.sender_for(name);
        let rx = tx.subscribe();
        let owned_id: Option<String> = correlation_id.map(|s| s.to_string());
        let stream = BroadcastStream::new(rx).filter_map(|r| r.ok()).filter_map(
            move |(event_cid, payload)| {
                let matches = match (&owned_id, &event_cid) {
                    // Subscriber wants all → always deliver
                    (None, _) => true,
                    // Subscriber wants specific ID → only deliver if it matches
                    (Some(wanted), Some(got)) => wanted == got,
                    // Subscriber wants specific ID but event has none → skip
                    (Some(_), None) => false,
                };
                if matches {
                    Some(payload)
                } else {
                    None
                }
            },
        );
        Ok(Box::pin(stream))
    }
}
