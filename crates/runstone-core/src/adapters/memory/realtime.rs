use crate::{ChannelFilter, ChannelMessage, RealtimeBus, RunId, WorkflowError};
use async_trait::async_trait;
use chrono::Utc;
use futures::stream::{BoxStream, StreamExt};
use std::collections::HashMap;
use std::sync::RwLock;
use tokio::sync::broadcast;

// OCP: New channel/topic combinations are created lazily — no code changes needed
pub struct BroadcastRealtimeBus {
    channels: RwLock<HashMap<String, TopicRegistry>>,
    capacity: usize,
}

struct TopicRegistry {
    topics: HashMap<String, broadcast::Sender<ChannelMessage>>,
}

impl BroadcastRealtimeBus {
    pub fn new() -> Self {
        Self::with_capacity(1000)
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            channels: RwLock::new(HashMap::new()),
            capacity,
        }
    }

    // Lazy initialization: creates broadcast channel on first access
    fn get_or_create_sender(
        &self,
        channel: &str,
        topic: &str,
    ) -> Result<broadcast::Sender<ChannelMessage>, WorkflowError> {
        // Fast path: read-only lock if channel exists
        {
            let channels = self
                .channels
                .read()
                .map_err(|e| WorkflowError::Internal(format!("realtime lock poisoned: {e}")))?;
            if let Some(sender) = channels
                .get(channel)
                .and_then(|registry| registry.topics.get(topic))
            {
                return Ok(sender.clone());
            }
        }

        // Slow path: write lock to create channel
        let mut channels = self
            .channels
            .write()
            .map_err(|e| WorkflowError::Internal(format!("realtime lock poisoned: {e}")))?;
        let registry = channels
            .entry(channel.to_string())
            .or_insert_with(|| TopicRegistry {
                topics: HashMap::new(),
            });

        Ok(registry
            .topics
            .entry(topic.to_string())
            .or_insert_with(|| broadcast::channel(self.capacity).0)
            .clone())
    }
}

impl Default for BroadcastRealtimeBus {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl RealtimeBus for BroadcastRealtimeBus {
    async fn publish(
        &self,
        channel: &str,
        topic: &str,
        run_id: Option<RunId>,
        message: serde_json::Value,
    ) -> Result<(), WorkflowError> {
        let sender = self.get_or_create_sender(channel, topic)?;
        let msg = ChannelMessage {
            channel: channel.to_string(),
            topic: topic.to_string(),
            run_id,
            data: message,
            timestamp: Utc::now(),
        };

        // Fire-and-forget: if no subscribers exist, send() fails but that's OK
        let _ = sender.send(msg);
        Ok(())
    }

    async fn subscribe(
        &self,
        channel: &str,
        topics: &[&str],
        filter: Option<ChannelFilter>,
    ) -> Result<BoxStream<'static, ChannelMessage>, WorkflowError> {
        let mut receivers = Vec::new();

        for topic in topics {
            let sender = self.get_or_create_sender(channel, topic)?;
            let receiver = sender.subscribe();
            receivers.push(receiver);
        }

        // Clone channel name for use in the stream (needs 'static lifetime)
        let channel_name = channel.to_string();

        // Merge all topic receivers into a single stream, filter by run_id if requested
        let streams: Vec<BoxStream<'static, ChannelMessage>> = receivers
            .into_iter()
            .map(move |mut rx| {
                let ch = channel_name.clone();
                Box::pin(async_stream::stream! {
                    loop {
                        match rx.recv().await {
                            Ok(msg) => yield msg,
                            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                tracing::warn!(channel = %ch, skipped, "subscriber lagged, skipped messages");
                                continue;
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }) as BoxStream<'static, ChannelMessage>
            })
            .collect();

        let merged = futures::stream::select_all(streams);

        let filtered = match filter {
            Some(ChannelFilter {
                run_id: Some(run_id),
            }) => merged
                .filter(move |msg| {
                    let matches = msg.run_id == Some(run_id);
                    async move { matches }
                })
                .boxed(),
            _ => merged.boxed(),
        };

        Ok(filtered)
    }
}
