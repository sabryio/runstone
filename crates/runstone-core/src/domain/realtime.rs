use crate::domain::types::WorkflowError;
use serde::Serialize;

// ISP: Context API wrapper provides minimal surface for workflows
pub struct RealtimeContext<'a> {
    pub(crate) ctx: &'a crate::Context,
}

impl RealtimeContext<'_> {
    // SRP: Checkpointing is handled by delegating to ctx.step() — no duplication
    pub async fn publish<T: Serialize>(
        &self,
        step_name: &str,
        channel: &str,
        topic: &str,
        message: T,
    ) -> Result<(), WorkflowError> {
        let channel = channel.to_string();
        let topic = topic.to_string();
        let run_id = self.ctx.run_id();

        self.ctx
            .step(step_name, || async {
                let payload = serde_json::to_value(&message)
                    .map_err(|e| WorkflowError::Internal(e.to_string()))?;
                self.ctx
                    .realtime_bus
                    .publish(&channel, &topic, Some(run_id), payload)
                    .await?;
                Ok(())
            })
            .await
    }
}
