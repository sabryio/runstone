//! Equivalent of `realtime-progress/process-task.workflow.ts` — publishes
//! live progress updates to the realtime bus while executing checkpointed
//! work steps.

use futures::future::BoxFuture;
use runstone::{Context, Workflow, WorkflowError};
use serde::{Deserialize, Serialize};

/// Channel name shared by the workflow (publisher) and the demo client
/// (subscriber). The TS example calls this `task-progress`.
pub const TASK_CHANNEL: &str = "task-progress";

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessTaskInput {
    pub task_id: String,
    pub steps: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessTaskOutput {
    pub success: bool,
    pub processed: u32,
}

pub struct ProcessTask;

impl Workflow for ProcessTask {
    const NAME: &'static str = "process_task";
    type Input = ProcessTaskInput;
    type Output = ProcessTaskOutput;

    fn config(&self) -> runstone::WorkflowConfig {
        runstone::WorkflowConfig {
            timeout: std::time::Duration::from_secs(60),
            ..Default::default()
        }
    }

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            // Publish start event (checkpointed — replays skip the publish).
            ctx.realtime()
                .publish(
                    "task-start",
                    TASK_CHANNEL,
                    "started",
                    serde_json::json!({
                        "taskId": input.task_id,
                        "timestamp": crate::util::now_millis() as u64,
                    }),
                )
                .await?;

            let mut processed = 0u32;
            for i in 0..=input.steps {
                let percent = ((i as f64 / input.steps as f64) * 100.0).round() as u64;

                // Progress update — each publish is its own named step.
                let step_name = format!("progress-{i}");
                ctx.realtime()
                    .publish(
                        &step_name,
                        TASK_CHANNEL,
                        "progress",
                        serde_json::json!({
                            "taskId": input.task_id,
                            "percent": percent,
                            "step": i,
                            "total": input.steps,
                        }),
                    )
                    .await?;

                // Simulate work (shortened from the TS 1s for demo speed).
                ctx.sleep(&format!("work-{i}"), std::time::Duration::from_millis(150))
                    .await?;
                processed += 1;
            }

            ctx.realtime()
                .publish(
                    "task-complete",
                    TASK_CHANNEL,
                    "completed",
                    serde_json::json!({
                        "taskId": input.task_id,
                        "result": format!("Processed {} steps", processed),
                        "timestamp": crate::util::now_millis() as u64,
                    }),
                )
                .await?;

            Ok(ProcessTaskOutput {
                success: true,
                processed,
            })
        })
    }
}
