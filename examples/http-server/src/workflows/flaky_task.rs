use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use workflow_engine::{Context, Workflow, WorkflowConfig, WorkflowError};

#[derive(Debug, Serialize, Deserialize)]
pub struct FlakyInput {
    pub should_fail: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FlakyOutput {
    pub done: bool,
}

/// Deliberately fails when `should_fail` is true — used to exercise the
/// dead-letter queue and AdminClient::requeue_dead_letter end to end.
pub struct FlakyTask;

impl Workflow for FlakyTask {
    const NAME: &'static str = "flaky_task";
    type Input = FlakyInput;
    type Output = FlakyOutput;

    fn config(&self) -> WorkflowConfig {
        WorkflowConfig {
            retry: workflow_engine::RetryPolicy {
                max_attempts: 1,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            ctx.step("maybe-fail", || async move {
                if input.should_fail {
                    Err(WorkflowError::StepFailed {
                        step: "maybe-fail".to_string(),
                        cause: "simulated failure".to_string(),
                        attempt: 1,
                    })
                } else {
                    Ok(true)
                }
            })
            .await?;
            Ok(FlakyOutput { done: true })
        })
    }
}
