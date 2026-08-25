//! Equivalent of `failure-handler/failure-handler.workflow.ts` — reacts to the
//! engine's automatic `workflow/run.failed` system event (the analog of
//! Inngest's `inngest/function.failed`) and forwards failures to Datadog.

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use workflow_engine::{Context, RunFailedPayload, Workflow, WorkflowError};

fn create_datadog_event(title: &str, text: &str, tags: &[String]) -> serde_json::Value {
    println!("[datadog] createEvent — {title}");
    serde_json::json!({
        "status": "ok",
        "event": { "id": crate::util::now_millis() as u64, "title": title, "text": text, "tags": tags },
    })
}

/// Input is the engine's own failure payload (`on: workflowRunFailed` in TS) —
/// the subscription wires `workflow/run.failed` to this workflow with an
/// identity map, so the payload arrives as-is.
pub struct SendFailuresToDatadog;

impl Workflow for SendFailuresToDatadog {
    const NAME: &'static str = "send_failures_to_datadog";
    type Input = RunFailedPayload;
    type Output = serde_json::Value;

    fn run(
        &self,
        ctx: Context,
        event: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            let data: serde_json::Value = ctx
                .step("send-event-to-datadog", || async {
                    ctx.log(&format!(
                        "sending failure for '{}' to Datadog",
                        event.workflow_id
                    ));
                    Ok(create_datadog_event(
                        "Workflow Run Failed",
                        &format!(
                            "The {} workflow failed with the error: {}",
                            event.workflow_id, event.error.message
                        ),
                        &[
                            format!("workflow_id:{}", event.workflow_id),
                            format!("run_id:{}", event.run_id),
                        ],
                    ))
                })
                .await?;
            Ok(serde_json::json!({ "message": "Event sent successfully", "data": data }))
        })
    }
}

/// A deliberately failing workflow that triggers the handler above.
#[derive(Debug, Serialize, Deserialize)]
pub struct FlakyImportInput {
    pub file: String,
    pub user_id: String,
}

pub struct FlakyImporter;

impl Workflow for FlakyImporter {
    const NAME: &'static str = "flaky_importer";
    type Input = FlakyImportInput;
    type Output = serde_json::Value;

    fn config(&self) -> workflow_engine::WorkflowConfig {
        // Fail fast for demo purposes (the TS version exhausts quickly too).
        workflow_engine::WorkflowConfig {
            retry: workflow_engine::RetryPolicy {
                max_attempts: 2,
                backoff: workflow_engine::BackoffStrategy::Fixed(std::time::Duration::from_millis(
                    100,
                )),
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
            ctx.step("fetch-file", || async {
                ctx.log(&format!("fetching {}", input.file));
                Err::<serde_json::Value, WorkflowError>(WorkflowError::Fatal {
                    step: "fetch-file".into(),
                    cause: "invalid status code: 500 — storage service unavailable".into(),
                })
            })
            .await?;
            unreachable!("fetch-file always fails");
        })
    }
}
