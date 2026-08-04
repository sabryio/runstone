use domain::{Context, Workflow, WorkflowError};
use engine::Registry;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use testing::test_client;

#[derive(Debug, Serialize, Deserialize)]
struct SleepyInput {
    seconds: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct SleepyOutput {
    a: i32,
    b: i32,
}

/// Runs step-a, sleeps for `seconds` (virtual time in tests), then runs
/// step-b. Used to exercise both TestClock::advance_time and mock_step:
/// step-b's real closure returns 2, so if a mocked value shows up instead,
/// we know the mock actually intercepted execution rather than being ignored.
struct SleepyWorkflow;

impl Workflow for SleepyWorkflow {
    const NAME: &'static str = "sleepy";
    type Input = SleepyInput;
    type Output = SleepyOutput;

    fn run(&self, ctx: Context, input: Self::Input) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            let a: i32 = ctx.step("step-a", || async { Ok(1) }).await?;
            ctx.sleep("wait", Duration::from_secs(input.seconds)).await?;
            let b: i32 = ctx.step("step-b", || async { Ok(2) }).await?;
            Ok(SleepyOutput { a, b })
        })
    }
}

#[tokio::test]
async fn test_clock_fast_forwards_ctx_sleep() {
    let mut registry = Registry::new();
    registry.register(SleepyWorkflow);
    let (orchestrator, test_engine) = test_client(registry);

    let start = std::time::Instant::now();
    let run_id = orchestrator
        .trigger("sleepy", serde_json::json!({ "seconds": 3600 }))
        .await
        .unwrap();

    // Give the spawned task a moment to run step-a and reach ctx.sleep —
    // step-a's closure is synchronous, so this is reliably fast in practice.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Without TestClock this would take a full simulated hour; advance_time
    // releases it instantly.
    test_engine.advance_time(Duration::from_secs(3600));

    let mut snapshot = orchestrator.get_run(run_id).await.unwrap();
    for _ in 0..50 {
        if matches!(snapshot.status, domain::RunStatus::Completed { .. }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        snapshot = orchestrator.get_run(run_id).await.unwrap();
    }

    assert!(
        matches!(snapshot.status, domain::RunStatus::Completed { .. }),
        "expected run to complete, got {:?}",
        snapshot.status
    );
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "test took {:?} — TestClock did not actually fast-forward the sleep",
        start.elapsed()
    );

    test_engine.assert_step_ran(run_id, "step-a").await;
    test_engine.assert_step_ran(run_id, "step-b").await;
}

#[tokio::test]
async fn test_mock_step_intercepts_execution() {
    let mut registry = Registry::new();
    registry.register(SleepyWorkflow);
    let (orchestrator, test_engine) = test_client(registry);

    let run_id = orchestrator
        .trigger("sleepy", serde_json::json!({ "seconds": 1 }))
        .await
        .unwrap();

    // Let step-a finish and the task settle into ctx.sleep before mocking
    // step-b — mocking must happen before the real step-b closure runs.
    tokio::time::sleep(Duration::from_millis(50)).await;
    test_engine.mock_step::<i32>(run_id, "step-b", Ok(99)).await.unwrap();
    test_engine.advance_time(Duration::from_secs(1));

    let mut snapshot = orchestrator.get_run(run_id).await.unwrap();
    for _ in 0..50 {
        if matches!(snapshot.status, domain::RunStatus::Completed { .. }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        snapshot = orchestrator.get_run(run_id).await.unwrap();
    }

    match snapshot.status {
        domain::RunStatus::Completed { output } => {
            let out: SleepyOutput = serde_json::from_value(output).unwrap();
            assert_eq!(out.a, 1, "step-a should have run for real");
            assert_eq!(out.b, 99, "step-b should have returned the MOCKED value, not the real 2");
        }
        other => panic!("expected Completed, got {other:?}"),
    }
}
