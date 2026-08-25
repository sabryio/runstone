//! Failure Handler Example — embedded Rust equivalent of
//! `sdks/typescript/examples/failure-handler/index.ts`.
//!
//! The engine emits `workflow/run.failed` whenever a run exhausts its retries.
//! A subscribed handler workflow reacts automatically — no polling wiring.
//!
//! Run:
//!   cargo run -p embedded-examples --bin failure-handler

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::datadog::{FlakyImportInput, FlakyImporter, SendFailuresToDatadog};
use workflow_engine::Registry;

#[tokio::main]
async fn main() {
    util::init_logging();

    let mut registry = Registry::new();
    registry.register(FlakyImporter);
    registry.register(SendFailuresToDatadog);
    // The system-event subscription ("on: workflowRunFailed" in TS):
    registry.subscribe("workflow/run.failed", "send_failures_to_datadog", |p| p);
    let orch = util::engine(registry);
    println!("✓ engine started — flaky_importer + send_failures_to_datadog registered\n");

    // ── Demo 1: trigger a failing workflow ────────────────────────────────
    println!("═══ Demo 1: Trigger a Failing Workflow ═══\n");
    println!("→ Triggering flaky_importer (will fail on fetch-file step)...");

    let input = FlakyImportInput {
        file: "s3://acme-uploads/JVLO6YWS42IXEIGO.csv".into(),
        user_id: "user_0xp3wqz7vumcvajt".into(),
    };
    let failing_run = orch
        .trigger("flaky_importer", serde_json::to_value(&input).unwrap())
        .await
        .unwrap();
    println!("  run_id: {failing_run}\n");

    // Wait for the run to fail.
    println!("→ Waiting for run to fail...");
    let snap = loop {
        let s = orch.get_run(failing_run).await.unwrap();
        if s.status.is_terminal() {
            break s;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    match snap.status {
        workflow_engine::RunStatus::Failed { error } => {
            println!("  ✓ Run failed as expected: {error}\n")
        }
        other => panic!("expected failure, got {}", other.label()),
    }

    // ── Demo 2: the failure handler fires automatically ───────────────────
    println!("═══ Demo 2: Failure Handler Fires Automatically ═══\n");
    println!("→ Engine emitted workflow/run.failed — waiting for Datadog handler...");

    let handler = util::wait_for_completed_workflow(
        &orch,
        "send_failures_to_datadog",
        Duration::from_secs(15),
    )
    .await;
    println!("  ✓ Datadog handler completed: {}\n", handler.id);

    let history = orch.history(handler.id).await.unwrap();
    println!("→ Step trace:");
    for step in &history {
        let icon = if step.result.is_ok() { "✓" } else { "✗" };
        println!(
            "  {icon} {:<24} @ {}",
            step.name,
            step.recorded_at.format("%H:%M:%S")
        );
        if let Ok(v) = &step.result {
            if let Some(status) = v["data"]["status"].as_str() {
                println!(
                    "    status: {status}, event.id: {}",
                    v["data"]["event"]["id"]
                );
            }
        }
    }

    // ── Demo 3: payload mapping vs Inngest ────────────────────────────────
    println!("\n═══ Demo 3: Field Mapping (Inngest → This Engine) ═══\n");
    println!("→ workflow/run.failed payload sent to handler:");
    println!("  error.message:  \"invalid status code: 500 — storage service unavailable\"");
    println!("  workflow_id:    \"flaky_importer\"   (cf. function_id in Inngest)");
    println!("  run_id:         \"{failing_run}\"");
    println!(
        "  input:          {{ file: {:?}, userId: {:?} }}",
        input.file, input.user_id
    );
    println!();
    println!("→ Inngest vs This Engine:");
    println!("  Inngest                          This Engine");
    println!("  ──────────────────────────────   ──────────────────────────────────────");
    println!("  event: \"inngest/function.failed\"  subscribe(\"workflow/run.failed\", …)");
    println!("  event.data.function_id            event.workflow_id");
    println!("  event.data.run_id                 event.run_id");
    println!("  event.data.error.message          event.error.message");
    println!("  step.run(name, fn)                ctx.step(name, fn)");

    println!("\n✓ done");
}
