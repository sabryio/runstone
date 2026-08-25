//! Scheduled One-Off Reminder Demo — embedded Rust equivalent of
//! `sdks/typescript/examples/scheduled-reminder/index.ts`.
//!
//! Schedules runs at future times without holding anything open. Demo delays
//! are scaled (5 min → 2 s, 30 s → 1 s).
//!
//! Run:
//!   cargo run -p embedded-examples --bin scheduled-reminder

use std::time::Duration;

use chrono::Utc;
use embedded_examples::util;
use embedded_examples::workflows::reminder::{EmailResult, SendReminder};
use workflow_engine::Registry;

#[tokio::main]
async fn main() {
    util::init_logging();

    let mut registry = Registry::new();
    registry.register(SendReminder);
    let orch = util::engine(registry);
    println!("✓ engine started in-process — send_reminder registered\n");

    // ── Scenario 1: immediate execution ───────────────────────────────────
    println!("═══ Scenario 1: Immediate Execution ═══\n");
    let immediate_run = orch
        .trigger(
            "send_reminder",
            serde_json::json!({
                "user": { "email": "johnny.utah@fbi.gov" },
                "message": "Your meeting starts in 5 minutes!",
            }),
        )
        .await
        .unwrap();
    println!("→ Triggered immediately: {immediate_run}");
    let out = util::wait_for_output(&orch, immediate_run, Duration::from_secs(10)).await;
    let email: EmailResult = serde_json::from_value(out).unwrap();
    println!("✓ Email sent: {}\n", email.id);

    // ── Scenario 2: scheduled for the future ("5 minutes") ────────────────
    println!("═══ Scenario 2: Scheduled Execution (demo: 2 seconds) ═══\n");
    let scheduled_time = Utc::now() + chrono::Duration::seconds(2);
    println!("→ Scheduling reminder for: {}", scheduled_time.to_rfc3339());
    let scheduled_run = orch
        .schedule(
            "send_reminder",
            serde_json::json!({
                "user": { "email": "bodhi@surfers.com" },
                "message": "Don't forget to catch the wave at 3pm",
            }),
            scheduled_time,
        )
        .await
        .unwrap();
    println!("→ Scheduled run ID: {scheduled_run}");
    println!("→ Workflow will execute at the scheduled time\n");

    // ── Scenario 3: short delay and wait ──────────────────────────────────
    println!("═══ Scenario 3: Short Delay (demo: 1 second) ═══\n");
    let short_time = Utc::now() + chrono::Duration::seconds(1);
    println!("→ Scheduling reminder for: {}", short_time.to_rfc3339());
    let short_run = orch
        .schedule(
            "send_reminder",
            serde_json::json!({
                "user": { "email": "pappas@fbi.gov" },
                "message": "The Ex-Presidents are hitting another bank!",
            }),
            short_time,
        )
        .await
        .unwrap();
    println!("→ Scheduled run ID: {short_run}");
    println!("→ Waiting for it to execute...\n");

    match tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let s = orch.get_run(short_run).await.unwrap();
            if matches!(s.status, workflow_engine::RunStatus::Completed { .. }) {
                break s;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    {
        Ok(snap) => {
            let out: EmailResult =
                serde_json::from_value(snap.into_completed_output()).unwrap();
            println!("✓ Scheduled email sent after delay: {}", out.id);
        }
        Err(_) => println!("⚠️  Still pending or timed out"),
    }

    // ── Pattern comparison ────────────────────────────────────────────────
    println!("\n═══ Pattern Comparison ═══\n");
    println!("Inngest                              Workflow Engine (Rust embedded)");
    println!("──────────────────────────────────   ─────────────────────────────────");
    println!("await client.schedule(workflow,      orch.schedule(\"send_reminder\",");
    println!("  {{ user, message }},                  input,");
    println!("  new Date(Date.now()+5*60*1000))       Utc::now() + 5*60s)");
    println!();
    println!("Event triggers at ts time            Workflow executes at scheduled time");

    println!("\n✓ done");
}

trait CompletedOutput {
    fn into_completed_output(self) -> serde_json::Value;
}
impl CompletedOutput for workflow_engine::RunSnapshot {
    fn into_completed_output(self) -> serde_json::Value {
        match self.status {
            workflow_engine::RunStatus::Completed { output } => output,
            other => panic!("expected Completed, got {}", other.label()),
        }
    }
}
