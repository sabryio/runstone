//! Realtime Progress Tracking Example — embedded Rust equivalent of
//! `sdks/typescript/examples/realtime-progress/index.ts`.
//!
//! The TS version needs three terminals (engine, worker, client) and SSE.
//! In-process there is no wire: the workflow publishes to the realtime bus
//! via `ctx.realtime().publish(...)`, and this binary subscribes on the same
//! bus directly, printing live progress as the run executes.
//!
//! Run:
//!   cargo run -p embedded-examples --bin realtime-progress

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::task::{ProcessTask, TASK_CHANNEL};
use futures::StreamExt;
use runstone::{ChannelFilter, RealtimeBus, Registry};

#[tokio::main]
async fn main() {
    util::init_logging();

    let mut registry = Registry::new();
    registry.register(ProcessTask);
    let store = runstone::MemoryStateStore::new();
    let bus = runstone::MemoryEventBus::new();
    let realtime = std::sync::Arc::new(runstone::BroadcastRealtimeBus::new());
    let orch = std::sync::Arc::new(runstone::Orchestrator::new(
        registry,
        store,
        bus.clone(),
        bus,
        realtime.clone(),
    ));
    println!("✅ engine started in-process\n");

    // Trigger first so we can filter by run id (as the TS client does).
    println!("🚀 Triggering workflow...\n");
    let run_id = orch
        .trigger(
            "process_task",
            serde_json::json!({ "task_id": "task-123", "steps": 10 }),
        )
        .await
        .unwrap();
    println!("✅ Workflow triggered: {run_id}\n");

    // Subscribe BEFORE the workflow gets far — filter to this run's messages.
    let mut stream = realtime
        .subscribe(
            TASK_CHANNEL,
            &["started", "progress", "completed"],
            Some(ChannelFilter {
                run_id: Some(run_id),
            }),
        )
        .await
        .unwrap();

    while let Some(msg) = stream.next().await {
        let ts = msg.timestamp.format("%H:%M:%S");
        match msg.topic.as_str() {
            "started" => {
                println!(
                    "[{ts}] 🎬 Task started: {}",
                    msg.data["taskId"].as_str().unwrap_or("?")
                );
            }
            "progress" => {
                let percent = msg.data["percent"].as_u64().unwrap_or(0);
                let step = msg.data["step"].as_u64().unwrap_or(0);
                let total = msg.data["total"].as_u64().unwrap_or(0);
                let filled = (percent / 5) as usize;
                let bar = "█".repeat(filled) + &"░".repeat(20 - filled);
                println!("[{ts}] ⏳ Progress: [{bar}] {percent}% ({step}/{total})");
            }
            "completed" => {
                println!(
                    "[{ts}] ✅ Task completed: {}",
                    msg.data["result"].as_str().unwrap_or("?")
                );
                break;
            }
            _ => {}
        }
    }

    // Final result.
    let snap = util::wait_for_run(&orch, run_id, Duration::from_secs(30)).await;
    match snap.status {
        runstone::RunStatus::Completed { output } => {
            println!(
                "📦 Final result: {}",
                serde_json::to_string(&output).unwrap()
            )
        }
        other => panic!("expected Completed, got {}", other.label()),
    }

    println!("\n✓ done");
}
