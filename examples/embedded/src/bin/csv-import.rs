//! CSV Import Example — event-triggered workflow. Embedded Rust equivalent of
//! `sdks/typescript/examples/csv-import/index.ts`.
//!
//! Mirrors Inngest's `inngest.send()` → `getRunOutput()` pattern:
//! publish an event, resolve the run(s) it spawned via `event_id`, await output.
//!
//! Run:
//!   cargo run -p embedded-examples --bin csv-import

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::csv::{CsvImportOutput, CsvUploadedEvent, ProcessCsv};
use workflow_engine::{Event, Registry, RunFilter};

#[tokio::main]
async fn main() {
    util::init_logging();

    let mut registry = Registry::new();
    registry.register(ProcessCsv);
    // The subscription the TS example wires in main.rs ("on: csvUploadedEvent"):
    registry.subscribe(CsvUploadedEvent::NAME, "process_csv", |p| p);
    let orch = util::engine(registry);
    println!("✓ engine started in-process — process_csv registered + subscribed\n");

    // ── Demo 1: publish event → await output ──────────────────────────────
    println!("═══ Demo 1: Publish Event → Await Output ═══\n");
    println!("→ Publishing 'imports/csv.uploaded' event...");
    let payload = serde_json::to_value(CsvUploadedEvent {
        file: "https://s3.amazonaws.com/acme-uploads/user_0xp3wqz7vumcvajt/JVLO6YWS42IXEIGO.csv"
            .into(),
        user_id: "user_0xp3wqz7vumcvajt".into(),
    })
    .unwrap();
    let (event_id, deliveries) = orch.publish(CsvUploadedEvent::NAME, payload).await.unwrap();
    println!("  event_id: {event_id}");
    println!("  fan-out triggered {} run(s)\n", deliveries.len());

    let page = orch
        .list_runs(RunFilter {
            event_id: Some(event_id),
            ..Default::default()
        })
        .await
        .unwrap();
    let run_id = page.items[0].id;
    println!("→ Waiting for run {run_id} to complete...");
    let out = util::wait_for_output(&orch, run_id, Duration::from_secs(30)).await;
    let result: CsvImportOutput = serde_json::from_value(out).unwrap();

    println!("\n✓ Import complete!\n");
    println!("→ Output:");
    println!("  status:          {}", result.status);
    println!("  processed_items: {}", result.processed_items);
    println!("  failed_items:    {}", result.failed_items);

    // ── Demo 2: runs linked to the event ──────────────────────────────────
    println!("\n═══ Demo 2: Check Run Metadata ═══\n");
    let page = orch
        .list_runs(RunFilter {
            event_id: Some(event_id),
            ..Default::default()
        })
        .await
        .unwrap();
    println!("→ Runs linked to event {event_id}:");
    for r in &page.items {
        println!(
            "  {}  workflow={}  status={}",
            r.id,
            r.workflow,
            r.status.label()
        );
    }

    // ── Execution trace ───────────────────────────────────────────────────
    println!("\n→ Execution trace:");
    let history = orch.history(run_id).await.unwrap();
    util::print_history_timed(&history);

    println!("\n✓ done");
}
