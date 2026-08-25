//! Flight Booking Example — Inngest-style checkpointed steps. Embedded Rust
//! equivalent of `sdks/typescript/examples/flight-booking/index.ts`.
//!
//! Run:
//!   cargo run -p embedded-examples --bin flight-booking

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::flight::BookFlight;
use workflow_engine::Registry;

#[tokio::main]
async fn main() {
    util::init_logging();

    let mut registry = Registry::new();
    registry.register(BookFlight);
    let orch = util::engine(registry);
    println!("✓ engine started in-process — book_flight registered\n");

    // Trigger a flight booking.
    println!("→ Booking flight: SFO → JFK on 2026-08-15");
    let run_id = orch
        .trigger(
            "book_flight",
            serde_json::json!({
                "origin": "SFO",
                "destination": "JFK",
                "date": "2026-08-15",
            }),
        )
        .await
        .unwrap();
    println!("  Run ID: {run_id}\n");

    println!("→ Waiting for workflow to complete...");
    let snap = util::wait_for_run(&orch, run_id, Duration::from_secs(30)).await;
    let out: serde_json::Value = match snap.status {
        workflow_engine::RunStatus::Completed { output } => output,
        other => panic!("expected Completed, got {}", other.label()),
    };
    println!("✓ Booking complete!\n");

    println!("→ Booking details:");
    println!(
        "  Confirmation: {}",
        out["confirmation"]["confirmation_number"].as_str().unwrap()
    );
    println!("  PNR: {}", out["reservation"]["pnr"].as_str().unwrap());
    println!(
        "  Flight: {} (seat {})",
        out["reservation"]["flight_number"].as_str().unwrap(),
        out["reservation"]["seat"].as_str().unwrap()
    );
    println!(
        "  Transaction: {} (${})",
        out["payment"]["transaction_id"].as_str().unwrap(),
        out["payment"]["amount"]
    );

    // Step-by-step execution trace.
    let history = orch.history(run_id).await.unwrap();
    println!("\n→ Step-by-step execution trace:");
    util::print_history_timed(&history);

    println!("\n✓ done");
}
