//! Full Demo — all workflows combined. Embedded Rust equivalent of
//! `sdks/typescript/examples/full-demo/index.ts`.
//!
//! Run:
//!   cargo run -p embedded-examples --bin full-demo

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::flight::BookFlight;
use embedded_examples::workflows::invoice::{
    InvoiceOutput, ProcessRefund, RefundOutput, SendInvoice,
};
use runstone::{Registry, RunFilter};

#[tokio::main]
async fn main() {
    util::init_logging();

    // Worker auto-registers all workflows on start() → registry.register here.
    let mut registry = Registry::new();
    registry.register(SendInvoice);
    registry.register(ProcessRefund);
    registry.register(BookFlight);
    let orch = util::engine(registry);
    println!("✓ engine started in-process — 3 workflows registered\n");

    println!(
        "→ Registered workflows: {}",
        orch.registered_workflows().join(", ")
    );

    // ── Demo 1: invoice workflow ──────────────────────────────────────────
    println!("\n═══ Demo 1: Invoice Workflow ═══");
    let invoice_run = orch
        .trigger(
            "send_invoice",
            serde_json::json!({ "customer": "Acme Pharmacy", "amount": 249.5 }),
        )
        .await
        .unwrap();
    println!("  Triggered send_invoice: {invoice_run}");
    let out = util::wait_for_output(&orch, invoice_run, Duration::from_secs(10)).await;
    let invoice: InvoiceOutput = serde_json::from_value(out).unwrap();
    println!(
        "  ✓ Result: {} sent to {}\n",
        invoice.invoice_id, invoice.sent_to
    );

    // ── Demo 2: refund workflow ───────────────────────────────────────────
    println!("═══ Demo 2: Refund Workflow ═══");
    let refund_run = orch
        .trigger(
            "process_refund",
            serde_json::json!({
                "invoice_id": invoice.invoice_id,
                "reason": "duplicate charge",
            }),
        )
        .await
        .unwrap();
    println!("  Triggered process_refund: {refund_run}");
    let out = util::wait_for_output(&orch, refund_run, Duration::from_secs(10)).await;
    let refund: RefundOutput = serde_json::from_value(out).unwrap();
    println!("  ✓ Result: {} ({})\n", refund.refund_id, refund.status);

    // ── Demo 3: flight booking (Inngest-style) ────────────────────────────
    println!("═══ Demo 3: Flight Booking (Inngest-style) ═══");
    let flight_run = orch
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
    println!("  Triggered book_flight: {flight_run}");
    let out = util::wait_for_output(&orch, flight_run, Duration::from_secs(30)).await;
    println!(
        "  ✓ Confirmation: {}",
        out["confirmation"]["confirmation_number"].as_str().unwrap()
    );
    println!("  ✓ PNR: {}", out["reservation"]["pnr"].as_str().unwrap());
    println!(
        "  ✓ Transaction: {}",
        out["payment"]["transaction_id"].as_str().unwrap()
    );

    // ── Step history for flight booking ───────────────────────────────────
    println!("\n→ Step history for book_flight:");
    let history = orch.history(flight_run).await.unwrap();
    util::print_history(&history);

    // ── Recent runs ───────────────────────────────────────────────────────
    println!("\n→ Recent runs:");
    let page = orch
        .list_runs(RunFilter {
            limit: Some(5),
            ..Default::default()
        })
        .await
        .unwrap();
    for run in &page.items {
        println!("  {:<20} {} ({})", run.workflow, run.id, run.status.label());
    }

    println!("\n✓ done");
}
