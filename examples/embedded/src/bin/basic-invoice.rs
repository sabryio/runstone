//! Basic Invoice Example — embedded Rust equivalent of
//! `sdks/typescript/examples/basic-invoice/index.ts`.
//!
//! Demonstrates simple workflows with step checkpointing: send_invoice and
//! process_refund, run entirely in-process (no HTTP server, no worker).
//!
//! Run:
//!   cargo run -p embedded-examples --bin basic-invoice

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::invoice::{
    InvoiceOutput, ProcessRefund, RefundOutput, SendInvoice,
};
use runstone::Registry;

#[tokio::main]
async fn main() {
    util::init_logging();

    // "Worker start" = registering workflows; "client" = the Orchestrator.
    let mut registry = Registry::new();
    registry.register(SendInvoice);
    registry.register(ProcessRefund);
    let orch = util::engine(registry);
    println!("✓ engine started in-process — workflows registered\n");

    // → Triggering send_invoice
    println!("→ Triggering send_invoice...");
    let invoice_run = orch
        .trigger(
            "send_invoice",
            serde_json::json!({ "customer": "Acme Pharmacy", "amount": 249.5 }),
        )
        .await
        .unwrap();
    println!("  Run ID: {invoice_run}");
    let out = util::wait_for_output(&orch, invoice_run, Duration::from_secs(10)).await;
    let invoice: InvoiceOutput = serde_json::from_value(out).unwrap();
    println!("  ✓ Invoice sent: {}\n", invoice.invoice_id);

    // → Triggering process_refund
    println!("→ Triggering process_refund...");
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
    println!("  Run ID: {refund_run}");
    let out = util::wait_for_output(&orch, refund_run, Duration::from_secs(10)).await;
    let refund: RefundOutput = serde_json::from_value(out).unwrap();
    println!("  ✓ Refund issued: {}\n", refund.refund_id);

    // Step history for the refund workflow.
    let history = orch.history(refund_run).await.unwrap();
    println!("→ Step history for refund workflow:");
    util::print_history(&history);

    println!("\n✓ done");
}
