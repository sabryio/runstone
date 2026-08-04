/**
 * Full Demo — All Workflows Combined
 *
 * Demonstrates all example workflows in a single worker:
 * - send_invoice / process_refund (basic workflows)
 * - book_flight (Inngest-style step checkpointing)
 *
 * Run:
 *   cargo run --bin http-server          # terminal 1 (Rust engine)
 *   bun examples/full-demo/index.ts      # terminal 2 (TypeScript worker)
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import { sendInvoice } from "../basic-invoice/send-invoice.workflow.js";
import { processRefund } from "../basic-invoice/process-refund.workflow.js";
import { bookFlight } from "../flight-booking/book-flight.workflow.js";

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Worker auto-registers all workflows on start()
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [sendInvoice, processRefund, bookFlight],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — 3 workflows registered\n");

  // Health check shows all registered workflows
  const health = await client.health();
  console.log("→ Engine health:", health);
  console.log(`  Workflows: ${health.workflows.join(", ")}\n`);

  // ── Demo 1: Invoice workflow ──────────────────────────────────────────
  console.log("═══ Demo 1: Invoice Workflow ═══");
  const invoiceRun = await client.trigger(sendInvoice, {
    customer: "Acme Pharmacy",
    amount: 249.5,
  });
  console.log(`  Triggered send_invoice: ${invoiceRun.id}`);
  const invoiceResult = await invoiceRun.wait({ timeoutMs: 10_000 });
  console.log(`  ✓ Result: ${invoiceResult.invoice_id} sent to ${invoiceResult.sent_to}\n`);

  // ── Demo 2: Refund workflow ───────────────────────────────────────────
  console.log("═══ Demo 2: Refund Workflow ═══");
  const refundRun = await client.trigger(processRefund, {
    invoice_id: invoiceResult.invoice_id,
    reason: "duplicate charge",
  });
  console.log(`  Triggered process_refund: ${refundRun.id}`);
  const refundResult = await refundRun.wait({ timeoutMs: 10_000 });
  console.log(`  ✓ Result: ${refundResult.refund_id} (${refundResult.status})\n`);

  // ── Demo 3: Flight booking (Inngest-style) ────────────────────────────
  console.log("═══ Demo 3: Flight Booking (Inngest-style) ═══");
  const flightRun = await client.trigger(bookFlight, {
    origin: "SFO",
    destination: "JFK",
    date: "2026-08-15",
  });
  console.log(`  Triggered book_flight: ${flightRun.id}`);
  const flightResult = await flightRun.wait({ timeoutMs: 30_000 });
  console.log(`  ✓ Confirmation: ${flightResult.confirmation.confirmationNumber}`);
  console.log(`  ✓ PNR: ${flightResult.reservation.pnr}`);
  console.log(`  ✓ Transaction: ${flightResult.payment.transactionId}\n`);

  // ── Step history for flight booking ───────────────────────────────────
  console.log("→ Step history for book_flight:");
  const history = await client.history(flightRun.id);
  for (const step of history) {
    const status = "Ok" in step.result ? "✓" : "✗";
    console.log(`  ${status} ${step.name}`);
  }

  // ── List recent runs ──────────────────────────────────────────────────
  console.log("\n→ Recent runs:");
  const page = await client.runs().limit(5).list();
  for (const run of page.items) {
    const status = run.status.state;
    console.log(`  ${run.workflow.padEnd(20)} ${run.id} (${status})`);
  }

  await worker.stop();
  console.log("\n✓ worker stopped and unregistered");

  process.exit(0);
}

main().catch((err) => {
  console.error("✗ error:", err);
  process.exit(1);
});
