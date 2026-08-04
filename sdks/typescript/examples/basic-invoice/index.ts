/**
 * Basic Invoice Example
 *
 * Demonstrates simple workflows with step checkpointing:
 * - send_invoice: creates invoice and sends email
 * - process_refund: issues refund and notifies customer
 *
 * Each step is checkpointed. If a step fails, retry resumes from that step
 * without re-executing earlier successful steps.
 *
 * Run:
 *   cargo run --bin http-server               # terminal 1 (Rust engine)
 *   bun examples/basic-invoice/index.ts       # terminal 2 (TypeScript worker)
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import { sendInvoice } from "./send-invoice.workflow.js";
import { processRefund } from "./process-refund.workflow.js";

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Start worker — auto-registers workflows
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [sendInvoice, processRefund],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — workflows registered\n");

  // Trigger send_invoice
  console.log("→ Triggering send_invoice...");
  const invoiceRun = await client.trigger(sendInvoice, {
    customer: "Acme Pharmacy",
    amount: 249.5,
  });
  console.log(`  Run ID: ${invoiceRun.id}`);
  const invoiceResult = await invoiceRun.wait({ timeoutMs: 10_000 });
  console.log(`  ✓ Invoice sent: ${invoiceResult.invoice_id}\n`);

  // Trigger process_refund
  console.log("→ Triggering process_refund...");
  const refundRun = await client.trigger(processRefund, {
    invoice_id: invoiceResult.invoice_id,
    reason: "duplicate charge",
  });
  console.log(`  Run ID: ${refundRun.id}`);
  const refundResult = await refundRun.wait({ timeoutMs: 10_000 });
  console.log(`  ✓ Refund issued: ${refundResult.refund_id}\n`);

  // Show step history
  const history = await client.history(refundRun.id);
  console.log("→ Step history for refund workflow:");
  for (const step of history) {
    const status = "Ok" in step.result ? "✓" : "✗";
    console.log(`  ${status} ${step.name}`);
  }

  await worker.stop();
  console.log("\n✓ worker stopped");

  process.exit(0);
}

main().catch((err) => {
  console.error("✗ error:", err);
  process.exit(1);
});
