/**
 * Full worker example: defines workflows in TypeScript, starts a worker that
 * auto-registers them with the Rust engine, then triggers a run and waits for
 * the result.
 *
 * The Rust server starts empty — no workflow definitions needed in Rust code.
 * The worker announces its capabilities on connect, and the engine routes
 * incoming triggers to it automatically.
 *
 * Run:
 *   cargo run --bin http-server          # terminal 1
 *   bun examples/worker-demo.ts          # terminal 2
 */
import { createWorkflowClient, createWorker, defineWorkflow } from "../src/index.js";
import { z } from "zod";

// ── Workflow definitions ──────────────────────────────────────────────────────
// These are the only place workflow logic is defined. No Rust equivalent needed.

const sendInvoice = defineWorkflow({
  name: "send_invoice",
  input: z.object({ customer: z.string(), amount: z.number() }),
  output: z.object({ invoice_id: z.string(), sent_to: z.string() }),
  handler: async (ctx, input) => {
    ctx.log(`invoicing ${input.customer} for ${input.amount}`);
    const invoiceId = await ctx.step("create-invoice", async () => `inv_${Date.now()}`);
    await ctx.step("send-email", async () => {
      ctx.log(`emailing invoice ${invoiceId} to ${input.customer}`);
    });
    return { invoice_id: invoiceId, sent_to: input.customer };
  },
});

const processRefund = defineWorkflow({
  name: "process_refund",
  input: z.object({ invoice_id: z.string(), reason: z.string() }),
  output: z.object({ refund_id: z.string(), status: z.string() }),
  handler: async (ctx, input) => {
    ctx.log(`processing refund for invoice ${input.invoice_id}: ${input.reason}`);
    const refundId = await ctx.step("issue-refund", async () => `ref_${Date.now()}`);
    await ctx.step("notify-customer", async () => {
      ctx.log(`customer notified of refund ${refundId}`);
    });
    return { refund_id: refundId, status: "issued" };
  },
});

// ── Main ──────────────────────────────────────────────────────────────────────

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Worker auto-registers all workflows on start() — no Rust code changes needed.
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [sendInvoice, processRefund],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("worker started — send_invoice and process_refund registered with engine");

  // Health check shows dynamically registered workflows.
  const health = await client.health();
  console.log("engine health:", health);

  // Trigger send_invoice — executed entirely in this TypeScript process.
  const invoiceRun = await client.trigger(sendInvoice, {
    customer: "Acme Pharmacy",
    amount: 249.5,
  });
  console.log("triggered send_invoice:", invoiceRun.id);
  const invoiceResult = await invoiceRun.wait({ timeoutMs: 10_000 });
  console.log("result:", invoiceResult); // { invoice_id: "inv_...", sent_to: "Acme Pharmacy" }

  // Trigger process_refund.
  const refundRun = await client.trigger(processRefund, {
    invoice_id: invoiceResult.invoice_id,
    reason: "duplicate charge",
  });
  console.log("triggered process_refund:", refundRun.id);
  const refundResult = await refundRun.wait({ timeoutMs: 10_000 });
  console.log("result:", refundResult); // { refund_id: "ref_...", status: "issued" }

  await worker.stop();
  console.log("worker stopped and unregistered from engine");

  process.exit(0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
