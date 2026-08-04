import { createWorkflowClient, createWorker, defineWorkflow } from "../src/index.js";
import { z } from "zod";

const sendInvoice = defineWorkflow({
  name: "send_invoice",
  input: z.object({ customer: z.string(), amount: z.number() }),
  output: z.object({ invoice_id: z.string(), sent_to: z.string() }),
  handler: async (ctx: any, input: any) => {
    ctx.log(`invoicing ${input.customer} for ${input.amount}`);
    const invoiceId = await ctx.step("create-invoice", async () => `inv_${Date.now()}`);
    await ctx.step("send-email", async () => {
      ctx.log(`emailing invoice ${invoiceId} to ${input.customer}`);
    });
    return { invoice_id: invoiceId, sent_to: input.customer };
  },
});

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [sendInvoice],
    onError: (err: any) => console.error("worker error:", err),
  });
  worker.start();
  console.log("TS worker started, polling for send_invoice leases...");

  // Give the worker a moment to establish its long-poll before triggering.
  await new Promise((r) => setTimeout(r, 200));

  const run = await client.trigger(sendInvoice, { customer: "Acme Pharmacy", amount: 249.5 });
  console.log("triggered send_invoice run:", run.id);

  const result = await run.wait({ timeoutMs: 10000 });
  console.log("executed by the TS worker, result:", result);

  const stopStart = Date.now();
  await worker.stop();
  console.log(`worker.stop() returned in ${Date.now() - stopStart}ms`);

  process.exit(0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
