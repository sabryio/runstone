/**
 * Client-only example: triggers a workflow that is already registered by a
 * running worker, waits for the result, and queries run history.
 *
 * The client only needs the workflow name and schemas — no handler, no stub,
 * no knowledge of where the workflow actually executes.
 *
 * Run:
 *   cargo run --bin http-server          # terminal 1
 *   bun examples/worker-demo.ts          # terminal 2  (registers + executes)
 *   bun examples/trigger.ts              # terminal 3  (client only)
 */
import { createWorkflowClient, defineWorkflow, defineEvent } from "../src/index.js";
import { z } from "zod";

// Schema-only definition — used for typed trigger() calls and output inference.
// No handler needed here; execution happens in the worker process.
const sendInvoice = defineWorkflow({
  name: "send_invoice",
  input: z.object({ customer: z.string(), amount: z.number() }),
  output: z.object({ invoice_id: z.string(), sent_to: z.string() }),
});

const orderPlaced = defineEvent("order.placed", z.object({ customer: z.string(), amount: z.number() }));

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  const health = await client.health();
  console.log("engine health:", health);
  // { status: "ok", workflows: ["send_invoice", "process_refund"] }

  // Trigger a run — fully typed, result inferred as { invoice_id: string, sent_to: string }
  const run = await client.trigger(sendInvoice, { customer: "Acme Pharmacy", amount: 249.5 });
  console.log("triggered run:", run.id);

  const result = await run.wait({ timeoutMs: 10_000 });
  console.log("result:", result);

  // Idempotent trigger — same key returns the existing run, not a new one
  const run2 = await client.trigger(
    sendInvoice,
    { customer: "Beta Labs", amount: 99.0 },
    { idempotencyKey: "invoice-beta-labs-001" },
  );
  console.log("idempotent run:", run2.id);

  // Publish an event — fans out to all subscribed workflows
  await client.publish(orderPlaced, { customer: "Gamma Corp", amount: 500.0 });
  console.log("published order.placed");

  // Step-by-step trace
  const history = await client.history(run.id);
  console.log("steps:", history.map((s) => s.name));

  // List recent runs
  const page = await client.runs().workflow("send_invoice").limit(5).list();
  console.log("recent runs:", page.items.length);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
