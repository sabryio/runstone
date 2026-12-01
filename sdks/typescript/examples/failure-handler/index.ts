/**
 * Failure Handler Example — Send Workflow Failures to Datadog
 *
 * Mirrors the Inngest "Send failures to Datadog" pattern:
 *
 *   // Inngest
 *   inngest.createFunction(
 *     { triggers: { event: "inngest/function.failed" } },
 *     async ({ event, step }) => {
 *       await step.run("send-event-to-datadog", async () => {
 *         await apiInstance.createEvent({ body: { ... } });
 *       });
 *     }
 *   );
 *
 *   // This engine
 *   const sendFailuresToDatadog = defineWorkflow({
 *     on: workflowRunFailed,   // ← "workflow/run.failed" system event
 *     handler: async (ctx, event) => {
 *       await ctx.step("send-event-to-datadog", async () => { ... });
 *     },
 *   });
 *
 * The engine automatically emits `workflow/run.failed` whenever any workflow
 * exhausts its retries. The failure handler reacts to it like any other
 * event-driven workflow — no polling, no manual wiring.
 *
 * Run:
 *   cargo run -p runstone-http                    # terminal 1 (Rust engine)
 *   bun examples/failure-handler/index.ts       # terminal 2 (TypeScript worker)
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import { sendFailuresToDatadog } from "./failure-handler.workflow.js";
import { defineWorkflow } from "../../src/index.js";
import { z } from "zod";

// ── A deliberately failing workflow — triggers the failure handler ─────────

const flakyImporter = defineWorkflow({
  name: "flaky_importer",
  input: z.object({ file: z.string(), userId: z.string() }),
  output: z.object({ imported: z.number() }),
  handler: async (ctx, input) => {
    await ctx.step("fetch-file", async () => {
      ctx.log(`fetching ${input.file}`);
      // Simulates a third-party API that is permanently down
      throw new Error(`invalid status code: 500 — storage service unavailable`);
    });
    return { imported: 0 };
  },
});

// ── Demo ──────────────────────────────────────────────────────────────────────

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Register both workflows:
  //   flaky_importer        — the workflow that will fail
  //   send_failures_to_datadog — reacts to workflow/run.failed automatically
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [flakyImporter, sendFailuresToDatadog],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — flaky_importer + send_failures_to_datadog registered\n");

  // ── Demo 1: Trigger a workflow that will fail ─────────────────────────────
  console.log("═══ Demo 1: Trigger a Failing Workflow ═══\n");

  console.log("→ Triggering flaky_importer (will fail on fetch-file step)...");
  const failingRun = await client.trigger(flakyImporter, {
    file: "s3://acme-uploads/JVLO6YWS42IXEIGO.csv",
    userId: "user_0xp3wqz7vumcvajt",
  });
  console.log(`  run_id: ${failingRun.id}\n`);

  // Wait for the run to fail
  console.log("→ Waiting for run to fail...");
  try {
    await failingRun.wait({ timeoutMs: 15_000 });
  } catch (err) {
    // Expected — the workflow is designed to fail
    const status = await failingRun.status();
    if (status.state === "failed") {
      console.log(`  ✓ Run failed as expected: ${status.error}\n`);
    }
  }

  // ── Demo 2: Failure handler fires automatically ───────────────────────────
  console.log("═══ Demo 2: Failure Handler Fires Automatically ═══\n");

  console.log("→ Engine emitted workflow/run.failed — waiting for Datadog handler...");

  // Poll until send_failures_to_datadog completes
  const deadline = Date.now() + 15_000;
  let handlerRun = null;
  while (Date.now() < deadline) {
    const page = await client.runs().list();
    const found = page.items.find(
      (r) => r.workflow === "send_failures_to_datadog" && r.status.state === "completed",
    );
    if (found) { handlerRun = found; break; }
    await new Promise((r) => setTimeout(r, 300));
  }

  if (handlerRun) {
    console.log(`  ✓ Datadog handler completed: ${handlerRun.id}\n`);

    // Show the step output — mirrors Inngest's function logs view
    const history = await client.history(handlerRun.id);
    console.log("→ Step trace:");
    for (const step of history) {
      const icon = "Ok" in step.result ? "✓" : "✗";
      const ts = new Date(step.recorded_at).toLocaleTimeString();
      console.log(`  ${icon} ${step.name.padEnd(24)} @ ${ts}`);
      if ("Ok" in step.result && step.result.Ok != null) {
        const out = step.result.Ok as { status?: string; event?: { id: number } };
        if (out.status) {
          console.log(`    status: ${out.status}, event.id: ${out.event?.id}`);
        }
      }
    }
  } else {
    console.log("  ✗ Handler did not complete within timeout");
  }

  // ── Demo 3: Compare with Inngest field mapping ────────────────────────────
  console.log("\n═══ Demo 3: Field Mapping (Inngest → This Engine) ═══\n");

  const page = await client.runs().list();
  const failedSnapshot = page.items.find((r) => r.id === failingRun.id);

  console.log("→ workflow/run.failed payload sent to handler:");
  console.log(`  error.message:  "invalid status code: 500 — storage service unavailable"`);
  console.log(`  workflow_id:    "${failedSnapshot?.workflow ?? "flaky_importer"}"   (cf. function_id in Inngest)`);
  console.log(`  run_id:         "${failingRun.id}"`);
  console.log(`  input:          { file: "s3://acme-uploads/JVLO6YWS42IXEIGO.csv", userId: "user_0xp3wqz7vumcvajt" }\n`);

  console.log("→ Inngest vs This Engine:");
  console.log("  Inngest                          This Engine");
  console.log("  ──────────────────────────────   ──────────────────────────────────────");
  console.log('  event: "inngest/function.failed"  on: workflowRunFailed');
  console.log("  event.data.function_id            event.workflow_id");
  console.log("  event.data.run_id                 event.run_id");
  console.log("  event.data.error.message          event.error.message");
  console.log("  step.run(name, fn)                ctx.step(name, fn)");

  await worker.stop();
  console.log("\n✓ worker stopped");

  process.exit(0);
}

main().catch((err) => {
  console.error("✗ error:", err);
  process.exit(1);
});
