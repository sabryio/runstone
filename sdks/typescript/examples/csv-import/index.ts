/**
 * CSV Import Example — Event-Triggered Workflow with EventHandle
 *
 * Mirrors the Inngest "fetch run status and output" pattern from the docs:
 *
 *   // Inngest
 *   const { ids } = await inngest.send({ name: "imports/csv.uploaded", data: { ... } });
 *   const run = await getRunOutput(ids[0]);
 *
 *   // This engine
 *   const event = await client.publish(csvUploadedEvent, { ... });
 *   const [run] = await event.runs();
 *   const result = await run.wait();
 *
 * The engine automatically triggers process_csv when the event is published
 * because main.rs registers:
 *
 *   registry.subscribe("imports/csv.uploaded", "process_csv", |payload| payload);
 *
 * Run:
 *   cargo run -p runstone-http                  # terminal 1 (Rust engine — with subscription wired)
 *   bun examples/csv-import/index.ts          # terminal 2 (TypeScript worker)
 *
 * NOTE: The subscription must be registered in crates/runstone-http/src/main.rs
 * before starting the server. See the comment in that file for the exact line.
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import { processCsv, csvUploadedEvent, type CsvImportOutput } from "./process-csv.workflow.js";

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Register the process_csv worker so the engine has a handler to dispatch to
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [processCsv],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — process_csv registered\n");

  // ── Demo 1: Publish event, track the spawned run ───────────────────────
  console.log("═══ Demo 1: Publish Event → Await Output ═══\n");

  console.log("→ Publishing 'imports/csv.uploaded' event...");
  const event = await client.publish(csvUploadedEvent, {
    file: "https://s3.amazonaws.com/acme-uploads/user_0xp3wqz7vumcvajt/JVLO6YWS42IXEIGO.csv",
    userId: "user_0xp3wqz7vumcvajt",
  });
  console.log(`  event_id: ${event.id}\n`);

  // Resolve the runs the event spawned — one per subscriber (fan-out)
  console.log("→ Resolving runs triggered by event...");
  const runs = await event.runs<CsvImportOutput>({ timeoutMs: 5_000 });
  console.log(`  ${runs.length} run(s) triggered\n`);

  // Await the result exactly like Inngest's getRunOutput() pattern
  const run = runs[0]!;
  console.log(`→ Waiting for run ${run.id} to complete...`);
  const result = await run.wait({ timeoutMs: 30_000 });

  console.log("\n✓ Import complete!\n");
  console.log("→ Output:");
  console.log(`  status:         ${result.status}`);
  console.log(`  processedItems: ${result.processedItems}`);
  console.log(`  failedItems:    ${result.failedItems}`);

  // ── Demo 2: Fan-out — publish once, multiple subscribers run in parallel
  console.log("\n═══ Demo 2: Check Run Metadata ═══\n");

  const snapshot = await client.runs().list();
  const csvRuns = snapshot.items.filter((r) => r.event_id === event.id);
  console.log(`→ Runs linked to event ${event.id}:`);
  for (const r of csvRuns) {
    console.log(`  ${r.id}  workflow=${r.workflow}  status=${r.status.state}`);
  }

  // ── Step history ──────────────────────────────────────────────────────
  console.log("\n→ Execution trace:");
  const history = await client.history(run.id);
  for (const step of history) {
    const status = "Ok" in step.result ? "✓" : "✗";
    const ts = new Date(step.recorded_at).toLocaleTimeString();
    console.log(`  ${status} ${step.name.padEnd(20)} @ ${ts}`);
  }

  await worker.stop();
  console.log("\n✓ worker stopped");

  process.exit(0);
}

main().catch((err) => {
  console.error("✗ error:", err);
  process.exit(1);
});
