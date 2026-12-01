/**
 * Step Fetch Example — Durable HTTP via Rust/reqwest
 *
 * Mirrors Inngest's `step.fetch` pattern where outbound HTTP requests are
 * offloaded to the platform rather than executed in the worker process.
 *
 * Inngest:
 *   const response = await step.fetch("https://example.com/file.txt");
 *   // Inngest's servers make the HTTP call — worker is free
 *
 * This engine:
 *   const response = await ctx.fetch("fetch-file", "https://example.com/file.txt");
 *   // Rust/reqwest makes the HTTP call — worker thread is free
 *
 * Key properties:
 *   ✓ Worker thread never touches the network — Rust async I/O handles it
 *   ✓ Response is checkpointed — on retry, no re-fetch
 *   ✓ response.text() and response.json() are synchronous (body pre-downloaded)
 *   ✓ Parallel fetches via Promise.all — all dispatched concurrently to Rust
 *
 * Run:
 *   cargo run -p runstone-http               # terminal 1 (Rust engine)
 *   bun examples/step-fetch/index.ts       # terminal 2 (TypeScript worker)
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import {
  retrieveTextFile,
  processFiles,
  textFileRetrieveEvent,
  type RetrieveTextOutput,
} from "./retrieve-text.workflow.js";

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [retrieveTextFile, processFiles],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — retrieve_text_file + process_files registered\n");

  // ── Demo 1: Single fetch (mirrors the Inngest step.fetch example) ─────────
  console.log("═══ Demo 1: Single Fetch (Inngest step.fetch equivalent) ═══\n");

  console.log("→ Publishing textFile/retrieve event...");
  const event = await client.publish(textFileRetrieveEvent, {
    url: "https://example-files.online-convert.com/document/txt/example.txt",
  });
  console.log(`  event_id: ${event.id}`);

  const [run] = await event.runs<RetrieveTextOutput>({ timeoutMs: 10_000 });

  console.log(`  run_id:   ${run!.id}\n`);
  console.log("→ Waiting for workflow to complete (Rust fetches the file)...");

  const result = await run!.wait({ timeoutMs: 30_000 });
  console.log("\n✓ Done!\n");
  console.log("→ Output:");
  console.log(`  fetchStatus:        ${result.fetchStatus}`);
  console.log(`  exampleOccurrences: ${result.exampleOccurrences}`);
  console.log(`  url:                ${result.url}\n`);

  const history = await client.history(run!.id);
  console.log("→ Step trace:");
  for (const step of history) {
    const icon = "Ok" in step.result ? "✓" : "✗";
    const ts = new Date(step.recorded_at).toLocaleTimeString();
    console.log(`  ${icon} ${step.name.padEnd(20)} @ ${ts}`);
  }

  // ── Demo 2: Parallel fetches (mirrors the Inngest Promise.all example) ────
  console.log("\n═══ Demo 2: Parallel Fetches (Promise.all equivalent) ═══\n");

  console.log("→ Triggering process_files with 3 parallel file fetches...");
  const parallelRun = await client.trigger(processFiles, {
    files: [
      { id: "file-1", url: "https://httpbin.org/json" },
      { id: "file-2", url: "https://httpbin.org/uuid" },
      { id: "file-3", url: "https://httpbin.org/base64/SFRUUEJJTiBpcyBhd2Vzb21l" },
    ],
  });
  console.log(`  run_id: ${parallelRun.id}\n`);
  console.log("→ All 3 requests dispatched to Rust concurrently...");

  const parallelResult = await parallelRun.wait({ timeoutMs: 30_000 });
  console.log("\n✓ Done!\n");
  console.log("→ Results:");
  for (const r of parallelResult.results) {
    console.log(`  ${r.ok ? "✓" : "✗"} ${r.id.padEnd(8)} status=${r.status}  body=${r.bodyLength}b`);
  }

  const parallelHistory = await client.history(parallelRun.id);
  console.log("\n→ Step trace:");
  for (const step of parallelHistory) {
    const icon = "Ok" in step.result ? "✓" : "✗";
    const ts = new Date(step.recorded_at).toLocaleTimeString();
    console.log(`  ${icon} ${step.name.padEnd(20)} @ ${ts}`);
  }

  console.log("\n→ Inngest vs This Engine:");
  console.log("  Inngest                             This Engine");
  console.log("  ─────────────────────────────────   ──────────────────────────────────────");
  console.log("  step.fetch(url)                     ctx.fetch(name, url, init?)");
  console.log("  Inngest servers make HTTP call       Rust/reqwest makes HTTP call");
  console.log("  response.text()  — async            response.text()  — sync (pre-downloaded)");
  console.log("  response.json()  — async            response.json()  — sync (pre-downloaded)");
  console.log("  Checkpointed automatically           Checkpointed automatically");
  console.log("  Promise.all(files.map(step.fetch))  Promise.all(files.map(ctx.fetch))");

  await worker.stop();
  console.log("\n✓ worker stopped");

  process.exit(0);
}

main().catch((err) => {
  console.error("✗ error:", err);
  process.exit(1);
});
