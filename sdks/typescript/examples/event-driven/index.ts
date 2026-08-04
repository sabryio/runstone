/**
 * Event-Driven AI Workflow Example
 *
 * Demonstrates an Inngest-style event-triggered workflow with:
 * - Event-based activation (publish event → workflow runs)
 * - Multi-step AI pipeline (query → read → AI → save → notify)
 * - Workflow invocation via ctx.call() (like step.invoke())
 * - Shared rate-limited resources (GPT-4 via chat_completion workflow)
 *
 * This mimics Inngest's pattern:
 * ```typescript
 * inngest.createFunction(
 *   { triggers: { event: 'ai/summarize.content' } },
 *   async ({ step }) => {
 *     const completion = await step.invoke('chat-completion', {
 *       function: chatCompletion,
 *       data: { messages }
 *     });
 *   }
 * )
 * ```
 *
 * Run:
 *   cargo run --bin http-server                # terminal 1 (Rust engine)
 *   bun examples/event-driven/index.ts         # terminal 2 (TypeScript worker)
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import { chatCompletion } from "./chat-completion.workflow.js";
import {
  summarizeContent,
  contentSummarizeEvent,
} from "./summarize-content.workflow.js";

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Start worker — registers both workflows
  // Note: chat_completion is a shared workflow that summarize_content calls
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [chatCompletion, summarizeContent],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — 2 workflows registered\n");

  // Health check
  const health = await client.health();
  console.log("→ Registered workflows:", health.workflows.join(", "));
  console.log();

  // ── Demo 1: Direct trigger (manual invocation) ────────────────────────
  console.log("═══ Demo 1: Direct Trigger ═══");
  console.log("→ Manually triggering summarize_content workflow...");
  const directRun = await client.trigger(summarizeContent, {
    contentId: "content_123",
    bucket: "my-bucket",
    key: "transcripts/launch-2024.txt",
    clientId: "client_456",
  });
  console.log(`  Run ID: ${directRun.id}`);

  const directResult = await directRun.wait({ timeoutMs: 30_000 });
  console.log(`  ✓ Summary created: ${directResult.summaryId}\n`);

  // Show step history
  const history = await client.history(directRun.id);
  console.log("→ Step execution trace:");
  for (const step of history) {
    const status = "Ok" in step.result ? "✓" : "✗";
    console.log(`  ${status} ${step.name}`);
  }
  console.log();

  // ── Demo 2: Event-driven trigger (publish event) ──────────────────────
  console.log("═══ Demo 2: Event-Driven Trigger ═══");
  console.log("→ Publishing 'ai/summarize.content' event...");

  // Publish the event — if workflows subscribe to this event, they trigger
  await client.publish(contentSummarizeEvent, {
    contentId: "content_789",
    bucket: "my-bucket",
    key: "transcripts/roadmap-2024.txt",
    clientId: "client_101",
  });
  console.log("  ✓ Event published");

  // Note: In a real event-driven system, you'd use the Registry to subscribe
  // workflows to events. For now, this demonstrates the event publishing API.
  console.log(
    "  ℹ️  To make workflows auto-trigger on events, register them with"
  );
  console.log("     the engine's event subscriptions (see AGENTS.md)\n");

  // ── Demo 3: Show how ctx.call() works ─────────────────────────────────
  console.log("═══ Demo 3: Workflow Invocation (ctx.call) ═══");
  console.log("→ The summarize_content workflow calls chat_completion internally");
  console.log("  This is like Inngest's step.invoke() for shared functions\n");

  console.log("→ Benefits of ctx.call():");
  console.log("  ✓ Centralized rate limiting (one GPT-4 workflow for all callers)");
  console.log("  ✓ Automatic retry if the called workflow fails");
  console.log("  ✓ Full execution trace (see both workflows in history)");
  console.log("  ✓ Type-safe invocation (TypeScript infers input/output types)\n");

  // ── Demo 4: Recent runs ───────────────────────────────────────────────
  console.log("═══ Demo 4: Recent Runs ═══");
  const page = await client.runs().limit(5).list();
  console.log(`→ Found ${page.items.length} recent runs:`);
  for (const run of page.items) {
    const status = run.status.state;
    console.log(`  ${run.workflow.padEnd(25)} ${run.id} (${status})`);
  }

  await worker.stop();
  console.log("\n✓ worker stopped");

  process.exit(0);
}

main().catch((err) => {
  console.error("✗ error:", err);
  process.exit(1);
});
