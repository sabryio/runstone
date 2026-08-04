/**
 * AI Agent Evaluation Demo
 *
 * Demonstrates Inngest-style agent evaluation using workflow-based scoring.
 * Each scorer is a separate workflow for reusability and checkpointing.
 *
 * Run:
 *   cargo run --bin http-server           # terminal 1 (Rust engine)
 *   bun examples/ai-eval/index.ts         # terminal 2 (TypeScript worker)
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import {
  runAgentWithEval,
  runAgentWithParallelEval,
} from "./agent.workflow.js";
import {
  scoreConciseness,
  scoreHelpfulness,
  scoreToolEfficiency,
} from "./scorers.workflow.js";

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Start worker — registers agent workflow + all scorers
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [
      runAgentWithEval,
      runAgentWithParallelEval,
      scoreConciseness,
      scoreHelpfulness,
      scoreToolEfficiency,
    ],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — agent + scorers registered\n");

  // ── Demo 1: Run agent with sequential scoring ────────────────────────
  console.log("═══ Demo 1: Agent with Sequential Scoring ═══");
  const run1 = await client.trigger(runAgentWithEval, {
    prompt: "Explain how workflow engines work",
  });
  console.log(`  Triggered: ${run1.id}`);

  const result1 = await run1.wait({ timeoutMs: 60_000 });
  console.log("\n→ Agent Response:");
  console.log(`  ${result1.content.substring(0, 100)}...`);
  console.log("\n→ Scores:");
  console.log(`  Conciseness:     ${(result1.scores.conciseness * 100).toFixed(0)}%`);
  console.log(`  Helpfulness:     ${(result1.scores.helpfulness * 100).toFixed(0)}%`);
  console.log(`  Tool Efficiency: ${(result1.scores.toolEfficiency * 100).toFixed(0)}%`);
  console.log("\n→ Score Details:");
  for (const score of result1.scoreDetails) {
    console.log(`  ${score.name}: ${score.value.toFixed(2)} - ${score.reason}`);
  }

  // ── Demo 2: Run agent with parallel scoring ──────────────────────────
  console.log("\n\n═══ Demo 2: Agent with Parallel Scoring ═══");
  const run2 = await client.trigger(runAgentWithParallelEval, {
    prompt: "What are the benefits of checkpointing in distributed systems?",
  });
  console.log(`  Triggered: ${run2.id}`);

  const result2 = await run2.wait({ timeoutMs: 60_000 });
  console.log("\n→ Agent Response:");
  console.log(`  ${result2.content.substring(0, 100)}...`);
  console.log("\n→ Scores (computed in parallel):");
  console.log(`  Conciseness:     ${(result2.scores.conciseness * 100).toFixed(0)}%`);
  console.log(`  Helpfulness:     ${(result2.scores.helpfulness * 100).toFixed(0)}%`);
  console.log(`  Tool Efficiency: ${(result2.scores.toolEfficiency * 100).toFixed(0)}%`);

  // ── Show execution trace ──────────────────────────────────────────────
  console.log("\n\n═══ Execution Trace (Demo 1) ═══");
  const history = await client.history(run1.id);
  console.log("→ Steps executed:");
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
