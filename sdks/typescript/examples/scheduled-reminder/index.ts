/**
 * Scheduled One-Off Reminder Demo
 *
 * Demonstrates scheduling workflow runs for a specific time in the future.
 * This simulates Inngest's event.ts field for delayed function execution.
 *
 * Your workflow engine already supports this via the schedule() API!
 *
 * Run:
 *   cargo run --bin http-server                    # terminal 1 (Rust engine)
 *   bun examples/scheduled-reminder/index.ts       # terminal 2 (TypeScript worker)
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import { sendReminder } from "./send-reminder.workflow.js";

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Start worker
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [sendReminder],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — send_reminder registered\n");

  // ── Scenario 1: Immediate execution (trigger now) ────────────────────
  console.log("═══ Scenario 1: Immediate Execution ═══\n");
  
  const immediateRun = await client.trigger(sendReminder, {
    user: { email: "johnny.utah@fbi.gov" },
    message: "Your meeting starts in 5 minutes!",
  });
  console.log(`→ Triggered immediately: ${immediateRun.id}`);
  
  const immediateResult = await immediateRun.wait({ timeoutMs: 10_000 });
  console.log(`✓ Email sent: ${immediateResult.id}\n`);

  // ── Scenario 2: Scheduled for future (5 minutes from now) ────────────
  console.log("═══ Scenario 2: Scheduled Execution (5 minutes) ═══\n");

  // Calculate timestamp 5 minutes in the future
  const scheduledTime = new Date(Date.now() + 5 * 60 * 1000);
  console.log(`→ Scheduling reminder for: ${scheduledTime.toISOString()}`);

  const scheduledRun = await client.schedule(
    sendReminder,
    {
      user: { email: "bodhi@surfers.com" },
      message: "Don't forget to catch the wave at 3pm",
    },
    scheduledTime
  );
  console.log(`→ Scheduled run ID: ${scheduledRun.id}`);
  console.log("→ Workflow will execute at the scheduled time");
  console.log("→ Check status with: curl http://localhost:8080/runs/" + scheduledRun.id);

  // ── Scenario 3: Schedule for 30 seconds (testable delay) ─────────────
  console.log("\n\n═══ Scenario 3: Short Delay (30 seconds) ═══\n");

  const shortDelayTime = new Date(Date.now() + 30 * 1000);
  console.log(`→ Scheduling reminder for: ${shortDelayTime.toISOString()}`);

  const shortDelayRun = await client.schedule(
    sendReminder,
    {
      user: { email: "pappas@fbi.gov" },
      message: "The Ex-Presidents are hitting another bank!",
    },
    shortDelayTime
  );
  console.log(`→ Scheduled run ID: ${shortDelayRun.id}`);
  console.log("→ Waiting 35 seconds to see if it executes...\n");

  // Wait for it to complete
  try {
    const shortDelayResult = await shortDelayRun.wait({ timeoutMs: 40_000 });
    console.log(`✓ Scheduled email sent after delay: ${shortDelayResult.id}`);
  } catch (err) {
    console.log("⚠️  Still pending or timed out");
  }

  // ── Pattern Comparison ────────────────────────────────────────────────
  console.log("\n\n═══ Pattern Comparison ═══\n");
  console.log("Inngest                              Workflow Engine");
  console.log("──────────────────────────────────   ────────────────────────────────");
  console.log("await inngest.send({                 await client.schedule(workflow,");
  console.log('  name: "reminder.scheduled",          { user, message },');
  console.log("  data: { user, message },             new Date(Date.now() + 5*60*1000)");
  console.log("  ts: Date.now() + 5*60*1000         )");
  console.log("})");
  console.log("");
  console.log("Event triggers at ts time            Workflow executes at scheduled time");
  console.log("Function receives event              Handler receives input directly");

  await worker.stop();
  console.log("\n✓ worker stopped");

  process.exit(0);
}

main().catch((err) => {
  console.error("✗ error:", err);
  process.exit(1);
});
