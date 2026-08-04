/**
 * Drip Campaign Demo
 *
 * Demonstrates event-driven drip email campaigns with conditional logic:
 * - Trigger workflow on signup event
 * - Wait for user engagement (email click) with timeout
 * - Conditional emails based on engagement and user state
 * - Time delays between emails (ctx.sleep)
 *
 * This simulates the Inngest drip campaign pattern where workflows react
 * to external events (email clicks) and adjust behavior accordingly.
 *
 * Run:
 *   cargo run --bin http-server                # terminal 1 (Rust engine)
 *   bun examples/drip-campaign/index.ts        # terminal 2 (TypeScript worker)
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import {
  signupDripCampaign,
  emailClickedEvent,
} from "./signup-drip.workflow.js";

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Start worker
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [signupDripCampaign],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — signup_drip_campaign registered\n");

  // ── Scenario 1: User clicks email (engaged user) ─────────────────────
  console.log("═══ Scenario 1: Engaged User (clicks email) ═══\n");

  const run1 = await client.trigger(signupDripCampaign, {
    user: {
      email: "engaged@example.com",
      firstName: "Alice",
    },
  });
  console.log(`→ Triggered drip campaign: ${run1.id}`);

  // Simulate user clicking the email after 1 day
  // In production, this would come from a webhook (Resend/SendGrid/etc)
  setTimeout(async () => {
    console.log("\n→ [SIMULATED] User clicked email after 1 day");
    // In production: the email service would POST to /publish/resend/email.clicked
    // For demo, we'll manually publish the event
    await client.publish(emailClickedEvent, {
      email_id: "WILL_BE_REPLACED", // This would be the actual email ID
      user_email: "engaged@example.com",
      link_url: "https://acme.com/dashboard",
    });
  }, 2000); // Simulate 1 day as 2 seconds for demo

  console.log("→ Waiting for campaign to complete...");
  console.log("  (In production, this would take 3+ days with real sleeps)\n");

  // Note: This will timeout in the demo because ctx.sleep is NOT fast-forwarded
  // In production tests, use TestClock or reduce sleep durations
  try {
    const result1 = await run1.wait({ timeoutMs: 10_000 });
    console.log("\n✓ Campaign completed:");
    console.log(`  Welcome email: ${result1.welcomeEmailId}`);
    console.log(`  Sent power tips: ${result1.sentPowerTips ? "Yes" : "No"}`);
    console.log(`  Sent trial offer: ${result1.sentTrialOffer ? "Yes" : "No"}`);
  } catch (err) {
    console.log("\n⚠️  Demo timeout (expected — real workflow takes days)");
    console.log("   In production, use TestClock or check run status later");
  }

  // ── Scenario 2: User doesn't click (unengaged user) ──────────────────
  console.log("\n\n═══ Scenario 2: Unengaged User (no click) ═══\n");

  const run2 = await client.trigger(signupDripCampaign, {
    user: {
      email: "unengaged@example.com",
      firstName: "Bob",
    },
  });
  console.log(`→ Triggered drip campaign: ${run2.id}`);
  console.log("→ No email click will occur");
  console.log("→ Workflow will wait 3 days, then skip power tips and send trial offer\n");

  // In production, you'd check status later or use event subscriptions
  console.log("→ Check run status later with:");
  console.log(`  curl http://localhost:8080/runs/${run2.id}`);

  // ── Show execution patterns ───────────────────────────────────────────
  console.log("\n\n═══ Pattern Comparison ═══\n");
  console.log("Inngest                          Workflow Engine");
  console.log("─────────────────────────────    ────────────────────────────────");
  console.log("step.waitForEvent(               ctx.waitForEvent(event,");
  console.log('  event: "resend/email.clicked",   { correlationId: emailId,');
  console.log('  if: "async.data.email_id == X",    timeoutMs: 3 * 24 * 60 * 60 * 1000 }');
  console.log('  timeout: "3 days"              )');
  console.log(")");
  console.log("");
  console.log('step.sleep("delay", "1 day")     ctx.sleep("delay", 24 * 60 * 60 * 1000)');
  console.log("");
  console.log("if (clickEvent) { ... }          try { await ctx.waitForEvent(...) }");
  console.log("                                 catch { /* timeout */ }");

  await worker.stop();
  console.log("\n✓ worker stopped");

  process.exit(0);
}

main().catch((err) => {
  console.error("✗ error:", err);
  process.exit(1);
});
