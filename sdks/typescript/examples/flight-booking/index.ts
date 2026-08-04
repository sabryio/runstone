/**
 * Flight Booking Example — Inngest-style Workflow
 *
 * This example demonstrates the same pattern as Inngest's step.run():
 * - Each step is independently checkpointed
 * - On retry, only failed/pending steps re-execute
 * - Completed steps return cached results without re-running
 *
 * The workflow has 4 steps:
 * 1. Search for available flights
 * 2. Reserve a seat (could time out and need retry)
 * 3. Process payment (could fail due to network/funds)
 * 4. Confirm the booking
 *
 * If step 2 fails, retry starts at step 2 WITHOUT re-running step 1.
 * If step 3 fails, retry starts at step 3 WITHOUT re-running steps 1-2.
 *
 * Run:
 *   cargo run --bin http-server                # terminal 1 (Rust engine)
 *   bun examples/flight-booking/index.ts       # terminal 2 (TypeScript worker)
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import { bookFlight } from "./book-flight.workflow.js";

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Start worker — auto-registers the book_flight workflow
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [bookFlight],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — book_flight registered\n");

  // Trigger a flight booking workflow
  console.log("→ Booking flight: SFO → JFK on 2026-08-15");
  const run = await client.trigger(bookFlight, {
    origin: "SFO",
    destination: "JFK",
    date: "2026-08-15",
  });
  console.log(`  Run ID: ${run.id}\n`);

  // Wait for completion — all 4 steps must succeed
  console.log("→ Waiting for workflow to complete...");
  const result = await run.wait({ timeoutMs: 30_000 });
  console.log("✓ Booking complete!\n");

  console.log("→ Booking details:");
  console.log(`  Confirmation: ${result.confirmation.confirmationNumber}`);
  console.log(`  PNR: ${result.reservation.pnr}`);
  console.log(`  Flight: ${result.reservation.flightNumber} (seat ${result.reservation.seat})`);
  console.log(`  Transaction: ${result.payment.transactionId} ($${result.payment.amount})\n`);

  // Inspect step-by-step history
  const history = await client.history(run.id);
  console.log("→ Step-by-step execution trace:");
  for (const step of history) {
    const status = "Ok" in step.result ? "✓" : "✗";
    const timestamp = new Date(step.recorded_at).toLocaleTimeString();
    console.log(`  ${status} ${step.name.padEnd(20)} @ ${timestamp}`);
  }

  await worker.stop();
  console.log("\n✓ worker stopped");

  process.exit(0);
}

main().catch((err) => {
  console.error("✗ error:", err);
  process.exit(1);
});
