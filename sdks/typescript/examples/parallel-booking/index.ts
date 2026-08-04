/**
 * Parallel Trip Booking Example
 *
 * Demonstrates parallel step execution with independent retry per step.
 * Books flight, hotel, and car rental concurrently. If any step fails,
 * only that step retries — the others don't re-run.
 *
 * Pattern (same as Inngest):
 * ```
 * const [flight, hotel, car] = await Promise.all([
 *   ctx.step("book-flight", async () => bookFlight(flightId)),
 *   ctx.step("book-hotel", async () => bookHotel(hotelId)),
 *   ctx.step("book-car", async () => bookCarRental(carId)),
 * ]);
 * ```
 *
 * Run:
 *   cargo run --bin http-server                 # terminal 1 (Rust engine)
 *   bun examples/parallel-booking/index.ts      # terminal 2 (TypeScript worker)
 */
import { createWorkflowClient, createWorker } from "../../src/index.js";
import { bookTrip } from "./book-trip.workflow.js";

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  // Start worker — auto-registers book_trip workflow
  const worker = createWorker({
    url: "http://localhost:8080",
    workflows: [bookTrip],
    onError: (err) => console.error("[worker error]", err),
  });

  await worker.start();
  console.log("✓ worker started — book_trip registered\n");

  // Trigger trip booking
  console.log("→ Booking complete trip (flight + hotel + car)...");
  const run = await client.trigger(bookTrip, {
    flightId: "AA123",
    hotelId: "MARRIOTT_SFO",
    carId: "HERTZ_COMPACT",
  });
  console.log(`  Run ID: ${run.id}\n`);

  // Wait for completion
  console.log("→ Waiting for all bookings to complete...");
  const result = await run.wait({ timeoutMs: 30_000 });
  console.log("✓ Trip booked successfully!\n");

  // Show booking details
  console.log("→ Booking details:");
  console.log(`  Flight:  ${result.bookings.flight.bookingId} ($${result.bookings.flight.price})`);
  console.log(`  Hotel:   ${result.bookings.hotel.bookingId} ($${result.bookings.hotel.price})`);
  console.log(`  Car:     ${result.bookings.car.bookingId} ($${result.bookings.car.price})`);
  console.log(`  Total:   $${result.bookings.flight.price + result.bookings.hotel.price + result.bookings.car.price}`);
  console.log(`\n  Confirmation: ${result.confirmation.confirmationId}`);
  console.log(`  Sent to: ${result.confirmation.sentTo}\n`);

  // Show step execution history
  const history = await client.history(run.id);
  console.log("→ Step execution order:");
  for (const step of history) {
    const status = "Ok" in step.result ? "✓" : "✗";
    const timestamp = new Date(step.recorded_at).toLocaleTimeString();
    console.log(`  ${status} ${step.name.padEnd(20)} @ ${timestamp}`);
  }
  console.log("\n  ℹ️  The first 3 steps ran in parallel (same timestamp)");
  console.log("     The confirmation step waited for all 3 to complete");

  await worker.stop();
  console.log("\n✓ worker stopped");

  process.exit(0);
}

main().catch((err) => {
  console.error("✗ error:", err);
  process.exit(1);
});
