import { defineWorkflow } from "../../src/index.js";
import { z } from "zod";

/**
 * Flight booking workflow — Inngest-style pattern
 *
 * Demonstrates step-by-step checkpointing with automatic retry on failure.
 * Each step is persisted to the engine. If a seat lock times out or payment
 * fails, the workflow retries from the last successful step without re-running
 * earlier steps (e.g. search).
 *
 * This mimics Inngest's step.run() pattern where each step is independently
 * retryable and results are cached for replay-on-crash.
 */

// Mock functions (replace with real API calls)
async function searchFlights(origin: string, destination: string, date: string) {
  // Simulates an API call to search for flights
  return [
    { flightNumber: "AA123", price: 350, departure: "08:00", arrival: "11:30" },
    { flightNumber: "UA456", price: 420, departure: "14:00", arrival: "17:45" },
  ];
}

async function reserveSeat(flightNumber: string, seat: string) {
  // Simulates reserving a seat (could time out and need retry)
  return {
    reservationId: `RES_${Date.now()}`,
    flightNumber,
    seat,
    price: 350,
    pnr: `PNR${Math.random().toString(36).substr(2, 6).toUpperCase()}`,
  };
}

async function chargeCard(amount: number, pnr: string) {
  // Simulates payment processing
  return {
    transactionId: `TXN_${Date.now()}`,
    amount,
    pnr,
    status: "charged",
  };
}

async function confirmReservation(reservationId: string) {
  // Simulates final booking confirmation
  return {
    confirmationNumber: `CONF${Math.random().toString(36).substr(2, 8).toUpperCase()}`,
    reservationId,
    status: "confirmed",
  };
}

export const bookFlight = defineWorkflow({
  name: "book_flight",
  input: z.object({
    origin: z.string().default("NYC"),
    destination: z.string().default("LAX"),
    date: z.string().default(new Date().toISOString().split("T")[0]!),
  }),
  output: z.object({
    success: z.boolean(),
    trip: z.object({
      origin: z.string(),
      destination: z.string(),
      date: z.string(),
    }),
    reservation: z.object({
      reservationId: z.string(),
      flightNumber: z.string(),
      seat: z.string(),
      price: z.number(),
      pnr: z.string(),
    }),
    payment: z.object({
      transactionId: z.string(),
      amount: z.number(),
      pnr: z.string(),
      status: z.string(),
    }),
    confirmation: z.object({
      confirmationNumber: z.string(),
      reservationId: z.string(),
      status: z.string(),
    }),
  }),
  handler: async (ctx, input) => {
    // Step 1: Search for available flights
    // If the workflow crashes or times out after this step completes,
    // retry will skip re-running the search and use the cached result.
    const availability = await ctx.step("search-availability", async () => {
      ctx.log(`searching flights: ${input.origin} → ${input.destination} on ${input.date}`);
      const flights = await searchFlights(input.origin, input.destination, input.date);
      return { flights };
    });

    // Step 2: Reserve the best flight
    // If the seat lock times out, the engine automatically retries this step
    // without re-running the search (same as Inngest).
    const reservation = await ctx.step("reserve-flight", async () => {
      const best = availability.flights[0]!;
      ctx.log(`reserving seat 14A on flight ${best.flightNumber}`);
      return await reserveSeat(best.flightNumber, "14A");
    });

    // Step 3: Process payment
    // If payment fails (network error, insufficient funds, etc.), retry
    // starts here without re-searching or re-reserving the seat.
    const payment = await ctx.step("process-payment", async () => {
      ctx.log(`charging card for ${reservation.price}`);
      return await chargeCard(reservation.price, reservation.pnr);
    });

    // Step 4: Confirm the booking
    // Final step — if this fails, retry runs only this step.
    const confirmation = await ctx.step("confirm-booking", async () => {
      ctx.log(`confirming reservation ${reservation.reservationId}`);
      return await confirmReservation(reservation.reservationId);
    });

    return {
      success: true,
      trip: {
        origin: input.origin,
        destination: input.destination,
        date: input.date,
      },
      reservation,
      payment,
      confirmation,
    };
  },
});
