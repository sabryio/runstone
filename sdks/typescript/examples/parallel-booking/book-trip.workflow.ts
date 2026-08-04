import { defineWorkflow } from "../../src/index.js";
import { z } from "zod";

/**
 * Parallel Trip Booking — Inngest-style Pattern
 *
 * Books flight, hotel, and car rental in parallel. Each step retries
 * independently if it fails. Only after all three succeed does the
 * confirmation email get sent.
 *
 * This demonstrates:
 * - Parallel execution with Promise.all()
 * - Independent retry per parallel step
 * - Final step only runs after all parallel steps complete
 */

// Mock booking functions (replace with real API calls)
async function bookFlight(flightId: string) {
  // Simulates flight booking API
  return {
    bookingId: `FLT_${Date.now()}`,
    flightId,
    status: "confirmed",
    price: 450,
  };
}

async function bookHotel(hotelId: string) {
  // Simulates hotel booking API
  return {
    bookingId: `HTL_${Date.now()}`,
    hotelId,
    status: "confirmed",
    price: 180,
  };
}

async function bookCarRental(carId: string) {
  // Simulates car rental booking API
  return {
    bookingId: `CAR_${Date.now()}`,
    carId,
    status: "confirmed",
    price: 75,
  };
}

async function sendTripConfirmation(bookings: {
  flight: any;
  hotel: any;
  car: any;
}) {
  // Simulates sending confirmation email
  return {
    confirmationId: `CONF_${Date.now()}`,
    sentTo: "customer@example.com",
    bookings,
  };
}

export const bookTrip = defineWorkflow({
  name: "book_trip",
  input: z.object({
    flightId: z.string(),
    hotelId: z.string(),
    carId: z.string(),
  }),
  output: z.object({
    success: z.boolean(),
    bookings: z.object({
      flight: z.object({
        bookingId: z.string(),
        flightId: z.string(),
        status: z.string(),
        price: z.number(),
      }),
      hotel: z.object({
        bookingId: z.string(),
        hotelId: z.string(),
        status: z.string(),
        price: z.number(),
      }),
      car: z.object({
        bookingId: z.string(),
        carId: z.string(),
        status: z.string(),
        price: z.number(),
      }),
    }),
    confirmation: z.object({
      confirmationId: z.string(),
      sentTo: z.string(),
      bookings: z.any(),
    }),
  }),
  handler: async (ctx, input) => {
    // Book flight, hotel, and car rental in parallel
    // Each step retries independently if it fails — same as Inngest
    const [flight, hotel, car] = await Promise.all([
      ctx.step("book-flight", async () => {
        ctx.log(`booking flight: ${input.flightId}`);
        return await bookFlight(input.flightId);
      }),
      ctx.step("book-hotel", async () => {
        ctx.log(`booking hotel: ${input.hotelId}`);
        return await bookHotel(input.hotelId);
      }),
      ctx.step("book-car", async () => {
        ctx.log(`booking car rental: ${input.carId}`);
        return await bookCarRental(input.carId);
      }),
    ]);

    // Send a single confirmation after all bookings succeed
    const confirmation = await ctx.step("send-confirmation", async () => {
      ctx.log("sending trip confirmation email");
      return await sendTripConfirmation({ flight, hotel, car });
    });

    return {
      success: true,
      bookings: { flight, hotel, car },
      confirmation,
    };
  },
});
