# Inngest vs Workflow Engine — Pattern Comparison

## Core Concept: Both Support Step-by-Step Checkpointing

Both libraries solve the same problem: **make long-running workflows resilient to failures by checkpointing each step**.

---

## Side-by-Side Comparison

### Inngest Pattern

```typescript
import { step } from "inngest";
import { inngest } from "@/inngest/client";

export const GET = inngest.endpoint(async (req: NextRequest) => {
  // Step 1: Search flights
  const availability = await step.run("search-availability", async () => {
    const flights = await searchFlights(origin, destination, date);
    return { flights };
  });

  // Step 2: Reserve seat
  // If this fails, Inngest retries WITHOUT re-running Step 1
  const reservation = await step.run("reserve-flight", async () => {
    const best = availability.flights[0];
    return await reserveSeat(best.flightNumber, "14A");
  });

  // Step 3: Payment
  const payment = await step.run("process-payment", async () => {
    return await chargeCard(reservation.price, reservation.pnr);
  });

  // Step 4: Confirm
  const confirmation = await step.run("confirm-booking", async () => {
    return await confirmReservation(reservation.reservationId);
  });

  return Response.json({ success: true, reservation, payment, confirmation });
});
```

### Workflow Engine Pattern

```typescript
import { defineWorkflow } from "@workflow-engine/client";

export const bookFlight = defineWorkflow({
  name: "book_flight",
  input: z.object({ origin: z.string(), destination: z.string(), date: z.string() }),
  output: z.object({ success: z.boolean(), reservation: z.object({...}), ... }),
  handler: async (ctx, input) => {
    // Step 1: Search flights
    const availability = await ctx.step("search-availability", async () => {
      const flights = await searchFlights(input.origin, input.destination, input.date);
      return { flights };
    });

    // Step 2: Reserve seat
    // If this fails, retry WITHOUT re-running Step 1 (same as Inngest)
    const reservation = await ctx.step("reserve-flight", async () => {
      const best = availability.flights[0];
      return await reserveSeat(best.flightNumber, "14A");
    });

    // Step 3: Payment
    const payment = await ctx.step("process-payment", async () => {
      return await chargeCard(reservation.price, reservation.pnr);
    });

    // Step 4: Confirm
    const confirmation = await ctx.step("confirm-booking", async () => {
      return await confirmReservation(reservation.reservationId);
    });

    return { success: true, reservation, payment, confirmation };
  },
});
```

---

## Key Differences

| Feature | Inngest | Workflow Engine |
|---------|---------|-----------------|
| **Invocation** | HTTP endpoint (`inngest.endpoint()`) | Programmatic trigger (`client.trigger()`) |
| **Execution** | Inngest cloud or self-hosted Dev Server | Your Rust server + TypeScript worker |
| **Step API** | `step.run(name, fn)` | `ctx.step(name, fn)` |
| **Checkpointing** | ✅ Automatic | ✅ Automatic (write-through cache) |
| **Retry Behavior** | ✅ Resumes from last successful step | ✅ Resumes from last successful step |
| **Schema Validation** | Manual (your own Zod schemas) | Built-in (input/output validated by engine) |
| **Type Safety** | TypeScript only | TypeScript + Rust (end-to-end) |
| **Hosting** | Inngest cloud or Dev Server | Self-hosted Rust binary |
| **Events** | `step.waitForEvent()` | `ctx.waitForEvent()` with correlation ID |
| **Parallelism** | `step.run()` + `Promise.all()` | `ctx.parallel([...], policy)` with FailFast/CollectAll |
| **Sleep/Delay** | `step.sleep()` | `ctx.sleep(name, duration)` |

---

## What You Gain with Workflow Engine

1. **Full Control**: You own the orchestrator (Rust binary), no SaaS dependency
2. **Rust + TypeScript**: Write workflows in TS, but the engine itself is Rust (fast, type-safe)
3. **Explicit Schemas**: Input/output validation enforced by engine, not just convention
4. **Correlation ID Scoping**: `ctx.waitForEvent()` lets you scope events to specific run IDs
5. **Built-in Adapters**: Memory (dev), Postgres (planned), or implement your own `StateStore`

---

## What You Lose vs Inngest

1. **No Built-in UI**: Inngest has a dashboard; you'd need to build your own or use CLI/API
2. **No Auto-scaling**: You manage worker processes yourself (Inngest scales automatically)
3. **No Cloud Hosting**: You deploy the Rust server + TS workers (Inngest is SaaS)

---

## Migration Path from Inngest

If you're using Inngest today and want to self-host:

1. Replace `inngest.endpoint()` with `defineWorkflow()` + `createWorker()`
2. Replace `step.run()` with `ctx.step()`
3. Replace `step.waitForEvent()` with `ctx.waitForEvent()`
4. Replace `step.sleep()` with `ctx.sleep()`
5. Deploy the Rust engine (`cargo run --bin http-server`)
6. Deploy your TS worker (`bun examples/index.ts`)

**Result**: Same step-by-step checkpointing behavior, but fully self-hosted.

---

## Example Use Cases (Both Libraries)

- ✅ **Flight booking**: search → reserve → pay → confirm (example above)
- ✅ **Order fulfillment**: charge card → allocate inventory → ship → send tracking email
- ✅ **User onboarding**: send welcome email → wait 24h → send tips email → wait for activation event
- ✅ **Data pipelines**: fetch → transform → load → notify (each step independently retryable)
- ✅ **Approval workflows**: submit request → wait for manager approval event → execute action

---

## Summary

**Yes**, your library can mimic Inngest's functionality. The core pattern is identical:

- Both use `step.run()` / `ctx.step()` for checkpointing
- Both retry from the last successful step on failure
- Both support event-driven workflows with `waitForEvent()`

The main difference is **hosting model**:
- **Inngest**: SaaS or self-hosted Dev Server (Node.js)
- **Workflow Engine**: Self-hosted Rust binary + TypeScript workers

If you need full control over infrastructure and want Rust's performance/safety, your library is a strong alternative to Inngest.
