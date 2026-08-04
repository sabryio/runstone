# Flight Booking Example — Inngest-style Pattern

This example demonstrates the same step-by-step checkpointing pattern as [Inngest](https://www.inngest.com/):

```typescript
// Inngest pattern
const result = await step.run("process-payment", async () => {
  return await chargeCard(amount);
});

// Workflow Engine pattern (identical behavior)
const result = await ctx.step("process-payment", async () => {
  return await chargeCard(amount);
});
```

## What This Demonstrates

1. **Step Checkpointing**: Each `ctx.step()` persists its result to the engine
2. **Replay-on-Crash**: If the worker crashes mid-execution, retry resumes from the last successful step
3. **No Re-execution**: Completed steps return cached results without re-running their handlers
4. **Resilient Workflows**: Long-running operations (search → reserve → pay → confirm) survive failures

## The Workflow

```
┌─────────────────────────────────────────────────────────────┐
│  Step 1: search-availability                                │
│  ↓ (cached on retry — never re-runs)                        │
│  Step 2: reserve-flight                                     │
│  ↓ (if this fails, retry starts here)                       │
│  Step 3: process-payment                                    │
│  ↓ (if this fails, retry starts here)                       │
│  Step 4: confirm-booking                                    │
│  ↓                                                           │
│  ✓ Complete — return booking details                        │
└─────────────────────────────────────────────────────────────┘
```

## Run the Example

```bash
# Terminal 1: Start the Rust engine
cargo run --bin http-server

# Terminal 2: Run the flight booking demo
bun examples/flight-booking/index.ts
```

## Comparison with Inngest

See [INNGEST_COMPARISON.md](./INNGEST_COMPARISON.md) for a detailed side-by-side comparison.

**TL;DR**: Same step checkpointing behavior, but self-hosted instead of SaaS.
