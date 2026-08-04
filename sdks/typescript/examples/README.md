# TypeScript Examples

This directory contains example workflows demonstrating the Workflow Engine's capabilities.

## Examples

### 1. Basic Invoice (`basic-invoice/`)

Simple workflows demonstrating step checkpointing:
- **send_invoice**: Creates invoice and sends email (2 steps)
- **process_refund**: Issues refund and notifies customer (2 steps)

**Run:**
```bash
cargo run --bin http-server               # terminal 1
bun examples/basic-invoice/index.ts       # terminal 2
```

---

### 2. Flight Booking (`flight-booking/`)

Inngest-style workflow with 4 checkpointed steps:
1. Search for available flights
2. Reserve a seat (could time out)
3. Process payment (could fail)
4. Confirm booking

If step 2 fails, retry starts at step 2 without re-running step 1.
If step 3 fails, retry starts at step 3 without re-running steps 1-2.

**Run:**
```bash
cargo run --bin http-server                # terminal 1
bun examples/flight-booking/index.ts       # terminal 2
```

**See also:** [INNGEST_COMPARISON.md](./INNGEST_COMPARISON.md) for Inngest pattern comparison

---

### 3. Parallel Booking (`parallel-booking/`)

Demonstrates parallel step execution with `Promise.all()`:
- Books flight, hotel, and car rental **concurrently**
- Each step retries independently if it fails
- Only sends confirmation after all 3 bookings succeed

**Pattern (same as Inngest):**
```typescript
const [flight, hotel, car] = await Promise.all([
  ctx.step("book-flight", async () => bookFlight(id)),
  ctx.step("book-hotel", async () => bookHotel(id)),
  ctx.step("book-car", async () => bookCarRental(id)),
]);
```

**Run:**
```bash
cargo run --bin http-server                 # terminal 1
bun examples/parallel-booking/index.ts      # terminal 2
```

---

### 4. Full Demo (`full-demo/`)

All workflows combined in a single worker. Shows:
- Multiple workflows registered at once
- Health check with workflow list
- Step history inspection
- Recent runs query

**Run:**
```bash
cargo run --bin http-server          # terminal 1
bun examples/full-demo/index.ts      # terminal 2
```

---

## Project Structure

```
examples/
├── README.md                          # This file
├── INNGEST_COMPARISON.md              # Inngest vs Workflow Engine comparison
│
├── basic-invoice/
│   ├── index.ts                       # Demo entry point
│   ├── send-invoice.workflow.ts       # Invoice workflow definition
│   └── process-refund.workflow.ts     # Refund workflow definition
│
├── flight-booking/
│   ├── index.ts                       # Demo entry point
│   ├── book-flight.workflow.ts        # Flight booking workflow
│   └── README.md                      # Inngest pattern explanation
│
├── parallel-booking/
│   ├── index.ts                       # Demo entry point
│   ├── book-trip.workflow.ts          # Parallel trip booking (flight + hotel + car)
│   └── README.md                      # Parallel execution explanation
│
└── full-demo/
    └── index.ts                       # All workflows combined
```

---

## Common Patterns

### Step Checkpointing

```typescript
const result = await ctx.step("step-name", async () => {
  // This code runs only once. On retry, the cached result is returned.
  return await someAsyncOperation();
});
```

### Waiting for Events

```typescript
const event = await ctx.waitForEvent(paymentReceived, {
  correlationId: orderId,
  timeoutMs: 60_000,
});
```

### Parallel Execution

```typescript
const results = await ctx.parallel(
  [step1(), step2(), step3()],
  JoinPolicy.FailFast, // or CollectAll
);
```

---

## Prerequisites

1. **Rust engine running:**
   ```bash
   cargo run --bin http-server
   # Listens on http://localhost:8080
   ```

2. **TypeScript SDK built:**
   ```bash
   cd sdks/typescript
   bun install
   bun run build
   ```

---

## Key Concepts

### Workers Auto-Register Workflows

No Rust code changes needed to add workflows. The engine starts empty:

```typescript
const worker = createWorker({
  url: "http://localhost:8080",
  workflows: [myWorkflow1, myWorkflow2],
});
await worker.start(); // Workflows registered with engine NOW
```

Check `GET /health` to see registered workflows:
```json
{
  "status": "ok",
  "workflows": ["my_workflow_1", "my_workflow_2"]
}
```

### Step Replay on Crash

If a worker crashes mid-execution:
1. Engine knows which steps completed (persisted to `StateStore`)
2. Retry fetches step history from `GET /runs/:id/history`
3. `ctx.step()` returns cached results for completed steps
4. Execution resumes from the first un-checkpointed step

**Result:** No duplicate API calls, no duplicate charges, no lost work.

---

## Next Steps

- Add your own workflow in a new subfolder
- Implement `ctx.waitForEvent()` for event-driven workflows
- Use `ctx.parallel()` for concurrent step execution
- Deploy workers across multiple processes for horizontal scaling
