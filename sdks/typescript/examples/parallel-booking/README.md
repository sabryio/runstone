# Parallel Trip Booking Example

This example demonstrates **parallel step execution with independent retry** — the same pattern as Inngest's `Promise.all()` with `step.run()`.

## The Pattern

### Inngest
```typescript
const [flight, hotel, car] = await Promise.all([
  step.run("book-flight", async () => bookFlight(flightId)),
  step.run("book-hotel", async () => bookHotel(hotelId)),
  step.run("book-car", async () => bookCarRental(carId)),
]);
```

### Workflow Engine (identical behavior)
```typescript
const [flight, hotel, car] = await Promise.all([
  ctx.step("book-flight", async () => bookFlight(input.flightId)),
  ctx.step("book-hotel", async () => bookHotel(input.hotelId)),
  ctx.step("book-car", async () => bookCarRental(input.carId)),
]);
```

## How It Works

1. **All 3 steps start at the same time** (parallel execution)
2. **Each step checkpoints independently** to the engine
3. **If the worker crashes mid-execution:**
   - On retry, each step checks if it already completed
   - Completed steps return cached results (no API call)
   - Incomplete steps execute normally

### Example Retry Scenario

```
Initial run:
  ✓ book-flight   → completed, cached
  ✓ book-hotel    → completed, cached
  ✗ book-car      → FAILED (network timeout)

Retry:
  ✓ book-flight   → returns cached result (no re-booking)
  ✓ book-hotel    → returns cached result (no re-booking)
  → book-car      → retries the actual booking
```

**Result:** No duplicate flight bookings, no duplicate hotel reservations. Only the failed step retries.

## Execution Flow

```
┌──────────────────────────────────────────────────┐
│  Start workflow                                  │
│  ↓                                               │
│  ┌────────────────┐  ┌────────────────┐         │
│  │  book-flight   │  │  book-hotel    │         │
│  │  (parallel)    │  │  (parallel)    │         │
│  └────────────────┘  └────────────────┘         │
│         ↓                    ↓                   │
│         └──────────┬─────────┘                   │
│                    ↓                             │
│         ┌──────────────────────┐                 │
│         │  book-car            │                 │
│         │  (parallel)          │                 │
│         └──────────────────────┘                 │
│                    ↓                             │
│  Wait for all 3 to complete                      │
│                    ↓                             │
│         ┌──────────────────────┐                 │
│         │  send-confirmation   │                 │
│         └──────────────────────┘                 │
│                    ↓                             │
│  ✓ Return booking details                        │
└──────────────────────────────────────────────────┘
```

## Run the Example

```bash
# Terminal 1: Start the Rust engine
cargo run --bin http-server

# Terminal 2: Run the parallel booking demo
bun examples/parallel-booking/index.ts
```

## Key Differences from Sequential Execution

### Sequential (slow, but easier to understand)
```typescript
const flight = await ctx.step("book-flight", async () => bookFlight(id));
const hotel = await ctx.step("book-hotel", async () => bookHotel(id));
const car = await ctx.step("book-car", async () => bookCarRental(id));
// Total time: 3 seconds (if each booking takes 1s)
```

### Parallel (fast, better user experience)
```typescript
const [flight, hotel, car] = await Promise.all([
  ctx.step("book-flight", async () => bookFlight(id)),
  ctx.step("book-hotel", async () => bookHotel(id)),
  ctx.step("book-car", async () => bookCarRental(id)),
]);
// Total time: 1 second (all bookings run concurrently)
```

## When to Use Parallel Execution

✅ **Use parallel execution when:**
- Steps are independent (one doesn't need the result of another)
- You want to minimize total workflow execution time
- External API calls can run concurrently (flight, hotel, car bookings)

❌ **Don't use parallel execution when:**
- Steps have dependencies (payment must happen before confirmation)
- You want to preserve a specific order for business logic
- One step needs the output of another step

## Advanced: FailFast vs CollectAll

Your library also supports `ctx.parallel()` with explicit policies:

```typescript
// FailFast: abort remaining steps if any fails
const results = await ctx.parallel(
  [bookFlight(), bookHotel(), bookCar()],
  JoinPolicy.FailFast
);

// CollectAll: wait for all, even if some fail
const results = await ctx.parallel(
  [bookFlight(), bookHotel(), bookCar()],
  JoinPolicy.CollectAll
);
```

With `Promise.all()`, the behavior is similar to `FailFast` — if any step throws, the promise rejects immediately.
