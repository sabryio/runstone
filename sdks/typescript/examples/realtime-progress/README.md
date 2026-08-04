# Realtime Progress Example

Demonstrates streaming live updates from a long-running workflow via Server-Sent Events (SSE).

## Pattern

This example shows the **single-run progress tracking** pattern:
- Workflow publishes progress updates to a dedicated channel
- Client subscribes to the channel filtered by `run_id`
- Updates stream in real-time as the workflow executes

## What it does

1. Worker registers the `process_task` workflow
2. Client triggers the workflow with `taskId` and `steps` parameters
3. Workflow publishes three types of updates:
   - `started`: Task begins
   - `progress`: Incremental progress (0-100%)
   - `completed`: Task finishes
4. Client subscribes and displays live progress bar

## Running the example

### Terminal 1: Start the engine

```bash
cargo run --bin http-server
```

### Terminal 2: Start the worker

```bash
cd sdks/typescript
bun examples/realtime-progress/index.ts worker
```

### Terminal 3: Trigger and watch

```bash
cd sdks/typescript
bun examples/realtime-progress/index.ts client
```

You'll see output like:

```
🚀 Triggering workflow...

✅ Workflow triggered: 01234567-89ab-cdef-0123-456789abcdef

📡 Subscribing to realtime updates...

[10:45:00 PM] 🎬 Task started: task-123
[10:45:01 PM] ⏳ Progress: [██░░░░░░░░░░░░░░░░░░] 10% (1/10)
[10:45:02 PM] ⏳ Progress: [████░░░░░░░░░░░░░░░░] 20% (2/10)
[10:45:03 PM] ⏳ Progress: [██████░░░░░░░░░░░░░░] 30% (3/10)
...
[10:45:10 PM] ⏳ Progress: [████████████████████] 100% (10/10)
[10:45:10 PM] ✅ Task completed: Processed 10 steps

📦 Final result: { success: true, processed: 10 }
```

## Key Implementation Details

### Workflow Side (TypeScript Worker)

```typescript
await ctx.realtime.publish(
  "progress-1",              // Step name (checkpointed)
  "task-progress",           // Channel name
  "progress",                // Topic name
  { percent: 10, ... }       // Message payload
);
```

**All publishes are checkpointed as steps** — on retry, duplicate messages are not sent (idempotent).

### Client Side (Subscriber)

```typescript
const stream = await subscribe({
  url: "http://localhost:8080",
  channel: taskProgressChannel,
  topics: ["started", "progress", "completed"],
  filter: { runId: handle.id },  // Only updates from this specific run
});

for await (const message of stream) {
  console.log(message.topic, message.data);
}
```

**SSE keeps the connection open** — messages arrive immediately as the workflow publishes them.

## Architecture

```
┌──────────┐         ┌────────────┐         ┌──────────┐
│  Worker  │────────▶│   Engine   │◀────────│  Client  │
│ (process)│ publish │ (broadcast)│ subscribe│ (watch)  │
└──────────┘         └────────────┘         └──────────┘
                           │
                     tokio::broadcast
                     (in-memory fanout)
```

- Worker publishes via `POST /internal/realtime/publish`
- Engine broadcasts to all subscribers via `tokio::sync::broadcast`
- Client receives via `GET /channels/:channel/subscribe` (SSE)

## Extending this example

### Multi-run fan-out

Remove the `filter` to receive updates from ALL runs of the workflow:

```typescript
const stream = await subscribe({
  url,
  channel: taskProgressChannel,
  topics: ["started", "progress", "completed"],
  // No filter — see updates from every process_task run
});
```

### Multiple topics per channel

Add more topics to the channel definition:

```typescript
const taskProgressChannel = defineChannel({
  name: "task-progress",
  topics: {
    started: { schema: z.object({ ... }) },
    progress: { schema: z.object({ ... }) },
    completed: { schema: z.object({ ... }) },
    error: { schema: z.object({ message: z.string() }) },     // NEW
    warning: { schema: z.object({ message: z.string() }) },   // NEW
  },
});
```

Then subscribe to specific topics:

```typescript
const stream = await subscribe({
  url,
  channel: taskProgressChannel,
  topics: ["error", "warning"],  // Only errors and warnings
});
```

### Human-in-the-loop

Combine realtime with `ctx.waitForEvent()`:

```typescript
// In workflow:
await ctx.realtime.publish("ask", "approval", "requested", {
  confirmationId: crypto.randomUUID(),
  message: "Approve deployment to production?",
});

const response = await ctx.waitForEvent(approvalEvent, {
  correlationId: confirmationId,
  timeoutMs: 60_000, // 1 minute
});

if (response.approved) {
  // continue...
}
```

The client subscribes to the `requested` topic, shows a UI prompt, and publishes an approval event back.
