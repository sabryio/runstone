# Scheduled One-Off Reminder Example

This example demonstrates scheduling workflow runs for a specific time in the future, similar to Inngest's event `ts` field for delayed function execution.

## What This Demonstrates

- **Scheduled execution**: Run a workflow at a specific future time
- **One-off scheduling**: Not recurring (use cron for periodic tasks)
- **Immediate vs delayed**: Compare trigger (now) vs schedule (future)

## Your Library Already Supports This!

The `Orchestrator::schedule()` method provides exactly this functionality. No library expansion needed!

## Pattern Comparison

### Inngest Pattern
```typescript
// Schedule function via event with ts field
await inngest.send({
  name: "notifications/reminder.scheduled",
  data: {
    user: { email: "user@example.com" },
    message: "Don't forget!",
  },
  ts: Date.now() + 5 * 60 * 1000, // 5 minutes from now
});
```

### Workflow Engine Pattern
```typescript
// Schedule workflow directly
await client.schedule(
  sendReminder,
  {
    user: { email: "user@example.com" },
    message: "Don't forget!",
  },
  new Date(Date.now() + 5 * 60 * 1000) // 5 minutes from now
);
```

## Key Differences

| Aspect | Inngest | Workflow Engine |
|--------|---------|-----------------|
| API | `inngest.send()` with `ts` field | `client.schedule()` with `Date` param |
| Timestamp format | Milliseconds since epoch | `Date` object or ISO string |
| Event overhead | Creates event, then triggers function | Direct workflow scheduling |
| Cancellation | Cancel by event ID | Cancel by run ID |

## Run the Example

```bash
# Terminal 1: Start the Rust engine
cargo run --bin http-server

# Terminal 2: Run the scheduled reminder demo
bun examples/scheduled-reminder/index.ts
```

## Use Cases

- **User-scheduled reminders**: Let users pick when to be notified
- **Trial expirations**: Schedule trial-end email 7 days after signup
- **Appointment reminders**: Schedule reminder 1 hour before appointment
- **Rate limiting**: Delay non-urgent tasks to smooth out load
- **Grace periods**: Schedule deletion 30 days after cancellation

## How It Works

### Rust Implementation (already exists!)

```rust
// From orchestrator.rs
pub async fn schedule(
    &self,
    workflow: &str,
    input: serde_json::Value,
    at: chrono::DateTime<chrono::Utc>,
) -> Result<RunId, WorkflowError> {
    let run_id = RunId::new();
    self.store.create_run(run_id, workflow, input.clone()).await?;

    let this = self.clone();
    let workflow = workflow.to_string();
    tokio::spawn(async move {
        let delay = (at - chrono::Utc::now()).to_std().unwrap_or_default();
        tokio::time::sleep(delay).await;  // ← Wait until scheduled time
        if let Some(def) = this.registry.get(&workflow) {
            this.spawn_execution(run_id, def, input);
        }
    });
    Ok(run_id)
}
```

The engine:
1. Creates the run immediately (with `Pending` status)
2. Spawns a background task that sleeps until the scheduled time
3. Executes the workflow at the scheduled time

### TypeScript Client (needs to be added)

```typescript
// Add to client.ts
async schedule<In, Out>(
  workflow: WorkflowDefinition<In, Out>,
  input: In,
  at: Date,
): Promise<WorkflowRun<Out>> {
  const res = await fetch(`${this.url}/schedule/${workflow.name}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      input: workflow.input.parse(input),
      at: at.toISOString(),
    }),
  });
  // ...
}
```

## Alternatives

### For Recurring Tasks
Use the Registry's event subscription system (future feature) or external cron:
```typescript
// External cron triggers workflow every day at 9am
// In crontab: 0 9 * * * curl -X POST http://engine/trigger/daily_report
```

### For Mid-Workflow Delays
Use `ctx.sleep()` or `ctx.sleepUntil()` (needs implementation):
```typescript
// Sleep for 5 minutes mid-workflow
await ctx.sleep("delay", 5 * 60 * 1000);

// Sleep until specific time (needs implementation)
await ctx.sleepUntil("wait-until-3pm", new Date("2026-08-04T15:00:00Z"));
```

## Future Enhancements

### 1. `ctx.sleepUntil()` Implementation
```typescript
// Sleep until a specific timestamp (like Inngest's step.sleepUntil)
await ctx.sleepUntil("wait-until-deadline", deadline);
```

### 2. Cancellation API
```typescript
// Cancel a scheduled workflow before it runs
await client.cancel(scheduledRunId);
```

### 3. Reschedule API
```typescript
// Change the scheduled time before execution
await client.reschedule(runId, newTime);
```

These would require Rust implementation in the orchestrator.
