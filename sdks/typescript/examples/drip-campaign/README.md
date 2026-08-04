# Drip Email Campaign Example

This example demonstrates a signup drip campaign with conditional logic based on user engagement, following the Inngest pattern.

## What This Demonstrates

- **Event-triggered workflows**: Start on `app/signup.completed` event
- **Conditional logic**: Different emails based on user behavior (clicked vs. didn't click)
- **Time delays**: `ctx.sleep()` for multi-day scheduling
- **External event waiting**: `ctx.waitForEvent()` with timeout (wait for email click)
- **External system checks**: Database lookup before sending final email

## Campaign Flow

```
┌─────────────────────────────────────────────────────────────────┐
│  1. Send welcome email                                          │
│  ↓                                                               │
│  2. Wait up to 3 days for user to click any link               │
│     ↓ (clicked)                    ↓ (timeout — no click)      │
│  3a. Wait 1 day                   3b. Skip directly to step 4   │
│      Send power user tips                                       │
│      Wait 1 more day                                            │
│     ↓                                    ↓                      │
│  4. Check user's plan in database                               │
│     ↓                                                           │
│  5. If not pro: send trial offer                                │
│     ↓                                                           │
│  ✓ Campaign complete                                            │
└─────────────────────────────────────────────────────────────────┘
```

## Pattern Comparison

### Inngest
```typescript
const clickEvent = await step.waitForEvent("wait-for-engagement", {
  event: "resend/email.clicked",
  if: `async.data.email_id == ${emailId}`,
  timeout: "3 days",
});

if (clickEvent) {
  await step.sleep("delay", "1 day");
}
```

### Workflow Engine
```typescript
try {
  const clickEvent = await ctx.waitForEvent(emailClickedEvent, {
    correlationId: emailId, // Only receive clicks for THIS email
    timeoutMs: 3 * 24 * 60 * 60 * 1000, // 3 days
  });

  // User clicked!
  await ctx.sleep("delay", 1 * 24 * 60 * 60 * 1000); // 1 day
} catch (err) {
  // Timeout — user didn't click
}
```

## Key Differences

| Aspect | Inngest | Workflow Engine |
|--------|---------|-----------------|
| Event filter | `if: "expression"` (string predicate) | `correlationId` (scoped delivery) |
| Timeout syntax | `"3 days"` (human-readable) | `3 * 24 * 60 * 60 * 1000` (milliseconds) |
| Timeout handling | `if (clickEvent)` check | `try/catch` around `waitForEvent` |
| Sleep syntax | `"1 day"` (human-readable) | `24 * 60 * 60 * 1000` (milliseconds) |

## Run the Example

```bash
# Terminal 1: Start the Rust engine
cargo run --bin http-server

# Terminal 2: Run the drip campaign demo
bun examples/drip-campaign/index.ts
```

## Production Considerations

### Time Delays
The demo uses short sleeps for testing. In production:
- Use real day/hour durations: `ctx.sleep("delay", 24 * 60 * 60 * 1000)`
- Or use TestClock for fast-forward testing: `test_engine.advance_time(Duration::from_days(1))`

### Event Delivery
In production, email services (Resend, SendGrid, etc.) would POST webhooks to your engine:
```bash
POST http://your-engine.com/publish/resend/email.clicked
{
  "payload": {
    "email_id": "email_abc123",
    "user_email": "user@example.com",
    "link_url": "https://acme.com/dashboard"
  },
  "correlation_id": "email_abc123"  // Scoped delivery
}
```

### Correlation ID Strategy
- **Email-scoped**: Use `email_id` as correlation ID (wait for click on specific email)
- **User-scoped**: Use `user_id` as correlation ID (any email click by this user)
- **Run-scoped**: Use `run_id` (default — any related event)

### Error Handling
```typescript
try {
  const clickEvent = await ctx.waitForEvent(emailClickedEvent, {
    correlationId: emailId,
    timeoutMs: 3 * 24 * 60 * 60 * 1000,
  });
  // Handle engaged user
} catch (err) {
  if (err.message.includes("timed out")) {
    // User didn't engage — handle unengaged path
  } else {
    throw err; // Real error — propagate
  }
}
```

## Extending This Pattern

- Add more engagement signals (email opens, form submissions, feature usage)
- Implement A/B testing by varying email content across runs
- Track conversion rates by storing outcomes in database
- Use `ctx.call()` to invoke reusable email sender workflows
- Add unsubscribe handling via additional event listeners
