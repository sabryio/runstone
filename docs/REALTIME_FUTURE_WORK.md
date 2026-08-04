# Realtime Streaming - Future Work

This document tracks potential improvements and production-hardening tasks for the realtime streaming feature.

## Current Status

✅ **Implemented (MVP)**
- Core `RealtimeBus` trait with `BroadcastRealtimeBus` adapter
- SSE subscription endpoint with topic filtering
- TypeScript SDK with type-safe discriminated unions
- Worker protocol for publishing from TypeScript
- Checkpointed publishes (idempotent on retry)
- Resource cleanup via `AbortController`
- Single-run and multi-run filtering by `run_id`
- Working example with progress tracking

## Known Limitations

### 1. No SSE Reconnection
**Impact:** If SSE connection drops mid-stream, client loses updates permanently

**Current behavior:** Connection breaks, `for await` loop ends, no recovery

**Desired behavior:** 
- Automatic reconnection with exponential backoff
- Resume from last received event using `Last-Event-ID` header
- Configurable retry limit and timeout

**Implementation notes:**
- Server must include `id:` field in SSE events
- Client tracks last event ID and sends in reconnect header
- Server replays missed events from that point (requires event buffer)

---

### 2. Process Exit Workaround
**Impact:** Client example uses `process.exit(0)` instead of natural cleanup

**Current behavior:** Forced exit after displaying result

**Desired behavior:** Process exits naturally when all async resources are closed

**Status:** Should be fixed with `AbortController` cleanup - needs verification

**Test:** Remove `process.exit(0)` from example and verify clean exit

---

### 3. No Message Retention
**Impact:** Late subscribers miss messages published before subscription

**Current behavior:** `tokio::sync::broadcast` only delivers to active subscribers

**Desired behavior:**
- Optional per-channel message buffer (e.g., last 100 messages)
- New subscribers receive buffered messages on connect
- Configurable retention policy (count-based, time-based, or disabled)

**Implementation notes:**
- Add `MessageBuffer` wrapper around broadcast channel
- Store messages with timestamps in a ring buffer
- Replay on new subscription before entering live stream

---

### 4. No Backpressure Handling
**Impact:** Slow subscribers can lag and drop messages unpredictably

**Current behavior:** `tokio::sync::broadcast` drops messages for lagging receivers

**Desired behavior:**
- Monitor lag per subscriber
- Emit warning when subscriber falls behind threshold
- Optional: disconnect slow subscribers automatically
- Optional: pause publishing when all subscribers are lagging

**Implementation notes:**
- Track `broadcast::Receiver::len()` per subscriber
- Add `/metrics/realtime` endpoint showing lag distribution
- Consider separate priority tiers (real-time vs. best-effort)

---

### 5. No Observability
**Impact:** Cannot diagnose performance issues or capacity planning

**Missing metrics:**
- Active subscribers per channel/topic
- Message publish rate (messages/sec per channel)
- Subscriber lag distribution
- Connection duration percentiles
- Dropped message count per subscriber

**Desired behavior:**
- Prometheus-style `/metrics/realtime` endpoint
- Per-channel and per-topic breakdowns
- Tracing spans for publish and subscribe operations

**Implementation notes:**
- Add `Arc<Metrics>` to `BroadcastRealtimeBus`
- Increment counters on publish/subscribe/disconnect
- Use `tracing::instrument` on hot paths

---

### 6. No Rate Limiting
**Impact:** Workflow can overwhelm subscribers or server with rapid publishes

**Current behavior:** No limits on publish frequency

**Desired behavior:**
- Configurable per-channel rate limit (e.g., 100 msg/sec)
- Return error when limit exceeded (don't drop silently)
- Optional: aggregate rapid updates (e.g., collapse 10 progress updates into 1)

**Implementation notes:**
- Add `RateLimiter` to `BroadcastRealtimeBus`
- Use token bucket algorithm per channel
- Consider: Should limit be per-channel or per-workflow-run?

---

### 7. No Authentication/Authorization
**Impact:** Any client can subscribe to any channel (security risk)

**Current behavior:** `/channels/:channel/subscribe` is unauthenticated

**Desired behavior:**
- Require auth token on SSE subscription
- Validate subscriber has permission for specific `run_id` or channel
- Respect same auth model as other API endpoints

**Implementation notes:**
- Add auth middleware to SSE endpoint
- Check permissions against run ownership
- Consider: channel-level vs. run-level permissions

---

## Production Readiness Checklist

Before deploying realtime to production, complete:

- [ ] Remove `process.exit(0)` workaround from example
- [ ] Implement SSE reconnection with event replay
- [ ] Add basic observability (active subscribers, publish rate)
- [ ] Document operational characteristics (lag behavior, message retention)
- [ ] Load test with 100+ concurrent subscribers per channel
- [ ] Add authentication to SSE endpoint
- [ ] Document capacity limits (max subscribers, max channels, max msg/sec)

---

## Nice-to-Have Enhancements

### A. Multiple Topic Subscriptions with Filtering
Allow subscribing to topic patterns:
```typescript
subscribe({ client, channel, topics: ["progress.*", "error.*"] })
```

### B. Client-Side Message Batching
Aggregate rapid updates to reduce rendering cost:
```typescript
subscribe({ client, channel, topics: ["progress"], batchMs: 100 })
```

### C. Per-Message TTL
Messages older than TTL are automatically dropped:
```rust
ctx.realtime().publish_with_ttl("step", "channel", "topic", msg, Duration::from_secs(60))
```

### D. Cross-Region Fan-Out
Broadcast messages across multiple engine instances (requires message broker):
- Current: Single-process `tokio::broadcast` (in-memory only)
- Future: Redis Pub/Sub or NATS for multi-region distribution

### E. GraphQL Subscriptions Alternative
Expose realtime via GraphQL subscriptions for frontend flexibility

---

## References

- [Server-Sent Events Spec](https://html.spec.whatwg.org/multipage/server-sent-events.html)
- [Inngest Realtime Documentation](https://www.inngest.com/docs/features/inngest-functions/realtime)
- [tokio::sync::broadcast Documentation](https://docs.rs/tokio/latest/tokio/sync/broadcast/)

---

## Notes

- **No breaking changes planned** - all improvements are additive
- **Prioritize observability first** - can't optimize what we can't measure
- **SSE reconnection is highest-value feature** - makes streaming production-grade
- **Rate limiting prevents abuse** - should be implemented before public deployment
