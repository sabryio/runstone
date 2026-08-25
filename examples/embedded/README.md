# Embedded Rust Examples

Rust equivalents of every example in `sdks/typescript/examples/` — but running
the engine **directly in-process**: no HTTP server, no worker process, no SDK
client. Registering workflows on the `Registry` is the "worker starting";
the `Orchestrator` is the "client".

## Run

```bash
cargo run -p embedded-examples --bin <name>
```

| Binary | TypeScript counterpart | What it shows |
|---|---|---|
| `basic-invoice` | `basic-invoice/index.ts` | Two simple workflows, step history |
| `flight-booking` | `flight-booking/index.ts` | Inngest-style 4-step checkpointed booking |
| `parallel-booking` | `parallel-booking/index.ts` | Concurrent checkpointed steps (`try_join!`) + confirmation barrier |
| `event-driven` | `event-driven/index.ts` | Event subscription fan-out, shared workflow via `ctx.call`, recent runs |
| `failure-handler` | `failure-handler/index.ts` | Auto-reaction to the engine's `workflow/run.failed` system event (Datadog pattern) |
| `scheduled-reminder` | `scheduled-reminder/index.ts` | Immediate trigger vs `schedule(at)` future execution |
| `realtime-progress` | `realtime-progress/index.ts` | Live progress streaming over the realtime bus — no SSE needed in-process |
| `csv-import` | `csv-import/index.ts` | Publish event → resolve spawned runs by `event_id` → await output |
| `drip-campaign` | `drip-campaign/index.ts` | Correlated `wait_for_event` with timeout branch, day-scale delays (1 "day" = 2 s) |
| `ai-eval` | `ai-eval/index.ts` | Agent scored by separate scorer workflows, sequential and parallel |
| `step-fetch` | `step-fetch/index.ts` | Checkpointed HTTP fetches (retry replays cached responses). Needs internet |
| `full-demo` | `full-demo/index.ts` | Invoice + refund + flight combined, health listing, recent runs |

## TS → Rust mapping

| TypeScript SDK | This crate |
|---|---|
| `createWorker({ workflows })` + `worker.start()` | `registry.register(Wf)` before building the engine |
| `createWorkflowClient({ url })` | the `Orchestrator` handle itself |
| `client.trigger(wf, input)` / `run.wait()` | `orchestrator.trigger(name, json)` + `util::wait_for_output(...)` |
| `client.schedule(wf, input, at)` | `orchestrator.schedule(name, input, at)` |
| `client.publish(event, data)` (+ `on:` binding) | `registry.subscribe(EVENT, WF, \|p\| p)` then `orchestrator.publish(EVENT::NAME, payload)` |
| `defineEvent(name, schema)` | struct + `impl Event { const NAME }` |
| `ctx.step(name, fn)` | identical |
| `ctx.sleep(name, dur)` | identical |
| `ctx.waitForEvent(ev, { correlationId, timeoutMs })` | `ctx.wait_for_event::<Ev>(Some(&cid), timeout)` |
| `ctx.call(wf, input)` (Inngest `step.invoke`) | `ctx.call("wf_name", typed_input)` |
| `Promise.all([ctx.step(…)…])` | `futures::try_join!(ctx.step(…)…)` — each leg its own checkpoint |
| `ctx.realtime.publish(step, ch, topic, msg)` / SSE subscribe | same call; subscribe on the `RealtimeBus` handle directly |
| `ctx.fetch(url)` | `reqwest` inside a named `ctx.step` — the step result *is* the cached response |

## Notes

- `ctx.log(...)` emits `tracing::info!`; each binary installs a subscriber via
  `util::init_logging()` so those lines are visible.
- Demos scale real-world delays down (5 min → 2 s, 1 day → 2 s) so they finish
  quickly; durations are called out inline where it matters.
- For tests needing instant time travel, enable the engine's `testing`
  feature and use `test_client`/`TestEngine::advance_time`.
