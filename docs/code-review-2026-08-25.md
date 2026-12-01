# Code Review — runstone (Rust)

**Date:** 2026-08-25
**Scope:** Full read of `src/` (core library) and `crates/runstone-http/` — ~3,300 lines of Rust.
**Focus:** correctness — logic errors, concurrency bugs, ownership/clones, error-handling gaps, silent failures.

> **✅ Addendum (same day): findings 1–11 + 16 + 19–21 have been FIXED**, each with a
> regression test. `cargo test --workspace` is green across 5 consecutive runs
> (20 lib tests + doctests), `cargo clippy --workspace --all-targets` is clean.
> See "Fixes applied" at the end of this document. Findings 12–15, 17, 18, and 22
> remain open by design (architectural or policy decisions).

---

## Summary

| # | Severity | Finding | Location |
|---|----------|---------|----------|
| 1 | 🔴 Critical | Leased remote runs are never reclaimed when a worker dies | `application/remote.rs`, `application/remote_workflow.rs` |
| 2 | 🔴 Critical | Concurrency-slot accounting is asymmetric (leaks & erosion) | `application/orchestrator.rs` |
| 3 | 🔴 Critical | `cancel()` ↔ `spawn_execution` insert/remove race | `application/orchestrator.rs:298–303, 422–433` |
| 4 | 🔴 Critical | `trigger_idempotent` check-then-act race → duplicate runs | `application/orchestrator.rs:167–179` |
| 5 | 🔴 Critical | `WorkflowInvoker::call` leaves failed sub-runs `Pending` forever | `application/orchestrator.rs:442–476` |
| 6 | 🔴 Critical | Scheduled runs fire *after* drain (and ignore pause) | `orchestrator.rs:118–144`, `admin.rs:31–47` |
| 7 | 🟠 High | `retry()` on a non-terminal run → two concurrent executions of the same `run_id` | `orchestrator.rs:307–317` |
| 8 | 🟠 High | `MemoryEventBus` silently swallows `Lagged` → correlated waits hang | `adapters/memory/event_bus.rs:67` |
| 9 | 🟠 High | `set_status` has no state-machine guards (cancel erases `Completed`) | `adapters/memory/state.rs:136–145` |
| 10 | 🟠 High | `POST /runs/:id/steps` accepts anything — orphan checkpoints, silent 204 | `handlers/run.rs:54–68`, `state.rs:110–119` |
| 11 | 🟠 High | `publish()` returns success even when every subscriber failed | `orchestrator.rs:199–208` |
| 12 | 🟡 Medium | Timeout applies *per attempt*; backoff/timeout ignore injected `Clock` | `orchestrator.rs:349–373` |
| 13 | 🟡 Medium | `RunFilter.status` / `cursor` silently ignored by the store | `adapters/memory/state.rs:55–73` |
| 14 | 🟡 Medium | Unbounded growth: runs/steps tables, `pending` map, realtime channels | multiple |
| 15 | 🟡 Medium | Long-poll `poll()` serializes all workers for a workflow | `application/remote.rs:145–165` |
| 16 | 🟢 Low | Log prints arbitrary worker id; 2nd worker's config silently dropped | `remote.rs:71–86` |
| 17 | 🟢 Low | Poisoned `std::sync::Mutex` → cascading panics on every later trigger | throughout orchestrator/registry/hub |
| 18 | 🟢 Low | Dead/misleading metadata: `attempt: 1` hardcoded, `Cancelled` error variant unused, timeout error labels workflow as "step" | various |
| 19 | 📄 Docs | Broken doctest + README: `Orchestrator::new` called with 4 args (takes 5) ⚠️ | `lib.rs:51`, `README.md:235` |
| 20 | 📄 Docs | `JoinPolicy::FailFast` comment contradicts the implementation | `types/retry.rs:47–53` vs `context.rs:110–139` |
| 21 | 📄 Docs | Test utilities are `#[cfg(test)]`-gated but README shows external use | `clock.rs:25`, `orchestrator.rs:494` |
| 22 | 🔒 Security | Unauthenticated admin/internal routes, `0.0.0.0` default bind, SSRF via `/internal/fetch` | `bootstrap/config.rs`, `server.rs`, `handlers/worker.rs:82` |

15 of the findings are behavioral bugs; the rest are doc/API-contract mismatches and hardening notes.

---

## 🔴 Critical

### 1. Leased remote runs are never reclaimed when a worker dies

**Where:** `src/application/remote.rs:122–141` (`enqueue`), `:167–180` (`complete`), `src/application/remote_workflow.rs:45–65`

The lease protocol has no lease timeout, no heartbeat, and no requeue. Sequence:

1. Worker long-polls `GET /internal/lease/:workflow` → gets `Lease { run_id, input }`.
2. Worker dies (crash, network partition, SIGKILL) without posting `POST /internal/complete/:run_id`.
3. The `oneshot::Sender` for that run stays in `RemoteHub.pending` **forever** — nothing removes it except `complete()`.
4. `RemoteWorkflow::run_erased` is parked on `rx.await`. Because the sender is still alive inside the `pending` map, `rx.await` never resolves — not even on worker disconnect. The run sits in `Running` until the outer `config.timeout` fires (**default: 24 hours**, `types/retry.rs:66`).
5. The retry loop then re-dispatches — inserting *another* `pending` entry (the old one is still leaked) — up to `max_attempts` (default 5). Worst case a run is stuck for ~5 days before dead-lettering.

Additionally, `unregister_worker` (`remote.rs:102–120`) deletes the queue/receiver for a workflow when the last worker leaves, while leases handed out seconds earlier are still in flight. Those completions will hit `NotFound` in `complete()`.

**Impact:** silent loss of remote work for hours-to-days, plus unbounded `pending` map growth. This is the biggest durability gap in the engine, and it is invisible: the run just shows `Running`.

**Fix direction:** track `(run_id → worker_id, leased_at)`; add a reaper that re-enqueues leases whose TTL expired and evicts dead entries from `pending`; resolve the `oneshot` with an error on requeue so `rx.await` wakes immediately.

### 2. Concurrency-slot accounting is asymmetric

**Where:** `src/application/orchestrator.rs:99–108 / 234–243` (increment), `:422–427` (decrement), `:118–144` (`schedule`), `:307–317` (`retry`)

Three distinct defects around `active_counts`:

- **a) Leak on `create_run` failure.** The slot is incremented *before* `store.create_run(...).await?`. If the store errors, `?` returns without decrementing. With `MemoryStateStore` this never fires, but the moment a real (fallible) `StateStore` adapter lands, every storage hiccup permanently consumes a concurrency slot until the workflow wedges at `ConcurrencyLimitReached`.
- **b) Decrement without increment.** `spawn_execution`'s cleanup decrements whenever `config.concurrency_limit.is_some()`. But **`schedule()`** (line 140) and **`retry()`** (line 315) call `spawn_execution` directly and never increment. Each scheduled/retried run that finishes steals a slot from legitimately counted runs → the effective limit erodes below its configured value and the limit stops being enforced.
- **c) Stale-entry underflow is masked, not handled:** `get_mut(...).saturating_sub(1)` quietly tolerates the missing increments that (b) causes — hiding the accounting mismatch instead of surfacing it.

**Fix direction:** move slot acquisition/release into one pair of functions used by *every* dispatch path (trigger, event, schedule-fire, retry), acquire after `create_run` succeeds, and release exactly once per acquisition (guard object or explicit paired call).

### 3. `cancel()` ↔ `spawn_execution` insert/remove race

**Where:** `src/application/orchestrator.rs:430–433` (insert after `tokio::spawn`), `:298–303` (`cancel`), `admin.rs:36–38` (drain reads the same map)

`running.insert(run_id, handle.abort_handle())` happens **after** `tokio::spawn` returns. Two windows:

- **Cancellation silently lost:** `cancel()` arriving in that window finds no entry, skips the `abort()`, and still writes `RunStatus::Cancelled` — then the still-running task finishes and overwrites the status with `Completed`/`Failed`. The caller was told the run was cancelled; it wasn't.
- **Stale `AbortHandle` leaks and wedges `drain`:** if the task finishes before the insert executes (fast workflows, instant panic), its `remove(&run_id)` runs *before* the insert, leaving a dead `AbortHandle` in the map forever. `AdminClient::drain` polls `running.is_empty()` and will spin until its timeout on an otherwise-idle engine. The same window lets `drain` report success while a just-triggered run hasn't registered yet.

**Fix direction:** insert the `AbortHandle` before any await point can matter — e.g. create the task with `tokio::spawn` but have the task itself first wait on a `watch`/`Notify` "registered" signal, or register via a `tokio::sync::mpsc` consumed by a dedicated registrar task so insertion order is total. Alternatively make `cancel` idempotent-with-status-check: refuse to mark `Cancelled` if the run already reached a terminal status.

### 4. `trigger_idempotent` check-then-act race → duplicate runs

**Where:** `src/application/orchestrator.rs:167–179`

```rust
if let Some(existing) = self.store.find_by_idempotency_key(key).await? { return Ok(existing); }
let run_id = self.trigger(workflow, input).await?;
self.store.put_idempotency_key(key, run_id).await?;
```

Two concurrent HTTP requests carrying the same idempotency key both observe `None`, both call `trigger()`, and both start real, side-effecting runs. The second `put_idempotency_key` overwrites the first. The deduplication the API promises (`TriggerRequest.idempotency_key`) does not hold under the exact concurrency it exists for.

**Fix direction:** add `StateStore::put_idempotency_key_if_absent(key, run_id) -> Option<RunId>` (a single atomic insert-or-get; trivially expressible with `HashMap::entry` today and `INSERT … ON CONFLICT DO NOTHING` in Postgres later), and abort/abandon the loser run before it spawns.

### 5. `WorkflowInvoker::call` leaves failed sub-runs `Pending` forever

**Where:** `src/application/orchestrator.rs:442–476`

The `ctx.call` path creates a run row, executes inline, and writes `Completed` — but has **no failure branch**. If `def.run_erased(...)` returns `Err`, the error propagates to the caller and the row created at line 454 stays `Pending` indefinitely. Every failed nested call permanently inflates `pending` in `/metrics` and lingers in `GET /runs`. The path also skips the retry/timeout/concurrency machinery the `trigger` path applies, so the same workflow has different delivery semantics depending on how it was invoked.

**Fix direction:** mirror `spawn_execution`'s terminal-write: `Err(e) => store.set_status(run_id, Failed { .. })` before returning. Longer term, route `call` through the same dispatch core as `trigger`.

### 6. Scheduled runs fire *after* drain (and ignore pause)

**Where:** `src/application/orchestrator.rs:118–144`, `src/application/admin.rs:31–47`

`drain()` sets `draining` and waits only for the `running` map to empty. A run scheduled for the future is a detached `tokio::spawn` sleeping until `at`; it is invisible to drain. When the timer fires, it calls `spawn_execution` **directly**, and `spawn_execution` never consults `draining` (or `paused`). Result: `POST /admin/drain` returns `200 OK` ("engine quiesced"), and the engine starts new runs afterwards anyway. Paused workflows' pending schedules likewise fire unimpeded.

**Fix direction:** check `draining`/`paused` inside `spawn_execution` (single choke point — this also fixes finding 2b's siblings); have `drain` account for outstanding scheduled timers (keep their `AbortHandle`s or a counter), or persist schedules as `Pending` rows drained by a dispatcher loop instead of raw timer tasks.

---

## 🟠 High

### 7. `retry()` on a non-terminal run duplicates execution

**Where:** `src/application/orchestrator.rs:307–317`

`retry()` never inspects the current status. Calling it while a run is still `Running` (or `Pending`) spawns a **second concurrent task executing the same `run_id`**: both race through `ctx.step` against the same step cache, interleaving `StepRecord`s, doubling side effects (steps are only idempotent-safe *sequentially*), and racing each other's terminal `set_status`. The same applies to `requeue_dead_letter` (it delegates to `retry`) and widens finding 3's window.

**Fix direction:** refuse unless `snapshot.status.is_terminal()` (or transition atomically via compare-and-set in `StateStore::set_status`).

### 8. `MemoryEventBus` silently swallows `Lagged` — correlated waits hang

**Where:** `src/adapters/memory/event_bus.rs:67`

```rust
BroadcastStream::new(rx).filter_map(|r| r.ok()).filter_map(...)
```

All waiters on an event name share one broadcast channel with capacity **256**. Under load (many concurrent `wait_for_event` calls + fan-out traffic), a slow waiter overflows; `RecvError::Lagged(n)` is discarded by `.ok()` and the stream *silently resumes past n events* — possibly skipping exactly the correlated event being waited for. `wait_for_event` then blocks until timeout and reports a spurious `Timeout` even though the event **was** published. Nothing is logged. Contrast `BroadcastRealtimeBus` (`realtime.rs:124–127`), which at least warns on lag.

**Fix direction:** surface `Lagged` as a `WorkflowError::Internal("missed N events")` instead of filtering it out; consider per-subscriber channels or a much larger/adaptive capacity.

### 9. `set_status` has no state-machine guards

**Where:** `src/adapters/memory/state.rs:136–145` (and trait, `ports/traits.rs:40`)

Any status can overwrite any other. Concrete failure: `POST /runs/:id/cancel` on a **completed** run flips it to `Cancelled`, destroying the stored `Completed { output }` — the result is unrecoverable. Symmetrically, a finishing task can overwrite a just-written `Cancelled` (finding 3). `RunStatus::is_terminal` exists but is never consulted on the write path.

**Fix direction:** enforce transitions in the store (e.g. `set_status` refuses to leave a terminal status, or a CAS-style `transition(id, from, to)`), and make handlers return `409` per the already-mapped `WorkflowError::Cancelled` arm in `dto/error.rs`.

### 10. `POST /runs/:id/steps` accepts anything — orphan checkpoints, silent 204

**Where:** `crates/runstone-http/src/handlers/run.rs:54–68`, `src/adapters/memory/state.rs:110–119`

`write_step` never verifies the run exists or is non-terminal, and `record_step` blindly appends. A mistyped `run_id` yields **`204 No Content`** plus a permanently orphaned step record; checkpoints can also be written into `Cancelled`/`Completed` runs, and existing step results can be shadowed (latest-wins lookup in `get_step_result`). For an endpoint whose entire purpose is durability of the checkpoint log, silently succeeding on invalid input is the worst failure mode — the TS worker believes its progress is saved.

**Fix direction:** `get_run` first (404 on unknown), reject terminal statuses, and consider rejecting a second *successful* record for the same `(run_id, step)` unless it supersedes a failure.

### 11. `publish()` returns success even when every subscriber failed

**Where:** `src/application/orchestrator.rs:199–208`

Fan-out errors (unknown workflow, concurrency limit, store failure) are reduced to `tracing::error!`, and the publisher gets `Ok(event_id)` → HTTP `201`-style success. An event that triggered **zero** workflows is indistinguishable in the response from one that triggered all of them. For the Inngest-style half of this engine's value proposition, that is a silent integration failure.

**Fix direction:** return per-subscriber outcomes in `PublishResponse { event_id, triggered: [...], failed: [...] }` (or fail the request when all deliveries failed).

---

## 🟡 Medium

### 12. Timeout is per-attempt, and timers bypass the injected `Clock`

**Where:** `src/application/orchestrator.rs:349–373`

- `tokio::time::timeout(config.timeout, …)` lives *inside* the retry loop, so worst-case wall time is `max_attempts × timeout + Σ backoff` (default: 5 × 24 h ≈ 5 days), not `timeout`. If intentional, it deserves a doc line; if not, the timeout belongs outside the loop (or needs an explicit overall deadline).
- All engine-side timing — attempt timeout, backoff sleep (`:370`), `wait_for_event` timeout (`context.rs:195`), `schedule`'s timer (`:137–138`), `poll` long-poll — uses `tokio::time` directly. Only `ctx.sleep` honors the injected `Clock`, so `TestClock.advance_time` fast-forwards user sleeps but not retries, timeouts, or schedules. That makes the virtual-clock testing story partially ineffective for exactly the scenarios (retry/backoff) it matters most.

### 13. `RunFilter.status` / `cursor` silently ignored

**Where:** `src/adapters/memory/state.rs:55–73`; struct at `domain/types/run.rs:50–57`

`list_runs` filters on `workflow`, `since`, `event_id` — but `status` and `cursor` are accepted and dropped, and `next_cursor` is hardwired `None`. Today no HTTP query exposes them, so it's latent — but the moment the dashboard or a future handler passes `status: Some("failed")`, it will get *all* runs and look like a working filter. Pagination advertised by `Paginated.next_cursor` doesn't exist. `dead_letters` (`admin.rs:49–62`) additionally scans and clones every run of a workflow to filter in memory.

**Fix direction:** implement or remove the fields; returning `Unsupported` beats silently ignoring a filter.

### 14. Unbounded growth in three places

- `MemoryStateStore`: runs/steps/idempotency maps never evict (acknowledged in README for restart-durability, but unbounded *process-lifetime* growth isn't).
- `RemoteHub.pending`: grows on every abandoned run (findings 1, 3) and on the error path in `enqueue` (`remote.rs:129` inserts into `pending` **before** validating the queue exists; both early-return paths leak the sender).
- `BroadcastRealtimeBus`: channels/topics are created lazily from **user-controlled strings** via `POST /internal/realtime/publish` and `GET /channels/:channel/subscribe` — unbounded unique names ⇒ trivial memory-exhaustion DoS against an exposed server.

### 15. Long-poll serializes all workers for a workflow

**Where:** `src/application/remote.rs:159`

Each workflow's receiver sits behind one `AsyncMutex`; only one worker can be inside `rx.recv()` at a time. With N workers polling a quiet queue at 25 s timeouts, workers queue up behind each other: worker B's request can stall ~25 s behind A's idle long-poll even when work arrives mid-window (A grabs it, but B couldn't contend). Throughput on multi-worker setups is artificially serialized and latency is jittery.

**Fix direction:** hand each waiter its own `tokio::sync::Notify`-style wakeup or use an mpsc with fair multi-consumer semantics; the current design only works acceptably for one worker per workflow.

---

## 🟢 Low

### 16. Misleading registration bookkeeping — `remote.rs:71–86`
The post-register log prints `workers.keys().last().unwrap_or(...)` — an arbitrary map key, frequently *not* the worker that just connected. And when a second worker registers an already-present workflow name, its `concurrency_limit` is silently discarded (first registrant's config wins). Both make production debugging of multi-worker topologies actively misleading.

### 17. Poisoned mutexes escalate a panic into an outage — throughout
Every `Mutex.lock().unwrap()` (`orchestrator.rs:88,100,223,235,299,330…`, `registry.rs`, `remote.rs`, `admin.rs:37`). A panic *while holding* `active_counts` (e.g. a buggy workflow's `map` fn panicking inside a lock scope) poisons it permanently → every subsequent `trigger` panics. Given the tiny critical sections, `parking_lot::Mutex` or a documented poison-recovery policy is cheap insurance. Same pattern for `Registry`'s `RwLock`s and `BroadcastRealtimeBus` (which at least maps poisoning to `WorkflowError::Internal` — inconsistent with the rest).

### 18. Dead/misleading metadata
- `attempt` is hardcoded `1` in every `StepRecord` writer (`context.rs:79,87`, `orchestrator.rs:291`) — the field can't ever say anything else; history can't distinguish attempts.
- `WorkflowError::Cancelled` (`error.rs:30–31`) appears to be constructed nowhere; `cancel` communicates via `RunStatus`.
- The run-level timeout is reported as `Timeout { step: <workflow name> }` (`orchestrator.rs:358`) — the "step" field carries a workflow name, defeating the taxonomy's own stated goal ("callers never need to string-match").

---

## 📄 Documentation / API-contract mismatches

### 19. Broken doctest & README snippet ⚠️ *unverified — build to confirm*
`lib.rs:51` (doctest) and `README.md:235` call `Orchestrator::new(registry, store, bus.clone(), bus)` — **4 arguments** against the 5-parameter signature at `orchestrator.rs:32–38` (missing `realtime_bus`). `no_run` doctests still must compile, so `cargo test --doc` should fail, and the README's flagship embedded example won't compile as printed.

### 20. `JoinPolicy::FailFast` comment contradicts the code
`types/retry.rs:49–51` says early-cancel "is a follow-up, not built yet," but `Context::parallel` (`context.rs:121–129`) *does* cancel by dropping the `FuturesUnordered` on `?`, and the README advertises "real cancellation." One of the three statements is wrong (the comment), and it's the one a maintainer reading the type definition will trust.

### 21. Test utilities gated behind `#[cfg(test)]` while README documents them
`TestClock` (`clock.rs:25`) and `orchestrator::test::test_client` (`orchestrator.rs:494`) exist only under `cfg(test)` — invisible to downstream crates. The README's "Testing a workflow" section shows user tests importing `test_client`; that won't compile outside this workspace. Either feature-gate them behind a `testing` cargo feature (compiled for consumers) or fix the docs.

---

## 🔒 Security observations (brief — correctness review, not an audit)

- **No authentication anywhere**, including `/admin/*` (pause/resume/drain/dead-letter) and `/internal/*` (arbitrary run cancellation, checkpoint forgery via finding 10) — combined with the **default bind `0.0.0.0:8080`** (`bootstrap/config.rs:12`), any LAN peer can administer the engine.
- **SSRF by design** in `POST /internal/fetch/:run_id` (`handlers/worker.rs:82–149`): the engine fetches arbitrary URLs from worker-supplied requests, reachable to `localhost`/link-local/metadata endpoints. Fine for a trusted-network example; worth an explicit warning in the README before anyone deploys it.
- Nit: `execute_fetch` constructs a fresh `reqwest::Client` per request (`:99`) — no connection/TLS reuse under load.

---

## What's done well (for balance)

- **Cached-failure semantics in `Context::step`** (`context.rs:67–75`): replay deliberately skips only cached *successes*, so retry can actually re-execute a failed step — subtle and correctly handled, with a comment explaining why.
- **FailFast cancellation** via dropping `FuturesUnordered` is real cancellation, correctly implemented.
- **Subscribe-before-wait ordering** in `wait_for_event` and the HTTP `wait_event` handler — no missed-event window between subscribing and arming the timeout.
- **Consistent Clean Architecture layering**; the ports are genuinely narrow (`RunReader` split, ISP on publisher/subscriber), and swapping the memory adapters for Postgres touches no domain code.
- `BroadcastRealtimeBus` handles lag and lock poisoning more defensively than its sibling adapters — worth promoting those patterns into `MemoryEventBus`/`Orchestrator` rather than the reverse.

## Suggested order of attack

1. Findings **2 + 6 + 3** together — one refactor: a single dispatch choke point that owns slot accounting, pause/drain checks, and synchronous run-registration. They're the same root cause (three dispatch paths, divergent invariants).
2. Finding **1** — lease TTL + reaper + `pending` eviction; this is the one most likely to bite in the first real multi-process deployment.
3. Findings **4, 5, 7, 9, 10** — small, independent, mostly guard-clauses plus one new `StateStore` method.
4. Finding **8** — one-line change now (log it), proper fix when the Postgres event adapter lands.
5. Docs batch (**19–21**) — cheap, and 19 may already be breaking `cargo test`.

---

## Fixes applied (2026-08-25, same day as review)

All fixes carry a named regression test; `cargo test --workspace` green ×5 consecutive runs, clippy clean.

| Finding | Fix | Regression test |
|---|---|---|
| 1 — Leased remote runs never reclaimed | `RemoteHub::abandon` drop-guard in `RemoteWorkflow::run_erased` (cancel/timeout cleans pending entry); `enqueue` validates queue before touching `pending`; `unregister_worker` resolves outstanding leases of the dead workflow with an explicit error so runs fail immediately instead of hanging to timeout | `last_worker_disconnect_fails_outstanding_lease`, `enqueue_unknown_workflow_does_not_leak_pending_entry`, `abandon_cleans_pending_and_late_complete_is_not_found`, `last_worker_disconnect_resolves_outstanding_lease` |
| 2 — Slot accounting asymmetric | `SlotGuard` (RAII) acquired on every dispatch path via `acquire_slot`; released exactly once on drop at task end or on post-acquisition failure. `schedule` fire and `retry` now acquire like `trigger` | `store_failure_does_not_leak_concurrency_slot`, `scheduled_runs_count_toward_concurrency_limit` |
| 3 — Cancel ↔ spawn race | `RunEntry { abort, cancelled }` inserted into `running` **before** `tokio::spawn`; cancel sets flag then aborts; task honors flag as first action; parent closes the final handle-attachment gap. Aborted tasks' map cleanup done by canceller | `cancel_beats_registration_race` |
| 4 — Idempotency TOCTOU | New `StateStore::put_idempotency_key_if_absent` (atomic insert-or-get); loser cancels its duplicate run and returns the winner's id | `idempotent_trigger_is_atomic_under_concurrency` |
| 5 — ctx.call leaves Pending phantoms | Failure branch writes `Failed` before propagating the error | `failed_ctx_call_marks_subrun_failed` |
| 6 — Schedule fires after drain/pause | Pause/drain enforced at FIRE time through shared `check_admission`; rejected fires marked `Failed` with reason; unregistered-workflow fires also fail closed | `drain_prevents_scheduled_runs_from_firing` |
| 7 — Retry on live run duplicates execution | `retry` requires a terminal status; admission + slot acquisition apply to retries too | `retry_refused_while_run_is_live` |
| 8 — Bus swallows Lagged | `EventSubscriber` streams now yield `Result<Value, WorkflowError>`; lag surfaces as an error and fails the wait instead of silently skipping | `lag_is_surfaced_as_error_not_silently_skipped` |
| 9 — Unguarded set_status | Memory store enforces: terminal `Completed`/`Cancelled` only exitable via explicit restart (`Running`); new `WorkflowError::InvalidTransition` mapped to HTTP 409 | `set_status_enforces_terminal_transitions`, `cancel_after_complete_is_rejected` |
| 10 — write_step accepts anything | `record_step` rejects unknown runs (`NotFound`) and terminal runs (`InvalidTransition`) at the store, protecting every writer incl. HTTP | `record_step_rejects_unknown_and_terminal_runs` |
| 11 — publish hides failures | `publish_correlated` returns `(event_id, Vec<FanoutDelivery>)`; HTTP response gained `triggered[]` / `failed[{workflow,error}]` | `publish_reports_failed_deliveries` |
| 16 — Wrong worker id in log / silent config drop | Log prints the registering worker; doc comment states first-registrant-wins for configs | (log-only; covered by build) |
| 19 — Broken doctest/README (4-arg `Orchestrator::new`) | Both call sites pass all five args incl. `BroadcastRealtimeBus` — doctest compiles and runs again | doctest suite (`cargo test --doc`) |
| 20 — Stale JoinPolicy comment | Comment now matches implemented FailFast cancellation | — |
| 21 — Test utils locked behind cfg(test) | `TestClock`, `test_client`, `TestEngine` exported under new `testing` cargo feature (`#[cfg(any(test, feature = "testing"))]`) | feature-gate compile check |

**Deliberately left open:** 12 (per-attempt timeout semantics — needs a product decision), 13 (status/cursor filters — implement with the Postgres adapter), 14/15/17 (eviction, poll fairness, poisoning — architectural follow-ups), 18 (metadata cosmetics), 22 (authn/SSRF hardening — deployment concern).
