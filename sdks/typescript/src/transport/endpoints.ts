/**
 * Centralized HTTP endpoint definitions for workflow engine API.
 * Maps 1:1 with Rust server routes in crates/runstone-http/src/server.rs
 */

// Workflow Execution
export const TRIGGER = (workflow: string) => `/trigger/${workflow}` as const;
export const SCHEDULE = (workflow: string) => `/schedule/${workflow}` as const;
export const PUBLISH = (event: string) => `/publish/${event}` as const;

// Run Management
export const RUNS = () => `/runs` as const;
export const RUN = (id: string) => `/runs/${id}` as const;
export const RUN_HISTORY = (id: string) => `/runs/${id}/history` as const;
export const RUN_STEPS = (id: string) => `/runs/${id}/steps` as const;
export const RUN_CANCEL = (id: string) => `/runs/${id}/cancel` as const;
export const RUN_RETRY = (id: string) => `/runs/${id}/retry` as const;

// Monitoring
export const HEALTH = () => `/health` as const;
export const METRICS = () => `/metrics` as const;

// Realtime
export const CHANNEL_SUBSCRIBE = (channel: string) => `/channels/${channel}/subscribe` as const;

// Internal (Worker Communication)
export const INTERNAL_WORKERS = () => `/internal/workers` as const;
export const INTERNAL_WORKER = (workerId: string) => `/internal/workers/${workerId}` as const;
export const INTERNAL_LEASE = (workflow: string) => `/internal/lease/${workflow}` as const;
export const INTERNAL_COMPLETE = (runId: string) => `/internal/complete/${runId}` as const;
export const INTERNAL_EVENTS = (eventName: string) => `/internal/events/${eventName}` as const;
export const INTERNAL_REALTIME_PUBLISH = () => `/internal/realtime/publish` as const;
export const INTERNAL_FETCH = (runId: string) => `/internal/fetch/${runId}` as const;

// Admin Operations
export const ADMIN_PAUSE = (workflow: string) => `/admin/pause/${workflow}` as const;
export const ADMIN_RESUME = (workflow: string) => `/admin/resume/${workflow}` as const;
export const ADMIN_DRAIN = () => `/admin/drain` as const;
export const ADMIN_DEAD_LETTERS = (workflow: string) => `/admin/dead-letters/${workflow}` as const;
export const ADMIN_DEAD_LETTER_REQUEUE = (id: string) => `/admin/dead-letters/${id}/requeue` as const;

/**
 * Route comparison with Rust server (crates/runstone-http/src/server.rs):
 * 
 * Workflow Execution:
 * ✓ POST   /trigger/:workflow              → TRIGGER(workflow)
 * ✓ POST   /schedule/:workflow             → SCHEDULE(workflow)
 * ✓ POST   /publish/*event                 → PUBLISH(event)
 * 
 * Run Management:
 * ✓ GET    /runs                           → RUNS()
 * ✓ GET    /runs/:id                       → RUN(id)
 * ✓ GET    /runs/:id/history               → RUN_HISTORY(id)
 * ✓ POST   /runs/:id/steps                 → RUN_STEPS(id)
 * ✓ POST   /runs/:id/cancel                → RUN_CANCEL(id)
 * ✓ POST   /runs/:id/retry                 → RUN_RETRY(id)
 * 
 * Monitoring:
 * ✓ GET    /health                         → HEALTH()
 * ✓ GET    /metrics                        → METRICS()
 * 
 * Realtime:
 * ✓ GET    /channels/:channel/subscribe    → CHANNEL_SUBSCRIBE(channel)
 * 
 * Internal (Worker Communication):
 * ✓ POST   /internal/workers               → INTERNAL_WORKERS()
 * ✓ DELETE /internal/workers/:worker_id    → INTERNAL_WORKER(workerId)
 * ✓ GET    /internal/lease/:workflow       → INTERNAL_LEASE(workflow)
 * ✓ POST   /internal/complete/:run_id      → INTERNAL_COMPLETE(runId)
 * ✓ GET    /internal/events/*event_name    → INTERNAL_EVENTS(eventName)
 * ✓ POST   /internal/realtime/publish      → INTERNAL_REALTIME_PUBLISH()
 * ✓ POST   /internal/fetch/:run_id         → INTERNAL_FETCH(runId)
 * 
 * Admin Operations:
 * ✓ POST   /admin/pause/:workflow          → ADMIN_PAUSE(workflow)
 * ✓ POST   /admin/resume/:workflow         → ADMIN_RESUME(workflow)
 * ✓ POST   /admin/drain                    → ADMIN_DRAIN()
 * ✓ GET    /admin/dead-letters/:workflow   → ADMIN_DEAD_LETTERS(workflow)
 * ✓ POST   /admin/dead-letters/:id/requeue → ADMIN_DEAD_LETTER_REQUEUE(id)
 * 
 * All 24 routes mapped ✓
 */
