import type { WorkflowDefinition, Context as WorkflowContext, EventDefinition } from "./workflow.js";
import type { FetchRequest, FetchResponse, StepRecord, StepWriteRequest, SubscriptionEntry, WaitEventResponse } from "./wire.js";

interface LeaseResponse {
  run_id: string;
  input: unknown;
}

// ── Step checkpointing context ─────────────────────────────────────────────
//
// Option C: pre-fetch on lease + write-through cache.
//
//   1. On lease: GET /runs/:id/history  →  populate local Map with Ok results
//   2. ctx.step(name, fn):
//        a. cache hit  →  return cached value immediately (replay, zero network)
//        b. cache miss →  execute fn()
//                      →  POST /runs/:id/steps  (persist to server)
//                      →  update local cache    (write-through)
//   3. Failure: NOT written — retry re-executes the failed step
//
// This gives Rust Context::step parity: crash-safe, idempotent, and efficient.

async function pollForCompletion(
  baseUrl: string,
  runId: string,
  timeoutMs: number = 300_000, // 5 minutes default
): Promise<unknown> {
  const deadline = Date.now() + timeoutMs;
  const pollInterval = 500; // Poll every 500ms

  while (Date.now() < deadline) {
    const res = await fetch(`${baseUrl}/runs/${runId}`);
    if (!res.ok) {
      throw new Error(`Failed to poll run ${runId}: ${res.status} ${await res.text()}`);
    }

    const snapshot = await res.json() as { status: { state: string; output?: unknown; error?: string } };
    const { status } = snapshot;

    if (status.state === "completed") {
      return status.output;
    }
    if (status.state === "failed") {
      throw new Error(`Workflow run ${runId} failed: ${status.error}`);
    }
    if (status.state === "cancelled") {
      throw new Error(`Workflow run ${runId} was cancelled`);
    }

    // Still running or pending — wait and poll again
    await new Promise((r) => setTimeout(r, pollInterval));
  }

  throw new Error(`Workflow call timed out after ${timeoutMs}ms waiting for run ${runId}`);
}

async function fetchStepCache(
  baseUrl: string,
  runId: string,
): Promise<Map<string, unknown>> {
  const res = await fetch(`${baseUrl}/runs/${runId}/history`);
  if (!res.ok) {
    // Non-fatal: if history fetch fails, start with empty cache.
    // Worst case: already-completed steps re-execute (same as before this feature).
    console.warn(`[worker] could not fetch step history for ${runId}: ${res.status}`);
    return new Map();
  }
  const records = (await res.json()) as StepRecord[];
  const cache = new Map<string, unknown>();
  for (const r of records) {
    // Only cache successful results — failed steps must re-execute on retry.
    if ("Ok" in r.result) {
      cache.set(r.name, r.result.Ok);
    }
  }
  return cache;
}

/** Wraps a cached FetchResponse with synchronous .text() and .json() accessors. */
function makeFetchHandle(r: FetchResponse) {
  return {
    status: r.status,
    ok: r.ok,
    headers: r.headers,
    text: () => r.body,
    json: <T = unknown>() => JSON.parse(r.body) as T,
  };
}

function makeContext(
  baseUrl: string,
  runId: string,
  stepCache: Map<string, unknown>,
): WorkflowContext {
  const context: WorkflowContext = {
    async step<T>(name: string, fn: () => Promise<T>): Promise<T> {
      // 1. Cache hit → replay without executing fn or touching the network.
      if (stepCache.has(name)) {
        return stepCache.get(name) as T;
      }

      // 2. Cache miss → execute.
      const output = await fn();

      // 3. Persist to server (write).
      // Coerce undefined → null: JSON.stringify silently drops keys with
      // undefined values, producing {} which serde cannot deserialize as
      // either the Ok or Err variant. void-returning steps must send null.
      const body: StepWriteRequest = { name, result: { ok: output ?? null } };
      const res = await fetch(`${baseUrl}/runs/${runId}/steps`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      if (!res.ok) {
        // Step ran but checkpoint failed. Log and continue — the step result
        // is still returned to the caller. On retry this step re-executes,
        // which is safe as long as steps are designed to be idempotent.
        console.warn(`[worker] step checkpoint failed for '${name}' on run ${runId}: ${res.status}`);
      }

      // 4. Write-through: update local cache so subsequent steps in this
      //    run see it without another network round-trip.
      stepCache.set(name, output);

      return output;
    },

    async sleep(_name: string, ms: number): Promise<void> {
      await new Promise((r) => setTimeout(r, ms));
    },

    async sleepUntil(_name: string, at: Date): Promise<void> {
      const ms = at.getTime() - Date.now();
      if (ms > 0) await new Promise((r) => setTimeout(r, ms));
    },

    async waitForEvent<T>(
      event: EventDefinition<T>,
      opts?: { correlationId?: string; timeoutMs?: number },
    ): Promise<T> {
      const correlationId = opts?.correlationId ?? runId;
      const timeoutMs = opts?.timeoutMs ?? 25_000;
      const url = `${baseUrl}/internal/events/${encodeURIComponent(event.name)}` +
        `?correlation_id=${encodeURIComponent(correlationId)}&timeout_ms=${timeoutMs}`;
      const res = await fetch(url);
      if (res.status === 204) {
        throw new Error(
          `waitForEvent timed out after ${timeoutMs}ms waiting for '${event.name}' ` +
          `(correlation_id: '${correlationId}')`,
        );
      }
      if (!res.ok) {
        throw new Error(`waitForEvent failed: ${res.status} ${await res.text()}`);
      }
      const body = (await res.json()) as WaitEventResponse;
      return event.schema.parse(body.payload) as T;
    },

    async call<In, Out>(
      workflow: WorkflowDefinition<In, Out> | string,
      input: In,
      opts?: { timeoutMs?: number },
    ): Promise<Out> {
      // Extract workflow name
      const workflowName = typeof workflow === "string" ? workflow : workflow.name;

      // Wrap in ctx.step() for automatic checkpointing — on retry, returns
      // cached result without re-triggering the callee (idempotent).
      return await context.step<Out>(`__call:${workflowName}`, async () => {
        context.log(`calling workflow '${workflowName}'`);

        // Trigger the workflow via HTTP
        const triggerRes = await fetch(`${baseUrl}/trigger/${workflowName}`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ input }),
        });

        if (!triggerRes.ok) {
          throw new Error(
            `Failed to trigger workflow '${workflowName}': ${triggerRes.status} ${await triggerRes.text()}`,
          );
        }

        const { run_id: calleeRunId } = (await triggerRes.json()) as { run_id: string };
        context.log(`workflow '${workflowName}' triggered (run: ${calleeRunId})`);

        // Poll for completion
        const timeoutMs = opts?.timeoutMs ?? 300_000; // 5 minutes default
        const output = await pollForCompletion(baseUrl, calleeRunId, timeoutMs);

        context.log(`workflow '${workflowName}' completed (run: ${calleeRunId})`);
        return output as Out;
      });
    },

    log(message: string): void {
      console.log(`[workflow] ${message}`);
    },

    async fetch(name, url, init) {
      // Cache hit → replay without any network round-trip.
      if (stepCache.has(name)) {
        const cached = stepCache.get(name) as FetchResponse;
        return makeFetchHandle(cached);
      }

      // Delegate outbound HTTP to Rust/reqwest — worker thread is free
      // during the entire network call.
      const reqBody: FetchRequest = {
        name,
        url,
        method: init?.method,
        headers: init?.headers,
        body: init?.body,
        timeout_ms: init?.timeoutMs,
      };
      const res = await fetch(`${baseUrl}/internal/fetch/${runId}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(reqBody),
      });
      if (!res.ok) {
        throw new Error(
          `ctx.fetch failed for '${name}': ${res.status} ${await res.text()}`,
        );
      }
      const response = (await res.json()) as FetchResponse;

      // Write-through cache — subsequent replay within this run is zero-network.
      stepCache.set(name, response);
      return makeFetchHandle(response);
    },

    realtime: {
      async publish<T>(stepName: string, channel: string, topic: string, message: T): Promise<void> {
        // Wrap in ctx.step() for checkpointing — safe on retry (idempotent).
        await context.step(stepName, async () => {
          // POST to engine to publish via RealtimeBus (server-side broadcast)
          const res = await fetch(`${baseUrl}/internal/realtime/publish`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
              channel,
              topic,
              run_id: runId,
              message,
            }),
          });

          if (!res.ok) {
            throw new Error(`realtime.publish failed: ${res.status} ${await res.text()}`);
          }

          return null;
        });
      },
    },
  };

  return context;
}

// ── Worker ─────────────────────────────────────────────────────────────────

export interface WorkerOptions {
  url: string;
  workflows: WorkflowDefinition<any, any>[];
  /**
   * Stable identifier for this worker process. Defaults to a random UUID.
   * Set this explicitly (e.g. hostname + PID) so the server can track which
   * workflows belong to which worker and unregister them correctly on disconnect.
   */
  workerId?: string;
  /** Called on unexpected poll/complete failures (network errors, etc). */
  onError?: (err: unknown) => void;
}

export interface Worker {
  /** Registers workflows with the server then starts polling for work. */
  start(): Promise<void>;
  /** Drains in-flight work, then unregisters workflows from the server. */
  stop(): Promise<void>;
}

/**
 * Creates a worker that:
 *   1. On start:   POST /internal/workers  { worker_id, workflows: [...names] }
 *   2. Poll:       GET  /internal/lease/:workflow  → {run_id, input} | 204
 *   3. Pre-fetch:  GET  /runs/:id/history  → populate step cache
 *   4. Execute:    run handler with checkpointing context
 *   5. Complete:   POST /internal/complete/:run_id  {ok:{output}} | {err:{error}}
 *   6. On stop:    DELETE /internal/workers/:worker_id
 *
 * stop() aborts each in-flight lease poll via AbortController so shutdown
 * is near-instant rather than waiting out the 25s long-poll window.
 */
export function createWorker(opts: WorkerOptions): Worker {
  const baseUrl = opts.url.replace(/\/$/, "");
  const workerId = opts.workerId ?? crypto.randomUUID();
  let running = false;
  const controllers = new Set<AbortController>();
  const loops: Promise<void>[] = [];

  async function register(): Promise<void> {
    const executableWorkflows = opts.workflows.filter((w) => w.handler != null);
    if (executableWorkflows.length === 0) {
      throw new Error("createWorker requires at least one workflow with a handler");
    }
    // Collect event → workflow bindings from workflows that declare `on`.
    const subscriptions: SubscriptionEntry[] = executableWorkflows
      .filter((w) => w.on != null)
      .map((w) => ({ event: w.on!.name, workflow: w.name }));

    const res = await fetch(`${baseUrl}/internal/workers`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        worker_id: workerId,
        workflows: executableWorkflows.map((w) => ({
          name: w.name,
          concurrency_limit: w.concurrencyLimit ?? null,
        })),
        subscriptions,
      }),
    });
    if (!res.ok) {
      throw new Error(`worker registration failed: ${res.status} ${await res.text()}`);
    }
    const { registered } = (await res.json()) as { registered: string[] };
    const subSummary = subscriptions.length > 0
      ? ` (subscriptions: ${subscriptions.map((s) => `${s.event} → ${s.workflow}`).join(", ")})`
      : "";
    console.log(`[worker] registered workflows: ${registered.join(", ")}${subSummary}`);
  }

  async function unregister(): Promise<void> {
    try {
      await fetch(`${baseUrl}/internal/workers/${workerId}`, { method: "DELETE" });
    } catch {
      // Best-effort — server may already be down during shutdown.
    }
  }

  async function pollOnce(def: WorkflowDefinition<any, any>): Promise<boolean> {
    // ── Lease ────────────────────────────────────────────────────────────
    const controller = new AbortController();
    controllers.add(controller);
    let res: Response;
    try {
      res = await fetch(`${baseUrl}/internal/lease/${def.name}`, {
        signal: controller.signal,
      });
    } finally {
      controllers.delete(controller);
    }
    if (res.status === 204) return false;
    if (!res.ok) throw new Error(`lease poll failed: ${res.status} ${await res.text()}`);

    const lease = (await res.json()) as LeaseResponse;
    const runId = lease.run_id;

    // ── Pre-fetch step history (Option C) ────────────────────────────────
    const stepCache = await fetchStepCache(baseUrl, runId);
    const ctx = makeContext(baseUrl, runId, stepCache);

    // ── Execute ──────────────────────────────────────────────────────────
    try {
      const input = def.input.parse(lease.input);
      if (!def.handler) throw new Error(`workflow '${def.name}' has no handler`);
      const output = await def.handler(ctx, input);
      def.output.parse(output); // fail loudly if handler violates its own contract

      await fetch(`${baseUrl}/internal/complete/${runId}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ok: { output } }),
      });
    } catch (err) {
      await fetch(`${baseUrl}/internal/complete/${runId}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          err: { error: err instanceof Error ? err.message : String(err) },
        }),
      });
    }
    return true;
  }

  async function loopFor(def: WorkflowDefinition<any, any>): Promise<void> {
    while (running) {
      try {
        await pollOnce(def);
      } catch (err) {
        if (err instanceof DOMException && err.name === "AbortError") return;
        opts.onError?.(err);
        await new Promise((r) => setTimeout(r, 1000));
      }
    }
  }

  return {
    async start() {
      await register();
      running = true;
      for (const def of opts.workflows) {
        loops.push(loopFor(def));
      }
    },
    async stop() {
      running = false;
      for (const controller of controllers) controller.abort();
      await Promise.all(loops);
      await unregister();
    },
  };
}
