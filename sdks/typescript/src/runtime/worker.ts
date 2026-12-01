import type { WorkflowDefinition } from "../domain/workflow.js";
import type { SubscriptionEntry } from "../transport/wire.js";
import * as API from "../transport/endpoints.js";
import { createContext, fetchStepCache } from "./context-impl.js";

interface LeaseResponse {
  run_id: string;
  input: unknown;
}

export interface WorkerOptions {
  url: string;
  workflows: WorkflowDefinition<any, any>[];
  workerId?: string;
  onError?: (err: unknown) => void;
}

export interface Worker {
  start(): Promise<void>;
  stop(): Promise<void>;
}

/**
 * The worker's lifecycle, stated explicitly.
 *
 * ```text
 * idle ──► starting ──► running ──► stopping ──► stopped
 *            │                          ▲            │
 *            └──────── stopping ◄───────┘            │
 *                                                    └──► starting (restart)
 * ```
 *
 * The state exists to close two races the old boolean could not express:
 * `stop()` during `start()`'s registration request (which used to flip
 * `running = true` after the stop and resurrect the worker), and a second
 * `start()` (which used to spawn a duplicate poll loop per workflow).
 */
type WorkerState = "idle" | "starting" | "running" | "stopping" | "stopped";

/**
 * Creates a worker that registers workflows, polls for runs, executes them,
 * and posts results back. Uses AbortController for instant shutdown.
 */
export function createWorker(opts: WorkerOptions): Worker {
  const baseUrl = opts.url.replace(/\/$/, "");
  const workerId = opts.workerId ?? crypto.randomUUID();
  let state: WorkerState = "idle";
  /** In-flight registration, awaited by stop() so DELETE cannot overtake POST. */
  let registration: Promise<void> | null = null;
  const controllers = new Set<AbortController>();
  let loops: Promise<void>[] = [];

  async function register(): Promise<void> {
    const executableWorkflows = opts.workflows.filter((w) => w.handler != null);
    if (executableWorkflows.length === 0) {
      throw new Error("createWorker requires at least one workflow with a handler");
    }

    const subscriptions: SubscriptionEntry[] = executableWorkflows
      .filter((w) => w.on != null)
      .map((w) => ({ event: w.on!.name, workflow: w.name }));

    const res = await fetch(`${baseUrl}${API.INTERNAL_WORKERS()}`, {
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
    const subSummary =
      subscriptions.length > 0
        ? ` (subscriptions: ${subscriptions.map((s) => `${s.event} → ${s.workflow}`).join(", ")})`
        : "";
    console.log(`[worker] registered workflows: ${registered.join(", ")}${subSummary}`);
  }

  async function unregister(): Promise<void> {
    try {
      await fetch(`${baseUrl}${API.INTERNAL_WORKER(workerId)}`, { method: "DELETE" });
    } catch {
      // Best-effort
    }
  }

  async function pollOnce(def: WorkflowDefinition<any, any>): Promise<boolean> {
    const controller = new AbortController();
    controllers.add(controller);
    let res: Response;
    try {
      res = await fetch(`${baseUrl}${API.INTERNAL_LEASE(def.name)}`, {
        signal: controller.signal,
      });
    } finally {
      controllers.delete(controller);
    }
    if (res.status === 204) return false;
    if (!res.ok) throw new Error(`lease poll failed: ${res.status} ${await res.text()}`);

    const lease = (await res.json()) as LeaseResponse;
    const runId = lease.run_id;

    const stepCache = await fetchStepCache(baseUrl, runId);
    const ctx = createContext(baseUrl, runId, stepCache);

    try {
      const input = def.input.parse(lease.input);
      if (!def.handler) throw new Error(`workflow '${def.name}' has no handler`);
      const output = await def.handler(ctx, input);
      def.output.parse(output);

      // A rejected completion leaves the run Running forever, so surface it
      // instead of dropping the response on the floor; the catch below then
      // reports the failure to the engine as well.
      const done = await fetch(`${baseUrl}${API.INTERNAL_COMPLETE(runId)}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ok: { output } }),
      });
      if (!done.ok) {
        throw new Error(
          `completing run ${runId} failed: ${done.status} ${await done.text()}`,
        );
      }
    } catch (err) {
      await fetch(`${baseUrl}${API.INTERNAL_COMPLETE(runId)}`, {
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
    while (state === "running") {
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
      if (state === "starting" || state === "running") {
        throw new Error("worker.start() called while the worker is already running");
      }
      if (state === "stopping") {
        throw new Error("worker.start() called while the worker is stopping; await stop() first");
      }

      state = "starting";
      registration = register();
      try {
        await registration;
      } catch (err) {
        if (state === "starting") state = "idle";
        throw err;
      } finally {
        registration = null;
      }

      // stop() landed while registration was in flight: it owns the cleanup
      // (and the unregister), so do not resurrect the worker here.
      if (state !== "starting") return;

      state = "running";
      loops = opts.workflows.map((def) => loopFor(def));
    },

    async stop() {
      if (state === "idle" || state === "stopped" || state === "stopping") return;

      state = "stopping";
      for (const controller of controllers) controller.abort();
      await Promise.all(loops);
      loops = [];
      // Wait for a registration that is still in flight: sending DELETE first
      // would let the late POST leave a ghost worker registered on the server.
      await registration?.catch(() => {});
      await unregister();
      state = "stopped";
    },
  };
}
