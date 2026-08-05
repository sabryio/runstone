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
 * Creates a worker that registers workflows, polls for runs, executes them,
 * and posts results back. Uses AbortController for instant shutdown.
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

      await fetch(`${baseUrl}${API.INTERNAL_COMPLETE(runId)}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ok: { output } }),
      });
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
