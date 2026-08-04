import type { WorkflowDefinition, Context as WorkflowContext } from "./workflow.js";

interface LeaseResponse {
  run_id: string;
  input: unknown;
}

/**
 * SRP: this file only does register -> lease -> execute -> complete -> unregister.
 * It knows nothing about triggering or querying runs — that's WorkflowClient's job.
 *
 * On start(), the worker announces its workflow names to the server via
 * POST /internal/workers. The server dynamically registers them as remote
 * workflows — no Rust code changes or restarts needed to add new workflows.
 *
 * On stop(), the worker calls DELETE /internal/workers/:id so the server
 * can remove workflows that no other worker covers.
 *
 * Known gap (documented, not hidden): the Context passed to `handler` here
 * does NOT checkpoint through the server's StateStore the way Rust's
 * ctx.step does — step() runs the function inline. A worker restart mid-run
 * re-executes from the top rather than resuming from a cached step.
 */
function makeInlineContext(): WorkflowContext {
  return {
    async step<T>(_name: string, fn: () => Promise<T>): Promise<T> {
      return fn();
    },
    async sleep(_name: string, ms: number): Promise<void> {
      await new Promise((r) => setTimeout(r, ms));
    },
    async waitForEvent<T>(): Promise<T> {
      throw new Error("waitForEvent is not implemented in the TS worker runtime yet");
    },
    log(message: string): void {
      console.log(`[workflow] ${message}`);
    },
  };
}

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
 *   1. On start: POST /internal/workers  { worker_id, workflows: [...names] }
 *   2. Polls:    GET /internal/lease/:workflow  -> {run_id, input} | 204
 *   3. Executes: runs the matching handler
 *   4. Completes: POST /internal/complete/:run_id  {ok:{output}} | {err:{error}}
 *   5. On stop:  DELETE /internal/workers/:worker_id
 *
 * stop() aborts each loop's in-flight fetch via AbortController so shutdown
 * is near-instant rather than waiting out the 25s long-poll window.
 */
export function createWorker(opts: WorkerOptions): Worker {
  const baseUrl = opts.url.replace(/\/$/, "");
  const workerId = opts.workerId ?? crypto.randomUUID();
  let running = false;
  const controllers = new Set<AbortController>();
  const loops: Promise<void>[] = [];

  async function register(): Promise<void> {
    // Only register workflows that have a handler — client-only definitions
    // (no handler) are for triggering only and should not be registered as workers.
    const executableWorkflows = opts.workflows.filter((w) => w.handler != null);
    if (executableWorkflows.length === 0) {
      throw new Error("createWorker requires at least one workflow with a handler");
    }
    const res = await fetch(`${baseUrl}/internal/workers`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        worker_id: workerId,
        workflows: executableWorkflows.map((w) => w.name),
      }),
    });
    if (!res.ok) {
      throw new Error(`worker registration failed: ${res.status} ${await res.text()}`);
    }
    const { registered } = await res.json() as { registered: string[] };
    console.log(`[worker] registered workflows: ${registered.join(", ")}`);
  }

  async function unregister(): Promise<void> {
    try {
      await fetch(`${baseUrl}/internal/workers/${workerId}`, { method: "DELETE" });
    } catch {
      // Best-effort — server may already be down during shutdown.
    }
  }

  async function pollOnce(def: WorkflowDefinition<any, any>): Promise<boolean> {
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
    const ctx = makeInlineContext();

    try {
      const input = def.input.parse(lease.input);
      if (!def.handler) throw new Error(`workflow '${def.name}' has no handler`);
      const output = await def.handler(ctx, input);
      def.output.parse(output); // fail loudly if the handler violates its own contract
      await fetch(`${baseUrl}/internal/complete/${lease.run_id}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ok: { output } }),
      });
    } catch (err) {
      await fetch(`${baseUrl}/internal/complete/${lease.run_id}`, {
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
