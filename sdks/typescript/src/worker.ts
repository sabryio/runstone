import type { WorkflowDefinition, Context as WorkflowContext } from "./workflow.js";

interface LeaseResponse {
  run_id: string;
  input: unknown;
}

/**
 * SRP: this file only does lease -> execute -> complete. It knows nothing
 * about triggering or querying runs — that's WorkflowClient's job.
 *
 * Known gap (documented, not hidden): the Context passed to `handler` here
 * does NOT checkpoint through the server's StateStore the way Rust's
 * ctx.step does — step() just runs the function inline. A worker restart
 * mid-run re-executes from the top, it does not resume from a cached step.
 * Wiring TS step() to POST /runs/:id (step-checkpoint endpoints don't exist
 * yet) is the next increment for full parity with the Rust side.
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
  /** Called on unexpected poll/complete failures (network errors, etc). */
  onError?: (err: unknown) => void;
}

export interface Worker {
  start(): void;
  stop(): Promise<void>;
}

/**
 * Runs one long-poll loop per registered workflow. Each loop:
 *   GET /internal/lease/:workflow  -> {run_id, input} | 204
 *   run the matching handler
 *   POST /internal/complete/:run_id  {output} | {error}
 *
 * stop() aborts each loop's in-flight fetch via AbortController rather than
 * flipping a flag and waiting — the server's long-poll can hold a connection
 * open for up to 25s, and without an explicit abort, stop() would block for
 * however much of that window remains. Aborting makes shutdown near-instant
 * regardless of where in the poll cycle each loop happens to be.
 */
export function createWorker(opts: WorkerOptions): Worker {
  const baseUrl = opts.url.replace(/\/$/, "");
  let running = false;
  const controllers = new Set<AbortController>();
  const loops: Promise<void>[] = [];

  async function pollOnce(def: WorkflowDefinition<any, any>): Promise<boolean> {
    const controller = new AbortController();
    controllers.add(controller);
    let res: Response;
    try {
      res = await fetch(`${baseUrl}/internal/lease/${def.name}`, { signal: controller.signal });
    } finally {
      controllers.delete(controller);
    }
    if (res.status === 204) return false;
    if (!res.ok) throw new Error(`lease poll failed: ${res.status} ${await res.text()}`);

    const lease = (await res.json()) as LeaseResponse;
    const ctx = makeInlineContext();

    try {
      const input = def.input.parse(lease.input);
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
        body: JSON.stringify({ err: { error: err instanceof Error ? err.message : String(err) } }),
      });
    }
    return true;
  }

  async function loopFor(def: WorkflowDefinition<any, any>): Promise<void> {
    while (running) {
      try {
        await pollOnce(def);
      } catch (err) {
        if (err instanceof DOMException && err.name === "AbortError") return; // stop() called mid-poll — not an error
        opts.onError?.(err);
        await new Promise((r) => setTimeout(r, 1000)); // back off before retrying the poll
      }
    }
  }

  return {
    start() {
      running = true;
      for (const def of opts.workflows) {
        loops.push(loopFor(def));
      }
    },
    async stop() {
      running = false;
      for (const controller of controllers) controller.abort();
      await Promise.all(loops);
    },
  };
}
