import type { Context } from "../domain/context.js";
import type { EventDefinition, WorkflowDefinition } from "../domain/workflow.js";
import type { RunId } from "../domain/types.js";
import type { FetchRequest, FetchResponse, WaitEventResponse } from "../transport/wire.js";
import * as API from "../transport/endpoints.js";
import { fetchStepCache, writeStepResult } from "./step-cache.js";

async function pollForCompletion(
  baseUrl: string,
  runId: string,
  timeoutMs: number = 300_000,
): Promise<unknown> {
  const deadline = Date.now() + timeoutMs;
  const pollInterval = 500;

  while (Date.now() < deadline) {
    const res = await fetch(`${baseUrl}${API.RUN(runId)}`);
    if (!res.ok) {
      throw new Error(`Failed to poll run ${runId}: ${res.status} ${await res.text()}`);
    }

    const snapshot = (await res.json()) as {
      status: { state: string; output?: unknown; error?: string };
    };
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

    await new Promise((r) => setTimeout(r, pollInterval));
  }

  throw new Error(`Workflow call timed out after ${timeoutMs}ms waiting for run ${runId}`);
}

function makeFetchHandle(r: FetchResponse) {
  return {
    status: r.status,
    ok: r.ok,
    headers: r.headers,
    text: () => r.body,
    json: <T = unknown>() => JSON.parse(r.body) as T,
  };
}

// SRP: concrete Context implementation with step caching
export function createContext(
  baseUrl: string,
  runId: RunId,
  stepCache: Map<string, unknown>,
): Context {
  const context: Context = {
    async step<T>(name: string, fn: () => Promise<T>): Promise<T> {
      if (stepCache.has(name)) {
        return stepCache.get(name) as T;
      }

      const output = await fn();
      await writeStepResult(baseUrl, runId, name, output);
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
      const url =
        `${baseUrl}${API.INTERNAL_EVENTS(event.name)}` +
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
      const workflowName = typeof workflow === "string" ? workflow : workflow.name;

      return await context.step<Out>(`__call:${workflowName}`, async () => {
        context.log(`calling workflow '${workflowName}'`);

        const triggerRes = await fetch(`${baseUrl}${API.TRIGGER(workflowName)}`, {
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

        const timeoutMs = opts?.timeoutMs ?? 300_000;
        const output = await pollForCompletion(baseUrl, calleeRunId, timeoutMs);

        context.log(`workflow '${workflowName}' completed (run: ${calleeRunId})`);
        return output as Out;
      });
    },

    log(message: string): void {
      console.log(`[workflow] ${message}`);
    },

    async fetch(name, url, init) {
      if (stepCache.has(name)) {
        const cached = stepCache.get(name) as FetchResponse;
        return makeFetchHandle(cached);
      }

      const reqBody: FetchRequest = {
        name,
        url,
        method: init?.method,
        headers: init?.headers,
        body: init?.body,
        timeout_ms: init?.timeoutMs,
      };
      const res = await fetch(`${baseUrl}${API.INTERNAL_FETCH(runId)}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(reqBody),
      });
      if (!res.ok) {
        throw new Error(`ctx.fetch failed for '${name}': ${res.status} ${await res.text()}`);
      }
      const response = (await res.json()) as FetchResponse;

      stepCache.set(name, response);
      return makeFetchHandle(response);
    },

    realtime: {
      async publish<T>(stepName: string, channel: string, topic: string, message: T): Promise<void> {
        await context.step(stepName, async () => {
          const res = await fetch(`${baseUrl}${API.INTERNAL_REALTIME_PUBLISH()}`, {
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

export { fetchStepCache };
