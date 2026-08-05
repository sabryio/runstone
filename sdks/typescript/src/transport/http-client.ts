import { WorkflowClientError, type ApiErrorBody } from "../domain/errors.js";
import type {
  EventHandle,
  Paginated,
  RunHandle,
  RunId,
  RunQuery,
  RunSnapshot,
  RunStatus,
  StepRecord,
  WorkflowClient,
} from "../domain/types.js";
import { isTerminal } from "../domain/types.js";
import type { EventDefinition, WorkflowDefinition } from "../domain/workflow.js";
import type { PublishResponse } from "./wire.js";
import * as API from "./endpoints.js";

// DIP: HttpWorkflowClient implements WorkflowClient interface
// Future WebSocketClient or GrpcClient would implement the same interface (LSP)
class HttpWorkflowClient implements WorkflowClient {
  constructor(private readonly baseUrl: string) { }

  get url(): string {
    return this.baseUrl;
  }

  private async request<T>(path: string, init?: RequestInit): Promise<T> {
    const res = await fetch(`${this.baseUrl}${path}`, {
      ...init,
      headers: { "content-type": "application/json", ...(init?.headers ?? {}) },
    });
    if (!res.ok) {
      let body: ApiErrorBody;
      try {
        const parsed = await res.json();
        body =
          parsed != null && typeof parsed === "object"
            ? (parsed as ApiErrorBody)
            : { error: "unknown", message: res.statusText || `HTTP ${res.status}` };
      } catch {
        body = { error: "unknown", message: res.statusText || `HTTP ${res.status}` };
      }
      throw new WorkflowClientError(res.status, body);
    }
    if (res.status === 204) return undefined as T;
    return (await res.json()) as T;
  }

  async trigger<In, Out>(
    def: WorkflowDefinition<In, Out>,
    input: In,
    opts?: { idempotencyKey?: string },
  ): Promise<RunHandle<Out>> {
    def.input.parse(input);
    const body = {
      input,
      idempotency_key: opts?.idempotencyKey ?? null,
    };
    const { run_id } = await this.request<{ run_id: RunId }>(API.TRIGGER(def.name), {
      method: "POST",
      body: JSON.stringify(body),
    });
    return this.makeHandle<Out>(run_id);
  }

  async schedule<In, Out>(
    def: WorkflowDefinition<In, Out>,
    input: In,
    at: Date,
  ): Promise<RunHandle<Out>> {
    def.input.parse(input);
    if (at.getTime() <= Date.now()) {
      throw new WorkflowClientError(400, {
        error: "invalid_schedule_time",
        message: "scheduled time must be in the future",
      });
    }
    const { run_id } = await this.request<{ run_id: RunId }>(API.SCHEDULE(def.name), {
      method: "POST",
      body: JSON.stringify({ input, at: at.toISOString() }),
    });
    return this.makeHandle<Out>(run_id);
  }

  async publish<T>(event: EventDefinition<T>, payload: T): Promise<EventHandle> {
    event.schema.parse(payload);
    const { event_id } = await this.request<PublishResponse>(API.PUBLISH(event.name), {
      method: "POST",
      body: JSON.stringify({ payload }),
    });
    return this.makeEventHandle(event_id);
  }

  async run<Out = unknown>(id: RunId): Promise<RunHandle<Out>> {
    return this.makeHandle<Out>(id);
  }

  runs(): RunQuery {
    const params = new URLSearchParams();
    const query: RunQuery = {
      workflow: (name: string) => {
        params.set("workflow", name);
        return query;
      },
      limit: (n: number) => {
        params.set("limit", String(n));
        return query;
      },
      list: () => this.request<Paginated<RunSnapshot>>(`${API.RUNS()}?${params.toString()}`),
    };
    return query;
  }

  async cancel(id: RunId): Promise<void> {
    await this.request<void>(API.RUN_CANCEL(id), { method: "POST" });
  }

  async retry(id: RunId): Promise<void> {
    await this.request<void>(API.RUN_RETRY(id), { method: "POST" });
  }

  async history(id: RunId): Promise<StepRecord[]> {
    return this.request<StepRecord[]>(API.RUN_HISTORY(id));
  }

  async health(): Promise<{ status: string; workflows: string[] }> {
    return this.request(API.HEALTH());
  }

  private makeEventHandle(eventId: RunId): EventHandle {
    return {
      id: eventId,
      runs: async <Out = unknown>(opts?: { timeoutMs?: number; pollIntervalMs?: number }) => {
        const timeoutMs = opts?.timeoutMs ?? 10_000;
        const pollIntervalMs = opts?.pollIntervalMs ?? 200;
        const deadline = Date.now() + timeoutMs;
        while (Date.now() < deadline) {
          const page = await this.request<Paginated<RunSnapshot>>(
            `${API.RUNS()}?event_id=${encodeURIComponent(eventId)}`,
          );
          if (page.items.length > 0) {
            return page.items.map((r) => this.makeHandle<Out>(r.id));
          }
          await new Promise((r) => setTimeout(r, pollIntervalMs));
        }
        throw new WorkflowClientError(408, {
          error: "timeout",
          message: `no runs found for event ${eventId} within ${timeoutMs}ms`,
        });
      },
    };
  }

  private makeHandle<Out>(id: RunId): RunHandle<Out> {
    const getSnapshot = () => this.request<RunSnapshot>(API.RUN(id));
    return {
      id,
      status: async () => (await getSnapshot()).status,
      wait: async (opts) => {
        const timeoutMs = opts?.timeoutMs ?? 30_000;
        const pollIntervalMs = opts?.pollIntervalMs ?? 200;
        const deadline = Date.now() + timeoutMs;

        while (Date.now() < deadline) {
          const snapshot = await getSnapshot();
          if (isTerminal(snapshot.status)) {
            if (snapshot.status.state === "completed") return snapshot.status.output as Out;
            if (snapshot.status.state === "failed") {
              throw new WorkflowClientError(500, {
                error: "run_failed",
                message: snapshot.status.error,
              });
            }
            throw new WorkflowClientError(409, {
              error: "cancelled",
              message: `run ${id} was cancelled`,
            });
          }
          await new Promise((r) => setTimeout(r, pollIntervalMs));
        }
        throw new WorkflowClientError(408, {
          error: "timeout",
          message: `run ${id} did not complete in time`,
        });
      },
    };
  }
}

export function createWorkflowClient(opts: { url: string }): WorkflowClient {
  return new HttpWorkflowClient(opts.url.replace(/\/$/, ""));
}
