import { WorkflowClientError } from "./errors.js";
import type { WorkflowDefinition, EventDefinition } from "./workflow.js";
import type { ApiErrorBody, Paginated, PublishResponse, RunId, RunSnapshot, RunStatus, StepRecord } from "./wire.js";
import { isTerminal } from "./wire.js";

export interface RunHandle<Out> {
  readonly id: RunId;
  status(): Promise<RunStatus>;
  wait(opts?: { timeoutMs?: number; pollIntervalMs?: number }): Promise<Out>;
}

// ISP: EventHandle is separate from RunHandle — callers that publish events
// and want to track spawned runs get this; callers that only trigger directly
// never see it.
export interface EventHandle {
  /** The event ID returned by POST /publish/:event. */
  readonly id: RunId;
  /**
   * Polls GET /runs?event_id=... until at least one run exists, then returns
   * a RunHandle for each run the event spawned (fan-out: one per subscriber).
   * Pass the expected output type as a type argument: event.runs<MyOutput>()
   */
  runs<Out = unknown>(opts?: { timeoutMs?: number; pollIntervalMs?: number }): Promise<RunHandle<Out>[]>;
}

export interface RunQuery {
  workflow(name: string): RunQuery;
  limit(n: number): RunQuery;
  list(): Promise<Paginated<RunSnapshot>>;
}

export interface WorkflowClient {
  readonly url: string;

  trigger<In, Out>(
    def: WorkflowDefinition<In, Out>,
    input: In,
    opts?: { idempotencyKey?: string },
  ): Promise<RunHandle<Out>>;

  // ISP: schedule() is separate from trigger() — callers that never schedule
  // don't need to know about Date semantics or the /schedule endpoint.
  schedule<In, Out>(
    def: WorkflowDefinition<In, Out>,
    input: In,
    at: Date,
  ): Promise<RunHandle<Out>>;

  publish<T>(event: EventDefinition<T>, payload: T): Promise<EventHandle>;

  run<Out = unknown>(id: RunId): Promise<RunHandle<Out>>;
  runs(): RunQuery;
  cancel(id: RunId): Promise<void>;
  retry(id: RunId): Promise<void>;
  history(id: RunId): Promise<StepRecord[]>;
  health(): Promise<{ status: string; workflows: string[] }>;
}

/**
 * DIP: createWorkflowClient returns the WorkflowClient interface, never this
 * concrete class — a future WebSocket or gRPC transport is a drop-in
 * substitute (LSP) with zero change at call sites.
 */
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
        body = parsed != null && typeof parsed === "object"
          ? parsed as ApiErrorBody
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
    def.input.parse(input); // fail fast, client-side, before a network round trip
    const body = {
      input,
      idempotency_key: opts?.idempotencyKey ?? null,
    };
    const { run_id } = await this.request<{ run_id: RunId }>(`/trigger/${def.name}`, {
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
      throw new WorkflowClientError(400, { error: "invalid_schedule_time", message: "scheduled time must be in the future" });
    }
    const { run_id } = await this.request<{ run_id: RunId }>(`/schedule/${def.name}`, {
      method: "POST",
      body: JSON.stringify({ input, at: at.toISOString() }),
    });
    return this.makeHandle<Out>(run_id);
  }

  async publish<T>(event: EventDefinition<T>, payload: T): Promise<EventHandle> {
    event.schema.parse(payload);
    const { event_id } = await this.request<PublishResponse>(`/publish/${event.name}`, {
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
      list: () => this.request<Paginated<RunSnapshot>>(`/runs?${params.toString()}`),
    };
    return query;
  }

  async cancel(id: RunId): Promise<void> {
    await this.request<void>(`/runs/${id}/cancel`, { method: "POST" });
  }

  async retry(id: RunId): Promise<void> {
    await this.request<void>(`/runs/${id}/retry`, { method: "POST" });
  }

  async history(id: RunId): Promise<StepRecord[]> {
    return this.request<StepRecord[]>(`/runs/${id}/history`);
  }

  async health(): Promise<{ status: string; workflows: string[] }> {
    return this.request(`/health`);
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
            `/runs?event_id=${encodeURIComponent(eventId)}`,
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
    const getSnapshot = () => this.request<RunSnapshot>(`/runs/${id}`);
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
              throw new WorkflowClientError(500, { error: "run_failed", message: snapshot.status.error });
            }
            throw new WorkflowClientError(409, { error: "cancelled", message: `run ${id} was cancelled` });
          }
          await new Promise((r) => setTimeout(r, pollIntervalMs));
        }
        throw new WorkflowClientError(408, { error: "timeout", message: `run ${id} did not complete in time` });
      },
    };
  }
}

export function createWorkflowClient(opts: { url: string }): WorkflowClient {
  return new HttpWorkflowClient(opts.url.replace(/\/$/, ""));
}
