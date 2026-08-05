import { EventDefinition, WorkflowDefinition } from "./workflow";

// Core domain types — wire contract between client and server
export type RunId = string; // UUID string, matches Rust's RunId Display/FromStr

export type RunStatus =
  | { state: "pending" }
  | { state: "running" }
  | { state: "completed"; output: unknown }
  | { state: "failed"; error: string }
  | { state: "cancelled" };

export interface RunSnapshot {
  id: RunId;
  workflow: string;
  status: RunStatus;
  input: unknown;
  event_id?: RunId;
  created_at: string;
  updated_at: string;
}

export type StepOutcome<T = unknown> = { Ok: T } | { Err: string };

export interface StepRecord {
  run_id: RunId;
  name: string;
  attempt: number;
  result: StepOutcome;
  recorded_at: string;
}

export interface Paginated<T> {
  items: T[];
  next_cursor: string | null;
}

export function isTerminal(status: RunStatus): boolean {
  return status.state === "completed" || status.state === "failed" || status.state === "cancelled";
}

// Client interface types (abstraction from transport implementation)
export interface RunHandle<Out> {
  readonly id: RunId;
  status(): Promise<RunStatus>;
  wait(opts?: { timeoutMs?: number; pollIntervalMs?: number }): Promise<Out>;
}

// ISP: EventHandle separate from RunHandle — event publishers get this, direct triggers don't
export interface EventHandle {
  readonly id: RunId;
  runs<Out = unknown>(opts?: { timeoutMs?: number; pollIntervalMs?: number }): Promise<RunHandle<Out>[]>;
}

export interface RunQuery {
  workflow(name: string): RunQuery;
  limit(n: number): RunQuery;
  list(): Promise<Paginated<RunSnapshot>>;
}

// DIP: WorkflowClient is the abstraction — HttpWorkflowClient, WebSocketClient, etc. implement this
export interface WorkflowClient {
  readonly url: string;

  trigger<In, Out>(
    def: WorkflowDefinition<In, Out>,
    input: In,
    opts?: { idempotencyKey?: string },
  ): Promise<RunHandle<Out>>;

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
