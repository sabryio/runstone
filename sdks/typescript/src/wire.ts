// Mirrors domain::{RunId, RunStatus, RunSnapshot, StepRecord} exactly as
// serialized by api-http/src/routes.rs — this file is the wire contract.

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
  /** Present only on event-triggered runs. */
  event_id?: RunId;
  created_at: string;
  updated_at: string;
}

// serde's default Result<T, String> wire shape: { Ok: T } | { Err: string }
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

export interface ApiErrorBody {
  error: string;
  message: string;
}

/** Body sent to POST /runs/:id/steps to checkpoint a step result. */
export interface StepWriteRequest {
  name: string;
  result: { ok: unknown } | { err: string };
}

/** Response from POST /publish/:event */
export interface PublishResponse {
  event_id: RunId;
}

/** Request body for POST /internal/fetch/:run_id */
export interface FetchRequest {
  name: string;
  url: string;
  method?: string | undefined;
  headers?: Record<string, string> | undefined;
  body?: string | undefined;
  timeout_ms?: number | undefined;
}

/** Response from POST /internal/fetch/:run_id — body already downloaded by Rust */
export interface FetchResponse {
  status: number;
  ok: boolean;
  headers: Record<string, string>;
  body: string;
}

/** Single event → workflow binding sent during worker registration. */
export interface SubscriptionEntry {
  event: string;
  workflow: string;
}

/** Response from GET /internal/events/:name */
export interface WaitEventResponse {
  payload: unknown;
}

export function isTerminal(status: RunStatus): boolean {
  return status.state === "completed" || status.state === "failed" || status.state === "cancelled";
}
