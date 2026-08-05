import type { RunId } from "../domain/types.js";

// Wire protocol types — HTTP request/response bodies matching server API

export interface StepWriteRequest {
  name: string;
  result: { ok: unknown } | { err: string };
}

export interface PublishResponse {
  event_id: RunId;
}

export interface FetchRequest {
  name: string;
  url: string;
  method?: string | undefined;
  headers?: Record<string, string> | undefined;
  body?: string | undefined;
  timeout_ms?: number | undefined;
}

export interface FetchResponse {
  status: number;
  ok: boolean;
  headers: Record<string, string>;
  body: string;
}

export interface SubscriptionEntry {
  event: string;
  workflow: string;
}

export interface WaitEventResponse {
  payload: unknown;
}
