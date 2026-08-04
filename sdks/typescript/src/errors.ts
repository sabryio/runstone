import type { ApiErrorBody } from "./wire.js";

/**
 * SRP: one error type, carrying the same structured "kind" the Rust side
 * exposes (not_found, unknown_workflow, invalid_input, concurrency_limit,
 * cancelled, internal) — callers branch on `.kind`, never on message text.
 */
export class WorkflowClientError extends Error {
  readonly kind: string;
  readonly status: number;

  constructor(status: number, body: ApiErrorBody) {
    super(body.message);
    this.name = "WorkflowClientError";
    this.kind = body.error;
    this.status = status;
  }

  isNotFound(): boolean {
    return this.kind === "not_found" || this.kind === "unknown_workflow";
  }
}

/** Thrown by ctx-side non-retryable failures — mirrors WorkflowError::Fatal. */
export class NonRetryableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "NonRetryableError";
  }
}
