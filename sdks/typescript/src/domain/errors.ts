// Domain errors — thrown by client operations, not transport-specific
export interface ApiErrorBody {
  error: string;
  message: string;
}

// SRP: carries structured error kind from server, enabling consumers to branch on .kind not message text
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

// Mirrors WorkflowError::Fatal — non-retryable workflow execution failure
export class NonRetryableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "NonRetryableError";
  }
}
