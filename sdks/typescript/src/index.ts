// Public API composition — re-exports from layered structure
// ISP: flat facade preserving backward compatibility

// Domain exports
export { defineWorkflow, defineEvent } from "./domain/workflow.js";
export type {
    WorkflowDefinition,
    EventDefinition,
    RetryPolicy,
} from "./domain/workflow.js";
export type { Context } from "./domain/context.js";
export { WorkflowClientError, NonRetryableError } from "./domain/errors.js";
export type {
    RunId,
    RunStatus,
    RunSnapshot,
    StepRecord,
    Paginated,
    WorkflowClient,
    RunHandle,
    EventHandle,
    RunQuery,
} from "./domain/types.js";
export { isTerminal } from "./domain/types.js";
export { workflowRunFailed } from "./domain/events.js";
export { defineChannel } from "./domain/channel.js";
export type { ChannelDefinition, ChannelMessage } from "./domain/channel.js";

// Transport exports
export { createWorkflowClient } from "./transport/http-client.js";
export { subscribe } from "./transport/sse-stream.js";
export type { SubscribeOptions } from "./transport/sse-stream.js";

// Runtime exports
export { createWorker } from "./runtime/worker.js";
export type { Worker, WorkerOptions } from "./runtime/worker.js";
