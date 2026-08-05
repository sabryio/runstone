import { z } from "zod";
import { defineEvent } from "./workflow.js";

/**
 * System lifecycle event emitted by the engine when a workflow run
 * exhausts all retry attempts and transitions to Failed.
 *
 * Subscribe workflows using `on: workflowRunFailed` to build failure handlers,
 * alerting pipelines, or dead-letter processors — no Rust code changes required.
 */
export const workflowRunFailed = defineEvent(
  "workflow/run.failed",
  z.object({
    error: z.object({
      message: z.string(),
      name: z.string(),
    }),
    workflow_id: z.string(),
    run_id: z.string(),
    input: z.unknown(),
  }),
);
