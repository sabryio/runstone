import { z } from "zod";
import { defineEvent } from "./workflow.js";

/**
 * System lifecycle event emitted automatically by the engine whenever a
 * workflow run exhausts all retry attempts and transitions to Failed.
 *
 * Subscribe any workflow to this event using `on: workflowRunFailed` to build
 * failure handlers, alerting pipelines, dead-letter processors, or audit trails
 * — no Rust code changes required.
 *
 * Mirrors Inngest's `inngest/function.failed` pattern:
 *
 * ```typescript
 * // Inngest
 * inngest.createFunction(
 *   { triggers: { event: "inngest/function.failed" } },
 *   async ({ event }) => { ... }
 * );
 *
 * // This engine
 * const myHandler = defineWorkflow({
 *   name: "handle_failures",
 *   on: workflowRunFailed,
 *   input: workflowRunFailed.schema,
 *   output: z.object({ sent: z.boolean() }),
 *   handler: async (ctx, event) => {
 *     await ctx.step("notify", async () => {
 *       // event.error.message, event.workflow_id, event.run_id, event.input
 *     });
 *     return { sent: true };
 *   },
 * });
 * ```
 *
 * Recursion guard: the engine will NOT re-emit this event if the failing
 * workflow is itself subscribed to `workflow/run.failed`, preventing loops.
 */
export const workflowRunFailed = defineEvent(
  "workflow/run.failed",
  z.object({
    error: z.object({
      /** Human-readable error message from the failed run. */
      message: z.string(),
      /** Always `"WorkflowError"` for engine-level failures. */
      name: z.string(),
    }),
    /** Name of the workflow that failed (e.g. `"process_csv"`). */
    workflow_id: z.string(),
    /** UUID of the specific run that failed. */
    run_id: z.string(),
    /** Original input passed to the failed run. */
    input: z.unknown(),
  }),
);
