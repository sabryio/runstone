import { defineWorkflow } from "../../src/index.js";
import { workflowRunFailed } from "../../src/events.js";
import { z } from "zod";

// ── Mock Datadog client ────────────────────────────────────────────────────
//
// Replace with the real client:
//
//   import { client, v1 } from "@datadog/datadog-api-client";
//   const configuration = client.createConfiguration();
//   const apiInstance = new v1.EventsApi(configuration);
//
// Then in the step:
//   const data = await apiInstance.createEvent({ body: { ... } });

interface DatadogCreateEventRequest {
  title: string;
  alert_type: "error" | "warning" | "info" | "success";
  text: string;
  tags: string[];
}

interface DatadogCreateEventResponse {
  status: string;
  event: { id: number; title: string };
}

async function createDatadogEvent(
  body: DatadogCreateEventRequest,
): Promise<DatadogCreateEventResponse> {
  // Replace with: return await apiInstance.createEvent({ body });
  console.log(`[datadog] createEvent — ${body.title}`);
  return {
    status: "ok",
    event: { id: Date.now(), title: body.title },
  };
}

// ── Workflow ───────────────────────────────────────────────────────────────

/**
 * Send Failures to Datadog
 *
 * Mirrors the Inngest pattern exactly:
 *
 * ```typescript
 * // Inngest
 * inngest.createFunction(
 *   {
 *     name: "Send failures to Datadog",
 *     id:   "send-failed-function-events-to-datadog",
 *     triggers: { event: "inngest/function.failed" },
 *   },
 *   async ({ event, step }) => {
 *     await step.run("send-event-to-datadog", async () => {
 *       const data = await apiInstance.createEvent({ body: {
 *         title:      "Inngest Function Failed",
 *         alert_type: "error",
 *         text:       `The ${event.data.function_id} function failed...`,
 *         tags:       [`inngest_function_id:${event.data.function_id}`],
 *       }});
 *       return { message: "Event sent successfully", data };
 *     });
 *   }
 * );
 *
 * // This engine — field-for-field equivalent
 * const sendFailuresToDatadog = defineWorkflow({
 *   on: workflowRunFailed,           // ← "inngest/function.failed"
 *   handler: async (ctx, event) => {
 *     await ctx.step("send-event-to-datadog", async () => { ... });
 *   },
 * });
 * ```
 *
 * Mapping:
 *   event.data.function_id  →  event.workflow_id
 *   event.data.run_id       →  event.run_id
 *   event.data.error        →  event.error
 *
 * Recursion guard: the engine will NOT re-emit `workflow/run.failed` when
 * this workflow itself fails — no infinite loops by design.
 */
export const sendFailuresToDatadog = defineWorkflow({
  name: "send_failures_to_datadog",
  on: workflowRunFailed,
  input: workflowRunFailed.schema,
  output: z.object({
    message: z.string(),
    data: z.object({
      status: z.string(),
      event: z.object({ id: z.number(), title: z.string() }),
    }),
  }),
  handler: async (ctx, event) => {
    // Identical to Inngest's step.run() — checkpointed and retried independently.
    const data = await ctx.step("send-event-to-datadog", async () => {
      ctx.log(`sending failure for '${event.workflow_id}' to Datadog`);

      // Build the Datadog event body using information about the failed workflow.
      // Mirrors the Inngest example field-for-field:
      //   event.data.function_id → event.workflow_id
      //   event.data.error       → event.error
      const result = await createDatadogEvent({
        title: "Workflow Run Failed",
        alert_type: "error",
        text: `The ${event.workflow_id} workflow failed with the error: ${event.error.message}`,
        tags: [
          `workflow_id:${event.workflow_id}`,
          `run_id:${event.run_id}`,
        ],
      });

      // Return value is checkpointed — visible in run history and step trace,
      // just like returning data from an Inngest step.
      return result;
    });

    return { message: "Event sent successfully", data };
  },
});
