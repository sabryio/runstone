import { defineWorkflow } from "../../src/index.js";
import { z } from "zod";

export const processTask = defineWorkflow({
  name: "process_task",
  input: z.object({
    taskId: z.string(),
    steps: z.number().default(10),
  }),
  output: z.object({
    success: z.boolean(),
    processed: z.number(),
  }),
  handler: async (ctx, input) => {
    // Publish start event
    await ctx.realtime.publish(
      "task-start",
      "task-progress",
      "started",
      {
        taskId: input.taskId,
        timestamp: Date.now(),
      },
    );

    let processed = 0;
    for (let i = 0; i <= input.steps; i++) {
      const percent = Math.round((i / input.steps) * 100);

      // Publish progress update
      await ctx.realtime.publish(
        `progress-${i}`,
        "task-progress",
        "progress",
        {
          taskId: input.taskId,
          percent,
          step: i,
          total: input.steps,
        },
      );

      // Simulate work
      await ctx.sleep(`work-${i}`, 1000);
      processed++;
    }

    // Publish completion event
    await ctx.realtime.publish(
      "task-complete",
      "task-progress",
      "completed",
      {
        taskId: input.taskId,
        result: `Processed ${processed} steps`,
        timestamp: Date.now(),
      },
    );

    return { success: true, processed };
  },
});
