#!/usr/bin/env bun

/**
 * Realtime Progress Tracking Example
 *
 * Demonstrates streaming live updates from a long-running workflow via
 * Server-Sent Events (SSE). Workflow publishes progress updates to a channel,
 * and the client subscribes to receive them in real-time.
 *
 * Pattern (same as Inngest Realtime):
 * ```
 * // In workflow:
 * await ctx.realtime.publish("progress-10", "task-progress", "progress", {
 *   percent: 10, step: 1, total: 10
 * });
 *
 * // In client:
 * const stream = await subscribe({ client, channel, topics: ["progress"] });
 * for await (const msg of stream) {
 *   console.log(msg.data.percent); // Type-safe!
 * }
 * ```
 *
 * Run:
 *   cargo run -p runstone-http                         # terminal 1 (Rust engine)
 *   bun examples/realtime-progress/index.ts worker   # terminal 2 (TypeScript worker)
 *   bun examples/realtime-progress/index.ts client   # terminal 3 (trigger & subscribe)
 */

import { createWorker, createWorkflowClient, subscribe, defineChannel } from "../../src/index.js";
import { processTask } from "./process-task.workflow.js";
import { z } from "zod";

const ENGINE_URL = "http://localhost:8080";

// Define the channel with typed topics
const taskProgressChannel = defineChannel({
  name: "task-progress",
  topics: {
    started: { schema: z.object({ taskId: z.string(), timestamp: z.number() }) },
    progress: {
      schema: z.object({
        taskId: z.string(),
        percent: z.number(),
        step: z.number(),
        total: z.number(),
      }),
    },
    completed: {
      schema: z.object({
        taskId: z.string(),
        result: z.string(),
        timestamp: z.number(),
      }),
    },
  },
});

async function main() {
  const mode = process.argv[2];

  if (mode === "worker") {
    // Start the worker
    console.log("🔧 Starting worker...");
    const worker = createWorker({
      url: ENGINE_URL,
      workflows: [processTask],
    });

    await worker.start();
    console.log("✅ Worker started, waiting for tasks...\n");

    // Keep worker running
    await new Promise(() => { });
  } else if (mode === "client") {
    // Trigger a workflow and subscribe to its realtime updates
    console.log("🚀 Triggering workflow...\n");

    const client = createWorkflowClient({ url: ENGINE_URL });
    const handle = await client.trigger(processTask, {
      taskId: "task-123",
      steps: 10,
    });

    console.log(`✅ Workflow triggered: ${handle.id}\n`);
    console.log("📡 Subscribing to realtime updates...\n");

    // Subscribe to realtime channel for this specific run
    const stream = await subscribe({
      client,
      channel: taskProgressChannel,
      topics: ["started", "progress", "completed"],
      filter: { runId: handle.id },
    });

    // Listen for updates
    for await (const message of stream) {
      const timestamp = new Date(message.timestamp).toLocaleTimeString();

      // TypeScript now knows the exact shape based on message.topic!
      if (message.topic === "started") {
        // message.data is { taskId: string; timestamp: number }
        console.log(`[${timestamp}] 🎬 Task started: ${message.data.taskId}`);
      } else if (message.topic === "progress") {
        // message.data is { taskId: string; percent: number; step: number; total: number }
        const { percent, step, total } = message.data;
        const bar = "█".repeat(Math.floor(percent / 5)) + "░".repeat(20 - Math.floor(percent / 5));
        console.log(`[${timestamp}] ⏳ Progress: [${bar}] ${percent}% (${step}/${total})`);
      } else if (message.topic === "completed") {
        // message.data is { taskId: string; result: string; timestamp: number }
        console.log(`[${timestamp}] ✅ Task completed: ${message.data.result}\n`);
        break; // Stop listening after completion
      }
    }

    // Wait for final result
    const result = await handle.wait();
    console.log("📦 Final result:", result);
  } else {
    console.log("Usage:");
    console.log("  bun examples/realtime-progress/index.ts worker  # Start worker");
    console.log("  bun examples/realtime-progress/index.ts client  # Trigger task and watch progress");
    process.exit(1);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
