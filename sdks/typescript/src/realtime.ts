import type { ZodType } from "zod";

// SRP: Channel definition follows the same __brand pattern as WorkflowDefinition and EventDefinition
export interface ChannelDefinition<Topics extends Record<string, unknown>> {
  readonly __brand: "channel";
  readonly name: string;
  readonly topics: { [K in keyof Topics]: { schema: ZodType<Topics[K]> } };
}

/**
 * Defines a realtime channel with typed topics.
 * Channels enable workflows to stream updates (progress, logs, status) to subscribers.
 * 
 * @example
 * ```typescript
 * const taskProgress = defineChannel({
 *   name: "task-progress",
 *   topics: {
 *     started: { schema: z.object({ taskId: z.string() }) },
 *     progress: { schema: z.object({ percent: z.number() }) },
 *     completed: { schema: z.object({ result: z.any() }) },
 *   },
 * });
 * ```
 */
export function defineChannel<Topics extends Record<string, unknown>>(config: {
  name: string;
  topics: { [K in keyof Topics]: { schema: ZodType<Topics[K]> } };
}): ChannelDefinition<Topics> {
  return { __brand: "channel", ...config };
}

// Internal: Raw wire format from SSE (untyped)
interface RawChannelMessage {
  channel: string;
  topic: string;
  run_id: string | null;
  data: unknown;
  timestamp: string;
}

// Public: Type-safe discriminated union based on channel topics
export type ChannelMessage<Topics extends Record<string, unknown>> = {
  [K in keyof Topics]: {
    channel: string;
    topic: K & string;  // Discriminator must be a literal type
    run_id: string | null;
    data: Topics[K];
    timestamp: string;
  };
}[keyof Topics];

export interface SubscribeOptions<Topics extends Record<string, unknown>> {
  client: { url: string };  // Accept any object with a url property (duck typing)
  channel: ChannelDefinition<Topics>;
  topics: (keyof Topics)[];
  filter?: {
    runId?: string;
  };
}

/**
 * Subscribes to realtime channel updates via Server-Sent Events.
 * Returns an async iterable that yields type-safe messages based on the channel definition.
 * 
 * The returned stream automatically cleans up when iteration stops (break, return, or error).
 * 
 * @example
 * ```typescript
 * const client = createWorkflowClient({ url: "http://localhost:8080" });
 * 
 * const stream = await subscribe({
 *   client,
 *   channel: taskProgress,
 *   topics: ["started", "progress", "completed"],
 *   filter: { runId: "run-123" },
 * });
 * 
 * for await (const message of stream) {
 *   // TypeScript knows the shape based on message.topic
 *   if (message.topic === "progress") {
 *     console.log(message.data.percent); // ✅ Type-safe!
 *   }
 *   if (message.topic === "completed") {
 *     break; // ✅ Stream auto-closes, process can exit
 *   }
 * }
 * ```
 */
export async function subscribe<Topics extends Record<string, unknown>>(
  options: SubscribeOptions<Topics>,
): Promise<AsyncIterable<ChannelMessage<Topics>>> {
  const { client, channel, topics, filter } = options;

  const params = new URLSearchParams();
  params.set("topics", topics.map(String).join(","));
  if (filter?.runId) {
    params.set("run_id", filter.runId);
  }

  const subscribeUrl = `${client.url}/channels/${channel.name}/subscribe?${params}`;

  // AbortController allows canceling the fetch when consumer stops reading
  const abortController = new AbortController();

  const response = await fetch(subscribeUrl, {
    headers: { Accept: "text/event-stream" },
    signal: abortController.signal,
  });

  if (!response.ok) {
    throw new Error(`Failed to subscribe to channel: ${response.statusText}`);
  }

  if (!response.body) {
    throw new Error("Response body is null");
  }

  return createMessageStream(response.body, abortController) as AsyncIterable<ChannelMessage<Topics>>;
}

async function* createMessageStream(
  body: ReadableStream<Uint8Array>,
  abortController: AbortController,
): AsyncIterable<RawChannelMessage> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;

      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split("\n");
      buffer = lines.pop() || "";

      for (const line of lines) {
        if (line.startsWith("data: ")) {
          const data = line.slice(6);
          if (data.trim()) {
            try {
              const message = JSON.parse(data) as RawChannelMessage;
              yield message;
            } catch (e) {
              console.warn("Failed to parse SSE message:", e);
            }
          }
        }
      }
    }
  } finally {
    // Clean up: release the reader and abort the fetch connection
    reader.releaseLock();
    abortController.abort();
  }
}
