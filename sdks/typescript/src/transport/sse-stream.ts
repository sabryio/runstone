import type { ChannelDefinition, ChannelMessage } from "../domain/channel.js";
import * as API from "./endpoints.js";

// Internal wire format from SSE (untyped)
interface RawChannelMessage {
  channel: string;
  topic: string;
  run_id: string | null;
  data: unknown;
  timestamp: string;
}

export interface SubscribeOptions<Topics extends Record<string, unknown>> {
  client: { url: string };
  channel: ChannelDefinition<Topics>;
  topics: (keyof Topics)[];
  filter?: {
    runId?: string;
  };
}

/**
 * Subscribes to realtime channel updates via Server-Sent Events.
 * Returns async iterable that yields type-safe messages.
 * Stream automatically cleans up when iteration stops (break, return, error).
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

  const subscribeUrl = `${client.url}${API.CHANNEL_SUBSCRIBE(channel.name)}?${params}`;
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

  return createMessageStream(response.body, abortController) as AsyncIterable<
    ChannelMessage<Topics>
  >;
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
    reader.releaseLock();
    abortController.abort();
  }
}
