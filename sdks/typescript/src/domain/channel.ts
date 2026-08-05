import type { ZodType } from "zod";

// SRP: channel definition with typed topics for realtime streaming
export interface ChannelDefinition<Topics extends Record<string, unknown>> {
  readonly __brand: "channel";
  readonly name: string;
  readonly topics: { [K in keyof Topics]: { schema: ZodType<Topics[K]> } };
}

export function defineChannel<Topics extends Record<string, unknown>>(config: {
  name: string;
  topics: { [K in keyof Topics]: { schema: ZodType<Topics[K]> } };
}): ChannelDefinition<Topics> {
  return { __brand: "channel", ...config };
}

// Type-safe discriminated union based on channel topics
export type ChannelMessage<Topics extends Record<string, unknown>> = {
  [K in keyof Topics]: {
    channel: string;
    topic: K & string;
    run_id: string | null;
    data: Topics[K];
    timestamp: string;
  };
}[keyof Topics];
