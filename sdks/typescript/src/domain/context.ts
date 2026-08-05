import type { EventDefinition, WorkflowDefinition } from "./workflow.js";

// ISP: Context interface provides durability primitives — step, sleep, waitForEvent, call
// Implemented by runtime layer; declared here so workflow handlers type-check correctly
export interface Context {
  step<T>(name: string, fn: () => Promise<T>): Promise<T>;
  sleep(name: string, ms: number): Promise<void>;
  sleepUntil(name: string, at: Date): Promise<void>;

  /**
   * Suspends until an event matching `event.name` and `correlationId` arrives.
   * Events published BEFORE waitForEvent is called are NOT replayed — ordering matters.
   */
  waitForEvent<T>(
    event: EventDefinition<T>,
    opts?: { correlationId?: string; timeoutMs?: number },
  ): Promise<T>;

  /**
   * Invokes another workflow synchronously and waits for its result.
   * Checkpointed — on retry, returns cached result without re-executing callee (idempotent).
   */
  call<In, Out>(
    workflow: WorkflowDefinition<In, Out> | string,
    input: In,
    opts?: { timeoutMs?: number },
  ): Promise<Out>;

  /**
   * Durable outbound HTTP request via engine (Rust/reqwest).
   * Response checkpointed — on retry, returns cached response without re-executing request.
   */
  fetch(
    name: string,
    url: string,
    init?: {
      method?: string;
      headers?: Record<string, string>;
      body?: string;
      timeoutMs?: number;
    },
  ): Promise<{
    status: number;
    ok: boolean;
    headers: Record<string, string>;
    text(): string;
    json<T = unknown>(): T;
  }>;

  log(message: string): void;

  realtime: {
    publish<T>(stepName: string, channel: string, topic: string, message: T): Promise<void>;
  };
}
