import type { ZodType } from "zod";

export interface WorkflowDefinition<In, Out> {
  readonly __brand: "workflow";
  readonly name: string;
  readonly input: ZodType<In>;
  readonly output: ZodType<Out>;
  /** Present when this definition is used as a worker. Absent for client-only use. */
  readonly handler?: (ctx: Context, input: In) => Promise<Out>;
  readonly timeoutMs?: number;
  readonly retry?: RetryPolicy;
  readonly concurrencyLimit?: number;
  readonly version?: number;
}

export interface RetryPolicy {
  maxAttempts: number;
  backoff:
  | { kind: "fixed"; ms: number }
  | { kind: "exponential"; baseMs: number; maxMs: number };
}

export interface EventDefinition<T> {
  readonly __brand: "event";
  readonly name: string;
  readonly schema: ZodType<T>;
}

/**
 * SRP: builds and validates a workflow definition object. Used in two ways:
 *
 * 1. Worker: provide a `handler` — the worker will execute it when the engine
 *    leases a run. The worker auto-registers the workflow on connect.
 *
 * 2. Client-only: omit `handler` — used purely for typed trigger() calls.
 *    No stub, no throwing placeholder needed.
 */
export function defineWorkflow<In, Out>(config: {
  name: string;
  input: ZodType<In>;
  output: ZodType<Out>;
  handler?: (ctx: Context, input: In) => Promise<Out>;
  timeoutMs?: number;
  retry?: RetryPolicy;
  concurrencyLimit?: number;
  version?: number;
}): WorkflowDefinition<In, Out> {
  return { __brand: "workflow", ...config };
}

export function defineEvent<T>(name: string, schema: ZodType<T>): EventDefinition<T> {
  return { __brand: "event", name, schema };
}

/**
 * ISP: the same three durability primitives as Rust's Context — step, sleep,
 * waitForEvent — nothing about transport or persistence leaks through here.
 * Implemented today only inside a TS worker runtime (not part of this SDK
 * package yet); declared here so `handler` signatures type-check now and a
 * worker package can implement this interface later without an API change.
 */
export interface Context {
  step<T>(name: string, fn: () => Promise<T>): Promise<T>;
  sleep(name: string, ms: number): Promise<void>;
  /**
   * Suspends until an event matching `event.name` and `correlationId` arrives,
   * or `timeoutMs` elapses (default 25s). The server filters the broadcast stream
   * by correlation ID — only the event intended for this waiter is delivered.
   *
   * IMPORTANT: the event must be published AFTER waitForEvent is called.
   * Events published before the call are not replayed — the call will time out.
   */
  waitForEvent<T>(
    event: EventDefinition<T>,
    opts?: { correlationId?: string; timeoutMs?: number },
  ): Promise<T>;
  log(message: string): void;
}
