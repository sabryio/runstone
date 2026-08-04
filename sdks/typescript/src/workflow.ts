import type { ZodType } from "zod";

export interface WorkflowDefinition<In, Out> {
  readonly __brand: "workflow";
  readonly name: string;
  readonly input: ZodType<In>;
  readonly output: ZodType<Out>;
  readonly handler: (ctx: Context, input: In) => Promise<Out>;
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
 * SRP: this function only builds and validates the definition object. It does
 * not register the workflow with a running engine and does not execute it —
 * that split keeps `defineWorkflow` usable identically from client code that
 * only ever triggers/waits, and from a future TS worker that actually runs it.
 */
export function defineWorkflow<In, Out>(config: {
  name: string;
  input: ZodType<In>;
  output: ZodType<Out>;
  handler: (ctx: Context, input: In) => Promise<Out>;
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
  waitForEvent<T>(event: EventDefinition<T>, opts?: { timeoutMs?: number }): Promise<T>;
  log(message: string): void;
}
