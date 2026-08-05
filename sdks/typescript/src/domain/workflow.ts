import type { ZodType } from "zod";
import type { Context } from "./context.js";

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

// SRP: workflow definition — name, schemas, handler, config
export interface WorkflowDefinition<In, Out> {
  readonly __brand: "workflow";
  readonly name: string;
  readonly input: ZodType<In>;
  readonly output: ZodType<Out>;
  readonly handler?: (ctx: Context, input: In) => Promise<Out>;
  readonly on?: EventDefinition<In>;
  readonly timeoutMs?: number;
  readonly retry?: RetryPolicy;
  readonly concurrencyLimit?: number;
  readonly version?: number;
}

/**
 * Builds a workflow definition. Used in two ways:
 * 1. Worker: provide handler — worker executes it when engine leases a run
 * 2. Client-only: omit handler — used purely for typed trigger() calls
 */
export function defineWorkflow<In, Out>(config: {
  name: string;
  input: ZodType<In>;
  output: ZodType<Out>;
  handler?: (ctx: Context, input: In) => Promise<Out>;
  on?: EventDefinition<In>;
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
