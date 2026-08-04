import type { ZodType } from "zod";

export interface WorkflowDefinition<In, Out> {
  readonly __brand: "workflow";
  readonly name: string;
  readonly input: ZodType<In>;
  readonly output: ZodType<Out>;
  /** Present when this definition is used as a worker. Absent for client-only use. */
  readonly handler?: (ctx: Context, input: In) => Promise<Out>;
  /**
   * Declares that this workflow is triggered automatically whenever the given
   * event is published. The event payload is passed directly as the workflow
   * input — shapes must be compatible.
   *
   * When a worker starts, it sends this binding to the engine via
   * POST /internal/workers so the subscription is registered dynamically
   * without any Rust code changes.
   */
  readonly on?: EventDefinition<In>;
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

/**
 * ISP: the same durability primitives as Rust's Context — step, sleep,
 * waitForEvent, call — nothing about transport or persistence leaks through here.
 * Implemented inside the TS worker runtime; declared here so `handler` signatures
 * type-check correctly.
 */
export interface Context {
  step<T>(name: string, fn: () => Promise<T>): Promise<T>;
  sleep(name: string, ms: number): Promise<void>;
  /** Pauses execution until an absolute timestamp. If the date is already past, resolves immediately. */
  sleepUntil(name: string, at: Date): Promise<void>;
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
  /**
   * Invokes another workflow synchronously and waits for its result.
   * The called workflow executes as a separate run with its own run_id.
   * This call is checkpointed — on retry, returns the cached result without
   * re-executing the callee (idempotent).
   *
   * @param workflow - Workflow definition or name string
   * @param input - Input data for the workflow (must match its input schema)
   * @param opts - Optional timeout in milliseconds (defaults to remaining workflow timeout)
   * @returns The workflow's output
   *
   * @example
   * ```typescript
   * // With workflow definition (type-safe, inferred types)
   * const result = await ctx.call(chatCompletion, { messages: [...] });
   *
   * // With workflow name (manual types)
   * const result = await ctx.call<In, Out>("chat_completion", { messages: [...] });
   * ```
   */
  call<In, Out>(
    workflow: WorkflowDefinition<In, Out> | string,
    input: In,
    opts?: { timeoutMs?: number },
  ): Promise<Out>;
  /**
   * Executes a durable outbound HTTP request via the engine (Rust/reqwest).
   * The worker is NOT involved in the network call — Rust's async I/O handles
   * the connection while the worker thread is free.
   *
   * The response is checkpointed as a step result. On retry, the cached
   * response is returned without re-executing the request — identical to
   * Inngest's `step.fetch`.
   *
   * `.text()` and `.json()` are synchronous because the body is already fully
   * downloaded by the time the worker receives the response.
   *
   * @example
   * ```typescript
   * // Single fetch (mirrors Inngest's step.fetch example)
   * const response = await ctx.fetch(
   *   "fetch-file",
   *   "https://example-files.online-convert.com/document/txt/example.txt",
   * );
   * const text = response.text();
   *
   * // Parallel fetches with Promise.all
   * const responses = await Promise.all(
   *   files.map((file) =>
   *     ctx.fetch(`fetch-${file.id}`, `https://api.example.com/files/${file.id}`)
   *   )
   * );
   * ```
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
    /** Returns the response body as text (synchronous — already downloaded). */
    text(): string;
    /** Parses the response body as JSON (synchronous — already downloaded). */
    json<T = unknown>(): T;
  }>;
  log(message: string): void;

  /**
   * Realtime streaming API — publish updates to channels that clients can subscribe to.
   * All publishes are checkpointed as steps (idempotent on retry).
   */
  realtime: {
    /**
     * Publishes a message to a channel topic. Checkpointed as a step — safe on retry.
     * 
     * @example
     * ```typescript
     * const taskProgress = defineChannel({
     *   name: "task-progress",
     *   topics: {
     *     started: { schema: z.object({ taskId: z.string() }) },
     *   },
     * });
     * 
     * await ctx.realtime.publish("notify-start", "task-progress", "started", {
     *   taskId: input.taskId,
     * });
     * ```
     */
    publish<T>(
      stepName: string,
      channel: string,
      topic: string,
      message: T,
    ): Promise<void>;
  };
}
