import { test } from "node:test";
import assert from "node:assert/strict";
import type { WorkflowDefinition } from "../domain/workflow.js";
import { createWorker } from "./worker.js";

// ── fetch double ────────────────────────────────────────────────────────────

interface Call {
  method: string;
  url: string;
}

function installFetch(
  handler: (call: Call, init: RequestInit | undefined) => Promise<Response>,
): { calls: Call[]; restore: () => void } {
  const original = globalThis.fetch;
  const calls: Call[] = [];
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url =
      typeof input === "string"
        ? input
        : input instanceof URL
          ? input.toString()
          : input.url;
    const method = (init?.method ?? "GET").toUpperCase();
    calls.push({ method, url });
    return handler({ method, url }, init);
  }) as typeof fetch;
  return {
    calls,
    restore: () => {
      globalThis.fetch = original;
    },
  };
}

function json(body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status: 200,
    headers: { "content-type": "application/json" },
  });
}

function noContent(): Response {
  return new Response(null, { status: 204 });
}

/** A hanging lease poll that rejects with AbortError when stop() aborts it. */
function hangingLease(init: RequestInit | undefined): Promise<Response> {
  return new Promise<Response>((_resolve, reject) => {
    init?.signal?.addEventListener("abort", () => {
      reject(new DOMException("Aborted", "AbortError"));
    });
  });
}

/** Minimal workflow definition — zod schemas are irrelevant to the lifecycle. */
function workflow(name: string): WorkflowDefinition<any, any> {
  return {
    name,
    input: { parse: (v: unknown) => v },
    output: { parse: (v: unknown) => v },
    handler: async () => ({}),
  } as unknown as WorkflowDefinition<any, any>;
}

function leaseCalls(calls: Call[]): Call[] {
  return calls.filter((c) => c.url.includes("/internal/lease/"));
}

// ── tests ───────────────────────────────────────────────────────────────────

test("stop() during start() does not resurrect the worker", async () => {
  let releaseRegistration!: () => void;
  const gate = new Promise<void>((resolve) => {
    releaseRegistration = resolve;
  });
  const { calls, restore } = installFetch(async ({ method, url }) => {
    if (method === "POST" && url.endsWith("/internal/workers")) {
      await gate;
      return json({ registered: ["wf"] });
    }
    if (method === "DELETE" && url.includes("/internal/workers/")) return noContent();
    throw new Error(`unexpected ${method} ${url}`);
  });

  try {
    const worker = createWorker({ url: "http://engine", workflows: [workflow("wf")] });
    const start = worker.start();
    // Registration is still in flight — this used to be overwritten by
    // `running = true` when the POST finally resolved.
    const stop = worker.stop();

    releaseRegistration();
    await start;
    await stop;

    assert.equal(
      leaseCalls(calls).length,
      0,
      "a stopped worker must not start polling for leases",
    );
    assert.equal(
      calls.filter((c) => c.method === "DELETE").length,
      1,
      "the registration that landed during stop must still be unregistered",
    );
  } finally {
    restore();
  }
});

test("start() while starting is rejected instead of spawning duplicate loops", async () => {
  let releaseRegistration!: () => void;
  const gate = new Promise<void>((resolve) => {
    releaseRegistration = resolve;
  });
  const { calls, restore } = installFetch(async ({ method, url }) => {
    if (method === "POST" && url.endsWith("/internal/workers")) {
      await gate;
      return json({ registered: ["wf"] });
    }
    if (method === "DELETE" && url.includes("/internal/workers/")) return noContent();
    throw new Error(`unexpected ${method} ${url}`);
  });

  try {
    const worker = createWorker({ url: "http://engine", workflows: [workflow("wf")] });
    const first = worker.start();
    await assert.rejects(() => worker.start(), /already running/);

    const stop = worker.stop();
    releaseRegistration();
    await first;
    await stop;

    assert.equal(leaseCalls(calls).length, 0);
  } finally {
    restore();
  }
});

test("stop() before start() sends no requests", async () => {
  const { calls, restore } = installFetch(async ({ method, url }) => {
    throw new Error(`unexpected ${method} ${url}`);
  });

  try {
    const worker = createWorker({ url: "http://engine", workflows: [workflow("wf")] });
    await worker.stop();
    assert.deepEqual(calls, []);
  } finally {
    restore();
  }
});

test("a stopped worker can be started again", async () => {
  const { calls, restore } = installFetch(async ({ method, url }, init) => {
    if (method === "POST" && url.endsWith("/internal/workers")) {
      return json({ registered: ["wf"] });
    }
    if (method === "DELETE" && url.includes("/internal/workers/")) return noContent();
    if (method === "GET" && url.includes("/internal/lease/")) return hangingLease(init);
    throw new Error(`unexpected ${method} ${url}`);
  });

  try {
    const worker = createWorker({ url: "http://engine", workflows: [workflow("wf")] });
    await worker.start();
    await worker.stop();
    await worker.start();
    await worker.stop();

    assert.equal(calls.filter((c) => c.method === "POST").length, 2);
    assert.equal(calls.filter((c) => c.method === "DELETE").length, 2);
  } finally {
    restore();
  }
});
