import { defineWorkflow, defineEvent } from "../../src/index.js";
import { z } from "zod";

// ── Event ──────────────────────────────────────────────────────────────────

export const textFileRetrieveEvent = defineEvent(
  "textFile/retrieve",
  z.object({ url: z.string().url() }),
);

// ── Single-file workflow ───────────────────────────────────────────────────

/**
 * Retrieve Text File
 *
 * Mirrors the Inngest `step.fetch` example exactly:
 *
 * ```typescript
 * // Inngest
 * const retrieveTextFile = inngest.createFunction(
 *   { id: "retrieveTextFile", triggers: { event: "textFile/retrieve" } },
 *   async ({ step }) => {
 *     const response = await step.fetch(
 *       "https://example-files.online-convert.com/document/txt/example.txt"
 *     );
 *     await step.run("extract-text", async () => {
 *       const text = await response.text();
 *       return text.match(/example/g)?.length;
 *     });
 *   }
 * );
 *
 * // This engine — identical structure
 * handler: async (ctx, input) => {
 *   const response = await ctx.fetch("fetch-file", input.url);
 *   // response.text() is synchronous — body already downloaded by Rust/reqwest
 *   const count = await ctx.step("extract-text", async () => { ... });
 * }
 * ```
 *
 * Key difference from Inngest:
 *   Inngest → their infrastructure makes the HTTP call (JS-free)
 *   This engine → Rust/reqwest makes the HTTP call (worker thread freed)
 *
 * The worker sends `POST /internal/fetch/:run_id` — Rust executes the
 * outbound request, checkpoints the response, and returns it. On retry the
 * cached response is replayed without another network call.
 */
export type RetrieveTextOutput = {
  url: string;
  exampleOccurrences: number | null;
  fetchStatus: number;
};

export const retrieveTextFile = defineWorkflow({
  name: "retrieve_text_file",
  on: textFileRetrieveEvent,
  input: z.object({ url: z.string().url() }),
  output: z.object({
    url: z.string(),
    exampleOccurrences: z.number().nullable(),
    fetchStatus: z.number(),
  }),
  handler: async (ctx, input) => {
    // The fetching of the text file is offloaded to the Rust engine.
    // Worker thread is free during the HTTP call — identical to Inngest's step.fetch.
    const response = await ctx.fetch("fetch-file", input.url);

    // The workflow is resumed here with the downloaded response.
    // response.text() is synchronous — body was fully downloaded by reqwest.
    const exampleOccurrences = await ctx.step("extract-text", async () => {
      const text = response.text();
      const matches = text.match(/example/gi);
      ctx.log(`found ${matches?.length ?? 0} occurrences of "example"`);
      return matches?.length ?? null;
    });

    return {
      url: input.url,
      exampleOccurrences,
      fetchStatus: response.status,
    };
  },
});

// ── Parallel-file workflow ─────────────────────────────────────────────────

/**
 * Process Multiple Files in Parallel
 *
 * Mirrors the Inngest parallel `step.fetch` example:
 *
 * ```typescript
 * // Inngest
 * const responses = await Promise.all(
 *   event.data.files.map((file) => step.fetch(`https://api.example.com/files/${file.id}`))
 * );
 *
 * // This engine
 * const responses = await Promise.all(
 *   input.files.map((file) =>
 *     ctx.fetch(`fetch-${file.id}`, `https://httpbin.org/json`)
 *   )
 * );
 * ```
 *
 * All HTTP requests are dispatched to Rust concurrently. Each is checkpointed
 * independently — if the workflow retries after the second fetch, the first
 * cached response is replayed and only the remaining fetches re-execute.
 */
export const processFiles = defineWorkflow({
  name: "process_files",
  // At most 10 runs of this workflow execute simultaneously across all workers.
  concurrencyLimit: 10,
  input: z.object({
    files: z.array(z.object({
      id: z.string(),
      url: z.string().url(),
    })),
  }),
  output: z.object({
    results: z.array(z.object({
      id: z.string(),
      status: z.number(),
      ok: z.boolean(),
      bodyLength: z.number(),
    })),
  }),
  handler: async (ctx, input) => {
    // All requests are offloaded to Rust/reqwest and processed in parallel.
    // Each step is independently checkpointed — partial retry is safe.
    const responses = await Promise.all(
      input.files.map((file) =>
        ctx.fetch(`fetch-${file.id}`, file.url),
      ),
    );

    // Workflow resumes here with all responses downloaded.
    const results = await ctx.step("process-files", async () => {
      return responses.map((response, i) => {
        const file = input.files[i]!;
        ctx.log(`file ${file.id}: status=${response.status} body=${response.text().length}b`);
        return {
          id: file.id,
          status: response.status,
          ok: response.ok,
          bodyLength: response.text().length,
        };
      });
    });

    return { results };
  },
});
