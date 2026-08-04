import { defineWorkflow, defineEvent } from "../../src/index.js";
import { z } from "zod";

// ── Mock CSV processor (replace with real parsing logic) ──────────────────

interface CsvRow {
  id: string;
  name: string;
  email: string;
}

async function downloadFile(url: string): Promise<CsvRow[]> {
  // Simulates downloading and parsing a CSV from S3 / object storage
  const rowCount = Math.floor(Math.random() * 50) + 50; // 50–99 rows
  return Array.from({ length: rowCount }, (_, i) => ({
    id: `row_${i}`,
    name: `User ${i}`,
    email: `user${i}@example.com`,
  }));
}

async function validateRows(rows: CsvRow[]): Promise<{ valid: CsvRow[]; invalid: CsvRow[] }> {
  // Simulates row-level validation (duplicate email check, required fields, etc.)
  const invalid = rows.filter((_, i) => i % 31 === 0); // ~3% failure rate
  const valid = rows.filter((_, i) => i % 31 !== 0);
  return { valid, invalid };
}

async function importRows(rows: CsvRow[]): Promise<number> {
  // Simulates a bulk database insert
  return rows.length;
}

async function notifyUser(userId: string, processed: number, failed: number): Promise<void> {
  // Simulates sending a completion email / webhook / push notification
}

// ── Event definition ───────────────────────────────────────────────────────

/**
 * Published by your application when a user uploads a CSV file.
 * Subscribe process_csv to this event in main.rs:
 *
 *   registry.subscribe("imports/csv.uploaded", "process_csv", |payload| payload);
 */
export const csvUploadedEvent = defineEvent(
  "imports/csv.uploaded",
  z.object({
    file: z.url(),
    userId: z.string(),
  }),
);

// ── Workflow ───────────────────────────────────────────────────────────────

/**
 * CSV Import Workflow
 *
 * Triggered automatically when the `imports/csv.uploaded` event is published.
 * Each step is independently checkpointed — if the worker crashes mid-import,
 * retry resumes from the last successful step without re-downloading the file.
 *
 * Steps:
 *   1. download-file     — fetch CSV from storage
 *   2. validate-rows     — separate valid rows from invalid ones
 *   3. import-rows       — bulk insert valid rows
 *   4. notify-user       — send completion notification
 */
export type CsvImportOutput = {
  status: "success";
  processedItems: number;
  failedItems: number;
};

export const processCsv = defineWorkflow({
  name: "process_csv",
  // Automatically triggered when the "imports/csv.uploaded" event is published.
  // The worker sends this binding to the engine on startup — no Rust changes needed.
  on: csvUploadedEvent,
  input: z.object({
    file: z.url(),
    userId: z.string(),
  }),
  output: z.object({
    status: z.literal("success"),
    processedItems: z.number(),
    failedItems: z.number(),
  }),
  handler: async (ctx, input) => {
    // Step 1: Download and parse the CSV
    const rows = await ctx.step("download-file", async () => {
      ctx.log(`downloading CSV: ${input.file}`);
      return await downloadFile(input.file);
    });

    // Step 2: Validate rows — separated so failures here don't re-download
    const { valid, invalid } = await ctx.step("validate-rows", async () => {
      ctx.log(`validating ${rows.length} rows`);
      return await validateRows(rows);
    });

    // Step 3: Import valid rows — if DB is temporarily down, only this step retries
    const imported = await ctx.step("import-rows", async () => {
      ctx.log(`importing ${valid.length} valid rows`);
      return await importRows(valid);
    });

    // Step 4: Notify the user — decoupled from import so a notification failure
    //         doesn't roll back the already-committed import
    await ctx.step("notify-user", async () => {
      ctx.log(`notifying user ${input.userId}: ${imported} imported, ${invalid.length} failed`);
      await notifyUser(input.userId, imported, invalid.length);
    });

    return {
      status: "success",
      processedItems: imported,
      failedItems: invalid.length,
    };
  },
});
