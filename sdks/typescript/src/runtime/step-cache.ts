import type { RunId, StepRecord } from "../domain/types.js";
import * as API from "../transport/endpoints.js";

/**
 * Pre-fetches step history on lease and maintains write-through cache.
 * Enables zero-network replay of completed steps on worker restart.
 */
export async function fetchStepCache(
  baseUrl: string,
  runId: RunId,
): Promise<Map<string, unknown>> {
  const res = await fetch(`${baseUrl}${API.RUN_HISTORY(runId)}`);
  if (!res.ok) {
    console.warn(`[worker] could not fetch step history for ${runId}: ${res.status}`);
    return new Map();
  }
  const records = (await res.json()) as StepRecord[];
  const cache = new Map<string, unknown>();
  for (const r of records) {
    if ("Ok" in r.result) {
      cache.set(r.name, r.result.Ok);
    }
  }
  return cache;
}

export async function writeStepResult(
  baseUrl: string,
  runId: RunId,
  name: string,
  result: unknown,
): Promise<void> {
  const body = { name, result: { ok: result ?? null } };
  const res = await fetch(`${baseUrl}${API.RUN_STEPS(runId)}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    console.warn(`[worker] step checkpoint failed for '${name}' on run ${runId}: ${res.status}`);
  }
}
