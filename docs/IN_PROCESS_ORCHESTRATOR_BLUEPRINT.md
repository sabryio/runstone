# Implementation Blueprint — In-Process Orchestrator

**Status**: Planned  
**Created**: 2026-08-04  
**Architecture Pattern**: Approach C (Hybrid - Pure TypeScript for simple cases)

---

## What we are building

A pure TypeScript in-process workflow orchestrator that executes workflows synchronously in the caller's process with step checkpointing, basic retry logic, and no external dependencies. This mode provides Inngest-style ergonomics for simple use cases while maintaining a clear migration path to the distributed (Rust + worker) mode for advanced features. The in-process orchestrator is architecturally independent — it works without the Rust core and can survive as a standalone TypeScript library.

---

## Language we agreed on

- **"In-process execution"**: Workflows execute synchronously in the caller's process without HTTP round-trips. The orchestrator runs embedded in the same JavaScript runtime (Node.js, Bun, Deno).

- **"Inngest pattern"**: Single function call triggers workflow and waits for result inline. No separate worker process. Execution happens like calling a regular async function.

- **"Architectural independence"**: In-process mode has zero Rust dependencies. Can work after removing HTTP client, Rust server, or entire Rust codebase. Pure TypeScript implementation.

- **"Limited feature set"**: In-process mode supports step checkpointing, sleep, and basic retry. Does NOT support event subscriptions, scheduled execution, persistence across restarts, concurrency limits, or advanced retry policies. Clear error messages guide users to distributed mode when they hit limits.

---

## Decisions made

- **Pure TypeScript implementation**: No WASM, no native modules, no FFI. In-process orchestrator is 100% TypeScript to maximize portability (Deno, Bun, Cloudflare Workers) and maintain independence from Rust core. Trade-off: some logic duplication between TS and Rust orchestrators, but this is acceptable for strategic flexibility.

- **Separate module boundary**: In-process code lives in `src/in-process/` directory and cannot import from `src/distributed/` (worker/client). This enforces architectural independence at the module level. Both modes can coexist in one application.

- **Reuse workflow definitions and Context interface**: `defineWorkflow()` and `Context` interface are shared between both modes. Only the Context *implementation* differs (in-process uses local Map, distributed uses HTTP checkpoints).

- **Explicit opt-in API**: Users call `createInProcessOrchestrator()` explicitly. No magic globals or automatic detection. This makes the deployment mode visible in code.

- **Fail-fast on unsupported features**: `ctx.waitForEvent()`, event subscriptions (`on: eventDef`), and scheduled execution throw clear errors with migration guide links. Better to block explicitly than silently misbehave.

- **Step cache in memory only**: No persistence across process restarts. This is acceptable for serverless (processes restart anyway) and consistent with "simple mode" positioning. Users needing durability use distributed mode.

- **Basic retry only**: Fixed attempt count (e.g., `maxAttempts: 3`), no exponential backoff, no custom retry predicates. Simple `for` loop with caught errors. Advanced retry requires distributed mode.

---

## Architectural impact

### Affected layers/modules

- **New**: `src/in-process/orchestrator.ts` (local execution engine)
- **New**: `src/in-process/context.ts` (in-memory Context implementation)
- **New**: `src/in-process/retry.ts` (simple retry logic)
- **Modified**: `src/workflow.ts` (export shared types for in-process use)
- **Modified**: `src/index.ts` (export `createInProcessOrchestrator`)

### New extension points

- `LocalContext` interface in `in-process/context.ts` (can be tested independently)
- `RetryPolicy` for in-process mode (simpler than distributed mode's version)

### Coupling changes

- **Decoupling achieved**: In-process mode has zero dependency on HTTP client, worker protocol, or Rust server
- **Shared abstractions**: `WorkflowDefinition`, `Context` interface, error types reused across both modes
- **No cross-imports**: `in-process/` cannot import from `distributed/` (enforced via linting rule)

### Code cleanup

None needed — this is purely additive.

### Scalability considerations

- In-process mode does NOT scale horizontally (single-process only)
- No concurrency limits (runs inline, blocks caller)
- Memory usage grows with step cache size (cleared per run)
- Users hitting scale limits should migrate to distributed mode

---

## Assumptions

- **Scale**: [INFERRED] In-process users run <1000 workflows/hour, individual workflows complete in <30 seconds, serverless execution timeouts are primary constraint
- **Team**: [INFERRED] Users are TypeScript developers comfortable with async/await, familiar with Vercel/Lambda deployment model
- **Environment**: [INFERRED] Targeting serverless (Vercel, AWS Lambda, Cloudflare Workers) and local development (no persistent state needed)
- **Technology**: [CONFIRMED] Staying in TypeScript for in-process mode, Rust remains optional for distributed mode
- **Timeline**: [INFERRED] This is additive to existing SDK, not blocking current users

---

## How to build it

### 1. Create module structure with clear boundaries

- Add `sdks/typescript/src/in-process/` directory
- Create `orchestrator.ts`, `context.ts`, `retry.ts` files
- Add ESLint rule: `in-process/` cannot import from `distributed/`

### 2. Implement LocalContext (in-memory step execution)

- Extract step checkpointing logic from `worker.ts` `makeContext()`
- Replace HTTP calls (`POST /runs/:id/steps`) with local Map writes
- Implement `ctx.step()`, `ctx.sleep()`, `ctx.sleepUntil()`, `ctx.log()`
- Throw helpful errors for unsupported: `ctx.waitForEvent()`, `ctx.fetch()`, `ctx.realtime`
- Support `ctx.call()` via recursive `orchestrator.trigger()` call

### 3. Implement InProcessOrchestrator class

- Registry: `Map<string, WorkflowDefinition>` for workflow lookup
- `trigger()`: validates input, creates LocalContext, executes handler, returns output
- Simple retry: `for` loop with try/catch, fixed attempts, no backoff
- Error handling: wrap workflow errors in descriptive messages

### 4. Export public API

- Add `createInProcessOrchestrator()` factory function
- Export from `src/index.ts` alongside existing exports
- Add separate export path: `@workflow-engine/client/in-process`

### 5. Write tests (zero Rust dependencies)

- Test in-process execution without `cargo run`
- Test step checkpointing (cache hit on retry)
- Test basic retry logic
- Test error messages for unsupported features
- Test `ctx.call()` (nested workflow invocation)

### 6. Document limitations and migration path

- Update README with "Deployment Modes" section
- Feature comparison table (in-process vs distributed)
- Migration guide: when to graduate to distributed mode
- Code examples showing both modes side-by-side

---

## Architectural compliance notes

### Separation of concerns

In-process orchestration (execution engine) is separate from distributed orchestration (HTTP protocol). Workflow definitions remain pure — no deployment mode leaks into handler code.

### Testability

LocalContext can be unit tested without HTTP server. Orchestrator can be tested by passing mock workflow definitions. No mocking of network layer needed (it doesn't exist in this mode).

### Code health

Some logic duplication between TS and Rust orchestrators is accepted as strategic trade-off. This is NOT redundancy (serves different deployment models) — it's polyglot flexibility. If duplication becomes maintenance burden, consider extracting shared behavior into documented protocol spec.

### Transaction boundaries

N/A — in-process mode has no database interactions. Step cache is in-memory Map (no persistence, no transactions).

### SOLID adherence

- **Single Responsibility**: `LocalContext` handles step execution, `InProcessOrchestrator` handles workflow dispatch, `retry.ts` handles retry logic
- **Open/Closed**: Adding new Context methods doesn't require changing orchestrator (Context interface is stable)
- **Dependency Inversion**: Both in-process and distributed modes depend on `Context` interface, not concrete implementations

### Simplicity rationale

Pure TypeScript with no external runtime dependencies (no WASM, no HTTP) is the simplest architecture for in-process execution. Complexity is deferred to distributed mode where it's justified by scalability requirements. This follows "start simple, scale later" principle.

### Potential risks

- **Logic duplication**: Retry logic exists in both TS and Rust. Mitigation: keep TS version intentionally simpler (no exponential backoff) so they don't compete.
- **Behavioral drift**: TS and Rust orchestrators may diverge over time. Mitigation: integration tests that compare behavior across both modes.
- **User confusion**: "Which mode should I use?" Mitigation: clear decision tree in docs based on feature needs.

---

## Security assessment (OWASP Top 10:2021)

| Risk                          | Status | Notes                                   |
| ----------------------------- | ------ | --------------------------------------- |
| A01 Broken Access Control     | N/A    | In-process mode has no auth layer — runs in caller's security context |
| A02 Cryptographic Failures    | N/A    | No sensitive data handling in orchestrator itself |
| A03 Injection                 | ✅     | Workflow inputs validated via Zod schemas before execution |
| A04 Insecure Design           | ✅     | Fail-fast on unsupported features prevents silent security assumptions |
| A05 Security Misconfiguration | N/A    | No server configuration in in-process mode |
| A06 Vulnerable Components     | ✅     | Zero runtime dependencies beyond Zod (already in project) |
| A07 Auth Failures             | N/A    | No authentication in in-process mode |
| A08 Data Integrity Failures   | ⚠️     | Step cache is in-memory — no integrity checks. Document that in-process mode loses state on restart. |
| A09 Logging & Monitoring      | ✅     | `ctx.log()` outputs to console (user controls log aggregation) |
| A10 SSRF                      | N/A    | No outbound HTTP in in-process mode (ctx.fetch throws error) |

**Required before implementation:** Document A08 limitation (no persistence) prominently in README so users understand in-process mode is NOT durable across restarts.

---

## API Design

### Basic Usage

```typescript
import { createInProcessOrchestrator, defineWorkflow } from "@workflow-engine/client";
import { z } from "zod";

const processData = defineWorkflow({
  name: "process_data",
  input: z.object({ userId: z.string(), data: z.unknown() }),
  output: z.object({ success: z.boolean(), result: z.unknown() }),
  handler: async (ctx, input) => {
    const enriched = await ctx.step("enrich", async () => {
      const user = await db.users.find(input.userId);
      return { ...input.data, account: user.accountId };
    });
    
    const result = await ctx.step("process", async () => {
      return await processData(enriched);
    });
    
    await ctx.step("notify", async () => {
      await sendNotification(input.userId, result);
    });
    
    return { success: true, result };
  },
});

// Create local orchestrator (no HTTP, no Rust server needed)
const orchestrator = createInProcessOrchestrator({
  workflows: [processData],
  defaultRetries: 3, // simple count, no backoff config
});

// Next.js API route
export async function POST(req: Request) {
  const { userId, data } = await req.json();
  
  // Direct execution — no worker polling, no HTTP round-trips
  const result = await orchestrator.trigger(processData, { userId, data });
  
  return Response.json(result);
}
```

### Feature Support Matrix

| Feature | In-Process Mode | Distributed Mode |
|---------|----------------|------------------|
| `ctx.step()` checkpointing | ✅ In-memory cache | ✅ Persistent storage |
| `ctx.sleep()` | ✅ setTimeout-based | ✅ Durable timers |
| `ctx.sleepUntil()` | ✅ setTimeout-based | ✅ Durable timers |
| `ctx.log()` | ✅ Console output | ✅ Structured logging |
| `ctx.call()` | ✅ Synchronous | ✅ Distributed |
| `ctx.waitForEvent()` | ❌ Throws error | ✅ Event bus |
| `ctx.fetch()` | ❌ Throws error | ✅ Rust/reqwest |
| `ctx.realtime` | ❌ Throws error | ✅ SSE/WebSocket |
| Event subscriptions (`on:`) | ❌ Not supported | ✅ Dynamic registration |
| Scheduled execution | ❌ Not supported | ✅ Cron-like |
| Retry with backoff | ❌ Fixed only | ✅ Exponential |
| Concurrency limits | ❌ Runs inline | ✅ Configurable queue |
| Persistence across restarts | ❌ Memory only | ✅ Database-backed |
| Horizontal scaling | ❌ Single process | ✅ Worker pool |

### Error Messages for Unsupported Features

When users hit limitations, provide clear migration guidance:

```typescript
// Example error message
throw new Error(
  `ctx.waitForEvent() requires distributed mode. ` +
  `In-process orchestrator does not support event subscriptions. ` +
  `See migration guide: https://github.com/your-org/workflow-engine/docs/MIGRATION.md`
);
```

---

## File Structure

```
sdks/typescript/
├── src/
│   ├── in-process/              # Pure TS, zero Rust deps
│   │   ├── orchestrator.ts      # Local execution engine
│   │   ├── context.ts           # In-memory Context implementation
│   │   ├── retry.ts             # Simple retry logic
│   │   └── index.ts             # Public exports
│   │
│   ├── distributed/             # Rename from current flat structure
│   │   ├── worker.ts            # Existing worker (moved)
│   │   ├── client.ts            # Existing client (moved)
│   │   └── wire.ts              # Protocol types (moved)
│   │
│   ├── workflow.ts              # Shared (used by both modes)
│   ├── errors.ts                # Shared error types
│   ├── events.ts                # Shared event definitions
│   └── index.ts                 # Main export (both modes)
│
└── examples/
    └── in-process-demo/         # New example
        └── index.ts
```

### Package Exports

```json
{
  "exports": {
    ".": "./dist/index.js",
    "./in-process": "./dist/in-process/index.js",
    "./distributed": "./dist/distributed/index.js"
  }
}
```

---

## Testing Strategy

### Unit Tests (No Rust Dependencies)

```typescript
// tests/in-process/orchestrator.test.ts
import { describe, test, expect } from "bun:test";
import { createInProcessOrchestrator, defineWorkflow } from "../../src/in-process";
import { z } from "zod";

describe("InProcessOrchestrator", () => {
  test("executes workflow with step checkpointing", async () => {
    const steps: string[] = [];
    
    const workflow = defineWorkflow({
      name: "test",
      input: z.object({ value: z.number() }),
      output: z.object({ result: z.number() }),
      handler: async (ctx, input) => {
        const a = await ctx.step("step1", async () => {
          steps.push("step1");
          return input.value * 2;
        });
        const b = await ctx.step("step2", async () => {
          steps.push("step2");
          return a + 10;
        });
        return { result: b };
      },
    });
    
    const orchestrator = createInProcessOrchestrator({ workflows: [workflow] });
    const result = await orchestrator.trigger(workflow, { value: 5 });
    
    expect(result.result).toBe(20);
    expect(steps).toEqual(["step1", "step2"]);
  });
  
  test("throws error for unsupported ctx.waitForEvent()", async () => {
    const event = defineEvent("test", z.object({}));
    
    const workflow = defineWorkflow({
      name: "test",
      input: z.object({}),
      output: z.object({}),
      handler: async (ctx) => {
        await ctx.waitForEvent(event);
        return {};
      },
    });
    
    const orchestrator = createInProcessOrchestrator({ workflows: [workflow] });
    
    await expect(orchestrator.trigger(workflow, {})).rejects.toThrow(
      /waitForEvent requires distributed mode/
    );
  });
});
```

### Integration Tests (Compare Modes)

```typescript
// tests/integration/mode-parity.test.ts
// Tests that verify step checkpointing behaves identically in both modes
```

---

## Migration Guide (To Be Written)

### When to use in-process mode

✅ Use in-process if you:
- Deploy to serverless (Vercel, Lambda, Cloudflare Workers)
- Need simple step checkpointing for retry safety
- Run workflows that complete in <30 seconds
- Don't need persistence across restarts
- Want zero infrastructure setup

### When to graduate to distributed mode

⚠️ Switch to distributed if you need:
- Event-driven workflows (`ctx.waitForEvent()`, subscriptions)
- Scheduled execution (cron-like triggers)
- Workflows longer than serverless timeout limits
- Persistence across process restarts
- Horizontal scaling with worker pools
- Advanced retry policies (exponential backoff)
- Concurrency limits per workflow

### Migration steps

1. Install Rust engine: `cargo run -p http-server`
2. Replace `createInProcessOrchestrator` with `createWorker`
3. Use `createWorkflowClient` to trigger workflows
4. No handler code changes needed — same `defineWorkflow` API

---

## Implementation Checklist

- [ ] Create `src/in-process/` directory structure
- [ ] Implement `LocalContext` with in-memory step cache
- [ ] Implement `InProcessOrchestrator` class
- [ ] Add `createInProcessOrchestrator()` factory
- [ ] Write unit tests (run without Rust server)
- [ ] Add ESLint rule to prevent cross-imports
- [ ] Update README with deployment modes comparison
- [ ] Write migration guide documentation
- [ ] Add example in `examples/in-process-demo/`
- [ ] Update package.json exports for subpath imports
- [ ] Add CI job to test in-process mode without Rust

---

## References

- **Inngest pattern**: https://www.inngest.com/docs/learn/serving-inngest-functions
- **Temporal local activities**: https://docs.temporal.io/dev-guide/typescript/features#local-activities
- **Architectural independence discussion**: See conversation thread 2026-08-04

---

## Appendix: Architectural Alternatives Considered

### Approach A: Pure TypeScript Orchestrator (Chosen ✅)

**Pros**: Zero Rust dependencies, works in all JS runtimes, simple deployment  
**Cons**: Some logic duplication, feature subset only  
**Decision**: Chosen for strategic flexibility and serverless-first positioning

### Approach B: WASM/Native Rust Embedding (Rejected ❌)

**Pros**: Full feature parity, zero duplication, behavioral consistency  
**Cons**: Build complexity, platform-specific artifacts, tight coupling to Rust  
**Decision**: Rejected due to loss of architectural independence

### Approach C: Hybrid (Documented Alternative)

**Pros**: Best of both worlds — simple TS for common cases, WASM for advanced  
**Cons**: Highest complexity, two code paths to maintain  
**Decision**: Reserved for future if performance becomes critical in in-process mode
