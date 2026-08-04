# AI Agent Evaluation Example

This example demonstrates how to evaluate AI agents using workflow-based scoring patterns, similar to Inngest's agent evals. The key difference: instead of `step.score()`, we use regular `ctx.step()` to record scores as checkpointed steps.

## What This Demonstrates

- **LLM-as-judge scoring**: Use Claude/GPT to grade responses (conciseness, helpfulness)
- **Deterministic scoring**: Plain checks like tool use efficiency
- **Checkpointed scoring**: Each score is a step, so it's cached on retry
- **Workflow composition**: Main agent workflow calls scorer workflows via `ctx.call()`

## Pattern Comparison

### Inngest Pattern
```typescript
await step.score("score-conciseness", await scoreConciseness(step, prompt, actualOutput));
```

### Workflow Engine Pattern
```typescript
// Each scorer is a separate workflow for reusability
const concisenessScore = await ctx.call(scoreConciseness, { prompt, actualOutput });
// Scores are returned as regular workflow output
```

## Key Differences

| Aspect | Inngest | Workflow Engine |
|--------|---------|-----------------|
| Scoring API | `step.score()` | `ctx.call(scorerWorkflow)` |
| Score storage | Special scoring metadata | Regular workflow output |
| Retry behavior | Memoized like steps | Checkpointed via `ctx.call()` |
| Query scores | Dedicated Insights API | Query run history + output |

## Run the Example

```bash
# Terminal 1: Start the Rust engine
cargo run --bin http-server

# Terminal 2: Run the AI eval demo
bun examples/ai-eval/index.ts
```

## Extending This Pattern

- Add custom scorers as new workflows (toxicity, factual accuracy, cost efficiency)
- Use `ctx.parallel()` to run all scorers concurrently
- Store scores in a database for analytics (add a save-scores step)
- Implement A/B testing by varying prompts across runs
