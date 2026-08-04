import { defineWorkflow } from "../../src/index.js";
import { z } from "zod";
import { scoreConciseness, scoreHelpfulness, scoreToolEfficiency } from "./scorers.workflow.js";

/**
 * AI Agent Runner with Inline Evaluation
 *
 * This workflow demonstrates the full pattern:
 * 1. Run the AI agent
 * 2. Score the response using multiple scorers (LLM-based + deterministic)
 * 3. Return both the agent output and all scores
 *
 * Each scorer is called via ctx.call() for automatic checkpointing.
 */

// Mock AI agent (replace with real agent logic)
async function runMockAgent(prompt: string): Promise<{
  content: string;
  toolCalls: Array<{ name: string; input: unknown }>;
}> {
  // Simulates an AI agent responding to a prompt
  await new Promise((r) => setTimeout(r, 1000)); // simulate agent thinking
  
  return {
    content: `Here's my response to "${prompt}". This is a moderately verbose answer 
that demonstrates the scoring system. The agent called several tools to research 
the topic and compile this response.`,
    toolCalls: [
      { name: "search_database", input: { query: "workflow engines" } },
      { name: "fetch_documentation", input: { topic: "rust async" } },
      { name: "search_database", input: { query: "workflow engines" } }, // duplicate!
    ],
  };
}

export const runAgentWithEval = defineWorkflow({
  name: "run_agent_with_eval",
  input: z.object({
    prompt: z.string(),
  }),
  output: z.object({
    content: z.string(),
    scores: z.object({
      conciseness: z.number(),
      helpfulness: z.number(),
      toolEfficiency: z.number(),
    }),
    scoreDetails: z.array(
      z.object({
        name: z.string(),
        value: z.number(),
        reason: z.string().optional(),
      })
    ),
  }),
  handler: async (ctx, input) => {
    // Step 1: Run the AI agent
    const { content, toolCalls } = await ctx.step("run-agent", async () => {
      ctx.log(`running agent with prompt: "${input.prompt}"`);
      return await runMockAgent(input.prompt);
    });

    // Step 2: Score the response using multiple scorers
    // Each scorer is a separate workflow called via ctx.call()
    // They run sequentially here, but could use Promise.all() for parallel execution

    const concisenessScore = await ctx.call(scoreConciseness, {
      prompt: input.prompt,
      actualOutput: content,
    });

    const helpfulnessScore = await ctx.call(scoreHelpfulness, {
      prompt: input.prompt,
      actualOutput: content,
    });

    const toolEfficiencyScore = await ctx.call(scoreToolEfficiency, {
      toolCalls,
    });

    // Aggregate scores for easy access
    return {
      content,
      scores: {
        conciseness: concisenessScore.value,
        helpfulness: helpfulnessScore.value,
        toolEfficiency: toolEfficiencyScore.value,
      },
      scoreDetails: [concisenessScore, helpfulnessScore, toolEfficiencyScore],
    };
  },
});

/**
 * Alternative: Parallel Scoring
 *
 * For faster evaluation, run all scorers concurrently using Promise.all()
 */
export const runAgentWithParallelEval = defineWorkflow({
  name: "run_agent_with_parallel_eval",
  input: z.object({
    prompt: z.string(),
  }),
  output: z.object({
    content: z.string(),
    scores: z.object({
      conciseness: z.number(),
      helpfulness: z.number(),
      toolEfficiency: z.number(),
    }),
  }),
  handler: async (ctx, input) => {
    // Step 1: Run the AI agent
    const { content, toolCalls } = await ctx.step("run-agent", async () => {
      return await runMockAgent(input.prompt);
    });

    // Step 2: Score in parallel (all three scorers run concurrently)
    const [concisenessScore, helpfulnessScore, toolEfficiencyScore] = await Promise.all([
      ctx.call(scoreConciseness, { prompt: input.prompt, actualOutput: content }),
      ctx.call(scoreHelpfulness, { prompt: input.prompt, actualOutput: content }),
      ctx.call(scoreToolEfficiency, { toolCalls }),
    ]);

    return {
      content,
      scores: {
        conciseness: concisenessScore.value,
        helpfulness: helpfulnessScore.value,
        toolEfficiency: toolEfficiencyScore.value,
      },
    };
  },
});
