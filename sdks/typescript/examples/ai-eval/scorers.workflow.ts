import { defineWorkflow } from "../../src/index.js";
import { z } from "zod";

/**
 * AI Agent Evaluation Scorers
 *
 * These workflows demonstrate LLM-as-judge and deterministic scoring patterns.
 * Each scorer is a separate workflow for reusability across different agents.
 */

// Mock LLM API call (replace with real Anthropic/OpenAI client)
async function callLLMJudge(rubric: string): Promise<{ score: number; reason: string }> {
  // Simulates Claude/GPT grading a response
  // In production: use actual API like anthropic.messages.create()
  await new Promise((r) => setTimeout(r, 500)); // simulate network delay
  
  // Mock response - in production this would be parsed from LLM output
  const score = 0.7 + Math.random() * 0.3; // simulate score between 0.7-1.0
  return {
    score: Math.round(score * 100) / 100, // round to 2 decimals
    reason: "Mocked evaluation - replace with real LLM judge",
  };
}

// Score schema - used by all scorers
const scoreOutput = z.object({
  name: z.string(),
  value: z.number().min(0).max(1),
  reason: z.string().optional(),
});

/**
 * Conciseness Scorer
 *
 * Grades whether the agent's answer is tight and free of filler.
 * Reference-free: only needs the prompt and actual output.
 *
 * Score: 1 = maximally concise while still complete, 0 = rambling/padded
 */
export const scoreConciseness = defineWorkflow({
  name: "score_conciseness",
  input: z.object({
    prompt: z.string(),
    actualOutput: z.string(),
  }),
  output: scoreOutput,
  handler: async (ctx, input) => {
    const rubric = `Grade whether the answer is concise and free of filler.

Question: ${input.prompt}
Answer: ${input.actualOutput}

Reply with ONLY {"score": <0-1>, "reason": "<one sentence>"},
where 1 = maximally concise while still complete and 0 = rambling or padded.`;

    const result = await ctx.step("judge-conciseness", async () => {
      ctx.log("calling LLM judge for conciseness");
      return await callLLMJudge(rubric);
    });

    return {
      name: "conciseness",
      value: result.score,
      reason: result.reason,
    };
  },
});

/**
 * Helpfulness Scorer
 *
 * Grades how well the answer addresses the user's request.
 * Reference-free: only needs the prompt and actual output.
 *
 * Score: 1 = fully addresses the request, 0 = ignores or misunderstands it
 */
export const scoreHelpfulness = defineWorkflow({
  name: "score_helpfulness",
  input: z.object({
    prompt: z.string(),
    actualOutput: z.string(),
  }),
  output: scoreOutput,
  handler: async (ctx, input) => {
    const rubric = `Grade how well the answer addresses the user's request.

Question: ${input.prompt}
Answer: ${input.actualOutput}

Reply with ONLY {"score": <0-1>, "reason": "<one sentence>"},
where 1 = fully and directly answers the request and 0 = ignores or misunderstands it.`;

    const result = await ctx.step("judge-helpfulness", async () => {
      ctx.log("calling LLM judge for helpfulness");
      return await callLLMJudge(rubric);
    });

    return {
      name: "helpfulness",
      value: result.score,
      reason: result.reason,
    };
  },
});

/**
 * Tool Use Efficiency Scorer
 *
 * Deterministic check: did the agent avoid repeating identical tool calls?
 * No LLM needed - pure logic.
 *
 * Score: 1 = every call distinct (or none made), <1 once a call is repeated
 */
export const scoreToolEfficiency = defineWorkflow({
  name: "score_tool_efficiency",
  input: z.object({
    toolCalls: z.array(
      z.object({
        name: z.string(),
        input: z.any(),
      })
    ),
  }),
  output: scoreOutput,
  handler: async (ctx, input) => {
    // Deterministic - no LLM call needed, but still a workflow for consistency
    const keys = input.toolCalls.map((c) => `${c.name}(${JSON.stringify(c.input)})`);
    const unique = new Set(keys).size;
    
    // 1 = every call distinct (or none made); < 1 once a call is repeated
    const value = input.toolCalls.length === 0 ? 1 : unique / input.toolCalls.length;
    
    ctx.log(`tool efficiency: ${unique}/${input.toolCalls.length} unique calls`);

    return {
      name: "tool-efficiency",
      value: Math.round(value * 100) / 100,
      reason: value === 1
        ? "All tool calls were unique"
        : `${input.toolCalls.length - unique} duplicate calls detected`,
    };
  },
});
