import { defineWorkflow } from "../../src/index.js";
import { z } from "zod";

/**
 * Shared GPT-4 completion workflow with rate limiting.
 * 
 * This workflow can be invoked by other workflows using ctx.call(),
 * allowing you to centralize rate-limited API calls (like OpenAI).
 */

interface Message {
  role: "system" | "user" | "assistant";
  content: string;
}

// Mock OpenAI API call (replace with real implementation)
async function callOpenAI(messages: Message[]) {
  // Simulates OpenAI API with rate limiting
  await new Promise((r) => setTimeout(r, 1000)); // simulate network delay
  
  const userMessage = messages.find((m) => m.role === "user")?.content || "";
  const systemMessage = messages.find((m) => m.role === "system")?.content || "";
  
  // Mock response based on user message
  let mockResponse = "Here is a summary of the content.";
  if (userMessage.includes("Summarize")) {
    mockResponse = "This content discusses various topics including product launches and customer engagement.";
  }
  
  return {
    id: `chatcmpl-${Date.now()}`,
    object: "chat.completion",
    created: Math.floor(Date.now() / 1000),
    model: "gpt-4",
    choices: [
      {
        index: 0,
        message: {
          role: "assistant" as const,
          content: mockResponse,
        },
        finish_reason: "stop",
      },
    ],
    usage: {
      prompt_tokens: 50,
      completion_tokens: 20,
      total_tokens: 70,
    },
  };
}

export const chatCompletion = defineWorkflow({
  name: "chat_completion",
  input: z.object({
    messages: z.array(
      z.object({
        role: z.enum(["system", "user", "assistant"]),
        content: z.string(),
      })
    ),
  }),
  output: z.object({
    id: z.string(),
    object: z.string(),
    created: z.number(),
    model: z.string(),
    choices: z.array(
      z.object({
        index: z.number(),
        message: z.object({
          role: z.enum(["system", "user", "assistant"]),
          content: z.string(),
        }),
        finish_reason: z.string(),
      })
    ),
    usage: z.object({
      prompt_tokens: z.number(),
      completion_tokens: z.number(),
      total_tokens: z.number(),
    }),
  }),
  handler: async (ctx, input) => {
    // Rate-limited GPT-4 call — all workflows share this bottleneck
    const response = await ctx.step("call-openai", async () => {
      ctx.log(`calling OpenAI with ${input.messages.length} messages`);
      return await callOpenAI(input.messages);
    });

    return response;
  },
});
