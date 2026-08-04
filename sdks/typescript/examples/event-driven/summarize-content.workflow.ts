import { defineWorkflow, defineEvent } from "../../src/index.js";
import { z } from "zod";
import { chatCompletion } from "./chat-completion.workflow.js";

/**
 * AI Content Summarization Workflow — Inngest-style Pattern
 *
 * This workflow is triggered by an event and demonstrates:
 * - Event-driven activation
 * - Multi-step AI pipeline (query DB → read file → AI completion → save)
 * - Calling another workflow via ctx.call() (like Inngest's step.invoke)
 * - Each step is independently checkpointed and retryable
 *
 * Inngest equivalent:
 * ```typescript
 * inngest.createFunction(
 *   { triggers: { event: 'ai/summarize.content' } },
 *   async ({ event, step }) => {
 *     const results = await step.run('query-vectordb', ...);
 *     const transcript = await step.run('read-s3-file', ...);
 *     const completion = await step.invoke('generate-summary-via-gpt-4', {
 *       function: chatCompletion,
 *       data: { messages }
 *     });
 *   }
 * )
 * ```
 */

// Mock functions (replace with real implementations)
interface VectorMatch {
  id: string;
  score: number;
  values: number[];
  text: string;
}

async function queryVectorDB(query: string) {
  // Simulates vector database query (Pinecone, Weaviate, etc.)
  return {
    matches: [
      {
        id: "vec3",
        score: 0,
        values: [0.3, 0.3, 0.3, 0.3, 0.3, 0.3, 0.3, 0.3],
        text: "Product launch announcement scheduled for next quarter.",
      },
      {
        id: "vec4",
        score: 0.0799999237,
        values: [0.4, 0.4, 0.4, 0.4, 0.4, 0.4, 0.4, 0.4],
        text: "Customer engagement metrics show 40% increase.",
      },
      {
        id: "vec2",
        score: 0.0800000429,
        values: [0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2],
        text: "New features include AI-powered recommendations.",
      },
    ],
    namespace: "ns1",
    usage: { readUnits: 6 },
  };
}

async function readS3File(bucket: string, key: string) {
  // Simulates S3 file read
  return `This is a transcript of our product launch event. 
We discussed the new AI features, customer feedback, and roadmap for Q2. 
The team demonstrated live demos and answered questions from attendees.`;
}

async function saveToDatabase(summary: string) {
  // Simulates database save
  return `summary_${Date.now()}`;
}

async function pushToWebSocket(clientId: string, summaryId: string) {
  // Simulates WebSocket notification
  return `ws_notification_${Date.now()}`;
}

// Event definition — workflows subscribe to this
export const contentSummarizeEvent = defineEvent(
  "ai/summarize.content",
  z.object({
    contentId: z.string(),
    bucket: z.string(),
    key: z.string(),
    clientId: z.string(),
  })
);

export const summarizeContent = defineWorkflow({
  name: "summarize_content",
  input: z.object({
    contentId: z.string(),
    bucket: z.string(),
    key: z.string(),
    clientId: z.string(),
  }),
  output: z.object({
    success: z.boolean(),
    summaryId: z.string(),
  }),
  handler: async (ctx, input) => {
    // Step 1: Query vector database for relevant context
    const results = await ctx.step("query-vectordb", async () => {
      ctx.log(`querying vector DB for content: ${input.contentId}`);
      return await queryVectorDB(input.contentId);
    });

    // Step 2: Read the transcript from S3
    const transcript = await ctx.step("read-s3-file", async () => {
      ctx.log(`reading file: s3://${input.bucket}/${input.key}`);
      return await readS3File(input.bucket, input.key);
    });

    // Step 3: Call the shared chat completion workflow (like step.invoke)
    // This is a globally rate-limited function that multiple workflows can use
    const completion = await ctx.step("generate-summary-via-gpt-4", async () => {
      ctx.log("invoking GPT-4 via shared workflow");
      
      // ctx.call() invokes another workflow and waits for its result
      // This is like Inngest's step.invoke() for shared, rate-limited functions
      return await ctx.call<
        { messages: Array<{ role: string; content: string }> },
        {
          id: string;
          choices: Array<{
            message: { role: string; content: string };
          }>;
        }
      >("chat_completion", {
        messages: [
          {
            role: "system",
            content:
              "You are a helpful assistant that summarizes content for product launches.",
          },
          {
            role: "user",
            content: `Question: Summarize my content: \n${transcript}. \nInformation: ${results.matches
              .map((m) => m.text)
              .join(". ")}`,
          },
        ],
      });
    });

    // Extract the summary from the completion
    const summary = completion.choices[0].message.content;

    // Step 4: Save the summary to the database
    const summaryId = await ctx.step("save-to-db", async () => {
      ctx.log("saving summary to database");
      return await saveToDatabase(summary);
    });

    // Step 5: Push notification to the client via WebSocket
    await ctx.step("websocket-push-to-client", async () => {
      ctx.log(`pushing notification to client: ${input.clientId}`);
      return await pushToWebSocket(input.clientId, summaryId);
    });

    return {
      success: true,
      summaryId,
    };
  },
});
