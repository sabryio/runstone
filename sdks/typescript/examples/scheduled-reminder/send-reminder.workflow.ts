import { defineWorkflow } from "../../src/index.js";
import { z } from "zod";

/**
 * Send Reminder Workflow
 *
 * Sends a reminder email to a user. Can be triggered immediately or scheduled
 * for a specific time in the future.
 */

// Mock email API (replace with real Resend/SendGrid/etc)
interface EmailResult {
  id: string;
  status: "sent" | "failed";
}

async function sendEmail(
  to: string,
  subject: string,
  body: string
): Promise<EmailResult> {
  // Simulates email API call
  console.log(`[EMAIL] To: ${to}`);
  console.log(`[EMAIL] Subject: ${subject}`);
  console.log(`[EMAIL] Body: ${body}`);

  return {
    id: `email_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`,
    status: "sent",
  };
}

export const sendReminder = defineWorkflow({
  name: "send_reminder",
  input: z.object({
    user: z.object({
      email: z.email(),
    }),
    message: z.string(),
    sendAt: z.string().datetime().optional(), // ISO8601 — sleep until this time before sending
  }),
  output: z.object({
    id: z.string(),
    status: z.string(),
  }),
  handler: async (ctx, input) => {
    // If the caller supplied an absolute send time, sleep until then.
    // Useful when the workflow is triggered early but the email should land later.
    if (input.sendAt) {
      await ctx.sleepUntil("wait-until-send-time", new Date(input.sendAt));
    }

    ctx.log(`sending reminder to ${input.user.email}`);

    const result = await ctx.step("send-email", async () => {
      return await sendEmail(
        input.user.email,
        "Reminder for your upcoming event",
        input.message
      );
    });

    ctx.log(`reminder sent: ${result.id}`);
    return result;
  },
});
