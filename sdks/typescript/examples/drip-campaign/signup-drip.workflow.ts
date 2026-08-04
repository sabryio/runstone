import { defineWorkflow, defineEvent } from "../../src/index.js";
import { z } from "zod";

/**
 * Signup Drip Campaign — Inngest-style Pattern
 *
 * This workflow demonstrates:
 * - Event-triggered workflows (signup.completed → start campaign)
 * - Conditional logic based on user engagement (waitForEvent with timeout)
 * - Time delays (ctx.sleep for day-based scheduling)
 * - External system checks (database lookup before sending final email)
 *
 * Flow:
 * 1. Send welcome email
 * 2. Wait up to 3 days for user to click a link
 * 3a. If clicked: wait 1 day, send power tips, wait 1 more day
 * 3b. If no click: skip directly to trial offer
 * 4. Check user's plan in database
 * 5. If not pro: send trial offer
 */

// Mock functions (replace with real implementations)
interface EmailResult {
  id: string;
  status: "sent" | "failed";
}

async function sendEmail(
  to: string,
  subject: string,
  content: string
): Promise<EmailResult> {
  // Simulates Resend/SendGrid/etc email API
  console.log(`[EMAIL] To: ${to}, Subject: ${subject}`);
  return {
    id: `email_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`,
    status: "sent",
  };
}

interface User {
  email: string;
  plan: "free" | "pro";
}

const mockDb = {
  users: {
    byEmail: (email: string): User => {
      // Simulates database lookup
      return { email, plan: "free" };
    },
  },
};

// Event definitions
export const signupCompletedEvent = defineEvent(
  "app/signup.completed",
  z.object({
    user: z.object({
      email: z.string().email(),
      firstName: z.string(),
    }),
  })
);

export const emailClickedEvent = defineEvent(
  "resend/email.clicked",
  z.object({
    email_id: z.string(),
    user_email: z.string(),
    link_url: z.string().optional(),
  })
);

export const signupDripCampaign = defineWorkflow({
  name: "signup_drip_campaign",
  input: z.object({
    user: z.object({
      email: z.string().email(),
      firstName: z.string(),
    }),
  }),
  output: z.object({
    welcomeEmailId: z.string(),
    sentPowerTips: z.boolean(),
    sentTrialOffer: z.boolean(),
  }),
  handler: async (ctx, input) => {
    const { email, firstName } = input.user;

    // Step 1: Send welcome email
    const welcomeEmail = await ctx.step("welcome-email", async () => {
      ctx.log(`sending welcome email to ${email}`);
      return await sendEmail(
        email,
        "Welcome to ACME",
        `<div><h1>Welcome to ACME, ${firstName}</h1></div>`
      );
    });

    const emailId = welcomeEmail.id;
    let sentPowerTips = false;

    // Step 2: Wait up to 3 days for user to click any link in the email
    // Note: waitForEvent returns the event payload or throws on timeout
    try {
      const clickEvent = await ctx.waitForEvent(emailClickedEvent, {
        correlationId: emailId, // Only receive clicks for THIS specific email
        timeoutMs: 3 * 24 * 60 * 60 * 1000, // 3 days in milliseconds
      });

      ctx.log(`user clicked email! link: ${clickEvent.link_url ?? "unknown"}`);

      // User engaged! Send power user tips after 1 day
      await ctx.sleep("delay-power-tips-email", 1 * 24 * 60 * 60 * 1000); // 1 day

      await ctx.step("send-power-user-tips", async () => {
        ctx.log("sending power user tips");
        return await sendEmail(
          email,
          "Supercharge your ACME experience",
          `<h1>Hello ${firstName}, here are tips to get the most out of ACME</h1>`
        );
      });

      sentPowerTips = true;

      // Wait one more day before sending trial offer
      await ctx.sleep("delay-trial-email", 1 * 24 * 60 * 60 * 1000); // 1 day
    } catch (err) {
      // Timeout after 3 days — user didn't click
      ctx.log("user did not click email within 3 days, skipping power tips");
    }

    // Step 3: Check user's current plan from database
    const dbUser = await ctx.step("check-user-plan", async () => {
      ctx.log("checking user plan in database");
      return mockDb.users.byEmail(email);
    });

    let sentTrialOffer = false;

    // Step 4: If not already on pro plan, send trial offer
    if (dbUser.plan !== "pro") {
      await ctx.step("trial-offer-email", async () => {
        ctx.log("user is not on pro plan, sending trial offer");
        return await sendEmail(
          email,
          "Free ACME Pro trial",
          `<h1>Hello ${firstName}, try our Pro features for 30 days for free</h1>`
        );
      });
      sentTrialOffer = true;
    } else {
      ctx.log("user is already on pro plan, skipping trial offer");
    }

    return {
      welcomeEmailId: emailId,
      sentPowerTips,
      sentTrialOffer,
    };
  },
});
