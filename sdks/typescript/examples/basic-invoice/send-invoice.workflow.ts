import { defineWorkflow } from "../../src/index.js";
import { z } from "zod";

export const sendInvoice = defineWorkflow({
  name: "send_invoice",
  input: z.object({ customer: z.string(), amount: z.number() }),
  output: z.object({ invoice_id: z.string(), sent_to: z.string() }),
  handler: async (ctx, input) => {
    ctx.log(`invoicing ${input.customer} for ${input.amount}`);
    const invoiceId = await ctx.step("create-invoice", async () => `inv_${Date.now()}`);
    await ctx.step("send-email", async () => {
      ctx.log(`emailing invoice ${invoiceId} to ${input.customer}`);
    });
    return { invoice_id: invoiceId, sent_to: input.customer };
  },
});
