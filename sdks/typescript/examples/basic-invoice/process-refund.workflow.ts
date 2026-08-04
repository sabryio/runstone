import { defineWorkflow } from "../../src/index.js";
import { z } from "zod";

export const processRefund = defineWorkflow({
  name: "process_refund",
  input: z.object({ invoice_id: z.string(), reason: z.string() }),
  output: z.object({ refund_id: z.string(), status: z.string() }),
  handler: async (ctx, input) => {
    ctx.log(`processing refund for invoice ${input.invoice_id}: ${input.reason}`);
    const refundId = await ctx.step("issue-refund", async () => `ref_${Date.now()}`);
    await ctx.step("notify-customer", async () => {
      ctx.log(`customer notified of refund ${refundId}`);
    });
    return { refund_id: refundId, status: "issued" };
  },
});
