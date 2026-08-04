import { createWorkflowClient, defineWorkflow, defineEvent } from "../src/index.js";
import { z } from "zod";

// Client-side mirror of the Rust `OnboardUser` workflow — name + schemas must
// match server/src/workflows/onboard_user.rs. The `handler` here is never
// invoked (execution happens in Rust); it exists so `defineWorkflow`'s type
// signature is satisfiable and this same definition is forward-compatible
// with a future TS worker.
const onboardUser = defineWorkflow({
  name: "onboard_user",
  input: z.object({ user_id: z.string() }),
  output: z.object({ profile_id: z.string() }),
  handler: async () => {
    throw new Error("executed by the Rust engine, not this SDK");
  },
});

const userSignedUp = defineEvent("user.signed_up", z.object({ user_id: z.string() }));

async function main() {
  const client = createWorkflowClient({ url: "http://localhost:8080" });

  const health = await client.health();
  console.log("engine health:", health);

  const run = await client.trigger(onboardUser, { user_id: "u_ts_456" });
  console.log("triggered run:", run.id);

  const result = await run.wait({ timeoutMs: 5000 });
  console.log("result:", result); // typed as { profile_id: string }

  const history = await client.history(run.id);
  console.log("steps:", history.map((s: any) => s.name));

  await client.publish(userSignedUp, { user_id: "u_ts_456" });
  console.log("published user.signed_up");

  const page = await client.runs().workflow("onboard_user").limit(5).list();
  console.log("recent runs:", page.items.length);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
