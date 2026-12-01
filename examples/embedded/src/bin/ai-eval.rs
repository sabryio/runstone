//! AI Agent Evaluation Demo — embedded Rust equivalent of
//! `sdks/typescript/examples/ai-eval/index.ts`.
//!
//! Each scorer is its own workflow invoked via ctx.call; Demo 2 scores in
//! parallel via try_join over the same calls.
//!
//! Run:
//!   cargo run -p embedded-examples --bin ai-eval

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::eval::EvalOutput;
use embedded_examples::workflows::eval::{RunAgentWithEval, RunAgentWithParallelEval};
use embedded_examples::workflows::eval::{ScoreConciseness, ScoreHelpfulness, ScoreToolEfficiency};
use runstone::Registry;

#[tokio::main]
async fn main() {
    util::init_logging();

    let mut registry = Registry::new();
    registry.register(RunAgentWithEval);
    registry.register(RunAgentWithParallelEval);
    registry.register(ScoreConciseness);
    registry.register(ScoreHelpfulness);
    registry.register(ScoreToolEfficiency);
    let orch = util::engine(registry);
    println!("✓ engine started in-process — agent + scorers registered\n");

    // ── Demo 1: sequential scoring ────────────────────────────────────────
    println!("═══ Demo 1: Agent with Sequential Scoring ═══");
    let run1 = orch
        .trigger(
            "run_agent_with_eval",
            serde_json::json!({ "prompt": "Explain how workflow engines work" }),
        )
        .await
        .unwrap();
    println!("  Triggered: {run1}");

    let out = util::wait_for_output(&orch, run1, Duration::from_secs(60)).await;
    let result1: EvalOutput = serde_json::from_value(out).unwrap();

    println!("\n→ Agent Response:");
    let preview: String = result1.content.chars().take(100).collect();
    println!("  {preview}...");
    println!("\n→ Scores:");
    println!(
        "  Conciseness:     {:.0}%",
        result1.scores.conciseness * 100.0
    );
    println!(
        "  Helpfulness:     {:.0}%",
        result1.scores.helpfulness * 100.0
    );
    println!(
        "  Tool Efficiency: {:.0}%",
        result1.scores.tool_efficiency * 100.0
    );
    println!("\n→ Score Details:");
    for s in &result1.score_details {
        println!("  {}: {:.2} - {}", s.name, s.value, s.reason);
    }

    // ── Demo 2: parallel scoring ──────────────────────────────────────────
    println!("\n\n═══ Demo 2: Agent with Parallel Scoring ═══");
    let run2 = orch
        .trigger(
            "run_agent_with_parallel_eval",
            serde_json::json!({ "prompt": "What are the benefits of checkpointing in distributed systems?" }),
        )
        .await
        .unwrap();
    println!("  Triggered: {run2}");

    let out = util::wait_for_output(&orch, run2, Duration::from_secs(60)).await;
    let result2: EvalOutput = serde_json::from_value(out).unwrap();

    println!("\n→ Agent Response:");
    let preview: String = result2.content.chars().take(100).collect();
    println!("  {preview}...");
    println!("\n→ Scores (computed in parallel):");
    println!(
        "  Conciseness:     {:.0}%",
        result2.scores.conciseness * 100.0
    );
    println!(
        "  Helpfulness:     {:.0}%",
        result2.scores.helpfulness * 100.0
    );
    println!(
        "  Tool Efficiency: {:.0}%",
        result2.scores.tool_efficiency * 100.0
    );

    // ── Execution trace ───────────────────────────────────────────────────
    println!("\n\n═══ Execution Trace (Demo 1) ═══");
    let history = orch.history(run1).await.unwrap();
    println!("→ Steps executed:");
    util::print_history(&history);

    println!("\n✓ done");
}
