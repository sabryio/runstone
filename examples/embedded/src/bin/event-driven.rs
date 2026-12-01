//! Event-Driven AI Workflow Example — embedded Rust equivalent of
//! `sdks/typescript/examples/event-driven/index.ts`.
//!
//! Demonstrates:
//! - Direct trigger of a multi-step AI pipeline
//! - Event-based activation (publish → subscribed workflow runs)
//! - Shared rate-limited invocation via ctx.call (Inngest step.invoke)
//! - Recent-runs listing
//!
//! Run:
//!   cargo run -p embedded-examples --bin event-driven

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::summarize::{
    ChatCompletion, ContentSummarizeEvent, SummarizeContent,
};
use runstone::{Event, Registry, RunFilter};

#[tokio::main]
async fn main() {
    util::init_logging();

    let mut registry = Registry::new();
    registry.register(ChatCompletion);
    registry.register(SummarizeContent);
    // Wire the event subscription so publishing the event auto-triggers
    // summarize_content (the TS demo leaves this unwired; here it runs).
    registry.subscribe(ContentSummarizeEvent::NAME, "summarize_content", |p| p);
    let orch = util::engine(registry);
    println!("✓ engine started in-process — 2 workflows registered\n");

    println!(
        "→ Registered workflows: {}",
        orch.registered_workflows().join(", ")
    );

    // ── Demo 1: direct trigger ────────────────────────────────────────────
    println!("\n═══ Demo 1: Direct Trigger ═══");
    println!("→ Manually triggering summarize_content workflow...");
    let direct_run = orch
        .trigger(
            "summarize_content",
            serde_json::json!({
                "content_id": "content_123",
                "bucket": "my-bucket",
                "key": "transcripts/launch-2024.txt",
                "client_id": "client_456",
            }),
        )
        .await
        .unwrap();
    println!("  Run ID: {direct_run}");

    let out = util::wait_for_output(&orch, direct_run, Duration::from_secs(30)).await;
    println!(
        "  ✓ Summary created: {}",
        out["summary_id"].as_str().unwrap()
    );

    let history = orch.history(direct_run).await.unwrap();
    println!("\n→ Step execution trace:");
    util::print_history(&history);

    // ── Demo 2: event-driven trigger ──────────────────────────────────────
    println!("\n═══ Demo 2: Event-Driven Trigger ═══");
    println!("→ Publishing 'ai/summarize.content' event...");
    let payload = serde_json::to_value(ContentSummarizeEvent {
        content_id: "content_789".into(),
        bucket: "my-bucket".into(),
        key: "transcripts/roadmap-2024.txt".into(),
        client_id: "client_101".into(),
    })
    .unwrap();
    let (event_id, deliveries) = orch
        .publish(ContentSummarizeEvent::NAME, payload)
        .await
        .unwrap();
    println!("  ✓ Event published — event_id: {event_id}");
    println!("  → fan-out triggered {} run(s)", deliveries.len());

    // Resolve the run(s) spawned by this event and await one of them
    // (mirrors the TS `event.runs()` + `run.wait()` pattern).
    let page = orch
        .list_runs(RunFilter {
            event_id: Some(event_id),
            ..Default::default()
        })
        .await
        .unwrap();
    let run = &page.items[0];
    let out = util::wait_for_output(&orch, run.id, Duration::from_secs(30)).await;
    println!(
        "  ✓ Event-spawned run completed: summary {}",
        out["summary_id"].as_str().unwrap()
    );

    // ── Demo 3: ctx.call note ─────────────────────────────────────────────
    println!("\n═══ Demo 3: Workflow Invocation (ctx.call) ═══");
    println!("→ summarize_content calls chat_completion internally");
    println!("  ✓ Centralized rate limiting (one GPT-4 workflow for all callers)");
    println!("  ✓ Full execution trace (both workflows appear as runs)");

    // ── Demo 4: recent runs ───────────────────────────────────────────────
    println!("\n═══ Demo 4: Recent Runs ═══");
    let page = orch
        .list_runs(RunFilter {
            limit: Some(5),
            ..Default::default()
        })
        .await
        .unwrap();
    println!("→ Found {} recent runs:", page.items.len());
    for run in &page.items {
        println!("  {:<22} {} ({})", run.workflow, run.id, run.status.label());
    }

    println!("\n✓ done");
}
