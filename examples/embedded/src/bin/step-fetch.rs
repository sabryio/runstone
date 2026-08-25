//! Step Fetch Example — embedded Rust equivalent of
//! `sdks/typescript/examples/step-fetch/index.ts`.
//!
//! Inngest's `step.fetch` makes the HTTP call from their infrastructure and
//! checkpoints the response. Here the checkpointed step performs the fetch
//! with reqwest directly: the step result (status + body) IS the checkpoint,
//! so a retry replays the cached response without another network call.
//!
//! Requires internet access (fetches httpbin.org + an example .txt file).
//!
//! Run:
//!   cargo run -p embedded-examples --bin step-fetch

use std::time::Duration;

use embedded_examples::util;
use embedded_examples::workflows::files::{ProcessFiles, RetrieveTextFile, TextFileRetrieveEvent};
use workflow_engine::{Event, Registry, RunFilter};

#[tokio::main]
async fn main() {
    util::init_logging();

    let mut registry = Registry::new();
    registry.register(RetrieveTextFile);
    registry.register(ProcessFiles);
    registry.subscribe(TextFileRetrieveEvent::NAME, "retrieve_text_file", |p| p);
    let orch = util::engine(registry);
    println!("✓ engine started in-process — retrieve_text_file + process_files registered\n");

    // ── Demo 1: single fetch (Inngest step.fetch equivalent) ──────────────
    println!("═══ Demo 1: Single Fetch (Inngest step.fetch equivalent) ═══\n");
    println!("→ Publishing textFile/retrieve event...");
    let payload = serde_json::to_value(TextFileRetrieveEvent {
        url: "https://example-files.online-convert.com/document/txt/example.txt".into(),
    })
    .unwrap();
    let (event_id, _deliveries) = orch
        .publish(TextFileRetrieveEvent::NAME, payload)
        .await
        .unwrap();
    println!("  event_id: {event_id}");

    let page = orch
        .list_runs(RunFilter {
            event_id: Some(event_id),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!page.items.is_empty(), "event spawned no run");
    let run_id = page.items[0].id;
    println!("  run_id:   {run_id}\n");
    println!("→ Waiting for workflow to complete (the checkpointed step fetches the file)...");

    let out = util::wait_for_output(&orch, run_id, Duration::from_secs(30)).await;
    println!("\n✓ Done!\n");
    println!("→ Output:");
    println!("  fetch_status:         {}", out["fetch_status"]);
    println!("  example_occurrences:  {}", out["example_occurrences"]);
    println!("  url:                  {}", out["url"].as_str().unwrap());

    let history = orch.history(run_id).await.unwrap();
    println!("\n→ Step trace:");
    util::print_history_timed(&history);

    // ── Demo 2: parallel fetches ──────────────────────────────────────────
    println!("\n═══ Demo 2: Parallel Fetches (Promise.all equivalent) ═══\n");
    println!("→ Triggering process_files with 3 parallel file fetches...");
    let parallel_run = orch
        .trigger(
            "process_files",
            serde_json::json!({
                "files": [
                    { "id": "file-1", "url": "https://httpbin.org/json" },
                    { "id": "file-2", "url": "https://httpbin.org/uuid" },
                    { "id": "file-3", "url": "https://httpbin.org/base64/SFRUUEJJTiBpcyBhd2Vzb21l" },
                ],
            }),
        )
        .await
        .unwrap();
    println!("  run_id: {parallel_run}\n");
    println!("→ All 3 requests dispatched concurrently, each under its own checkpoint...");

    let out = util::wait_for_output(&orch, parallel_run, Duration::from_secs(60)).await;
    println!("\n✓ Done!\n");
    println!("→ Results:");
    for r in out["results"].as_array().unwrap() {
        let ok = r["ok"].as_bool().unwrap();
        println!(
            "  {} {:<8} status={}  body={}b",
            if ok { "✓" } else { "✗" },
            r["id"].as_str().unwrap(),
            r["status"],
            r["body_length"]
        );
    }

    let history = orch.history(parallel_run).await.unwrap();
    println!("\n→ Step trace:");
    util::print_history_timed(&history);

    println!("\n→ Inngest vs This Engine:");
    println!("  Inngest                             This Engine (embedded)");
    println!("  ─────────────────────────────────   ────────────────────────────────────");
    println!("  step.fetch(url)                     ctx.step(name, || reqwest::get(url))");
    println!("  Response cached by their infra      Step result cached by StateStore");
    println!("  Retry replays cached response       Retry replays cached response");

    println!("\n✓ done");
}
