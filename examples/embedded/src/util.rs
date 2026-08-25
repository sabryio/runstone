//! Shared helpers for the embedded examples.

use std::sync::Arc;
use std::time::{Duration, Instant};

use workflow_engine::{
    BroadcastRealtimeBus, MemoryEventBus, MemoryStateStore, Orchestrator, Registry, RunId,
    RunSnapshot, StepRecord,
};

/// Builds a fully in-memory engine — the embedded equivalent of
/// `cargo run -p http-server` plus `createWorker({ workflows })`.
///
/// There is no worker/client split in-process: registering workflows on the
/// registry IS the worker starting, and the returned Orchestrator IS the
/// client.
pub fn engine(registry: Registry) -> Arc<Orchestrator> {
    let store = MemoryStateStore::new();
    let bus = MemoryEventBus::new();
    let realtime = Arc::new(BroadcastRealtimeBus::new());
    Orchestrator::new(registry, store, bus.clone(), bus, realtime)
}

/// The equivalent of `run.wait({ timeoutMs })` — polls until the run reaches a
/// terminal state, then returns the completed output JSON.
/// Panics (demo-style) on failure or timeout.
pub async fn wait_for_output(orch: &Orchestrator, id: RunId, timeout: Duration) -> serde_json::Value {
    let snap = wait_for_run(orch, id, timeout).await;
    match snap.status {
        workflow_engine::RunStatus::Completed { output } => output,
        other => panic!("expected Completed for run {id}, got {}", other.label()),
    }
}

/// The equivalent of `run.wait({ timeoutMs })` — polls until the run reaches a
/// terminal state. Panics (demo-style) on failure or timeout.
pub async fn wait_for_run(orch: &Orchestrator, id: RunId, timeout: Duration) -> RunSnapshot {
    let deadline = Instant::now() + timeout;
    loop {
        let snap = orch.get_run(id).await.expect("run row exists");
        if snap.status.is_terminal() {
            match &snap.status {
                workflow_engine::RunStatus::Completed { .. } => return snap,
                workflow_engine::RunStatus::Failed { error } => {
                    panic!("run {id} failed: {error}");
                }
                _ => return snap,
            }
        }
        assert!(
            Instant::now() < deadline,
            "run {id} did not finish within {timeout:?} (status: {})",
            snap.status.label()
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

/// Polls until a workflow with the given name reaches Completed; returns its
/// snapshot. Mirrors the TS demos' "poll list_runs for handler" loops.
pub async fn wait_for_completed_workflow(
    orch: &Orchestrator,
    workflow: &str,
    timeout: Duration,
) -> RunSnapshot {
    let deadline = Instant::now() + timeout;
    loop {
        let page = orch
            .list_runs(workflow_engine::RunFilter {
                workflow: Some(workflow.to_string()),
                ..Default::default()
            })
            .await
            .expect("list runs");
        if let Some(snap) = page
            .items
            .into_iter()
            .find(|r| matches!(r.status, workflow_engine::RunStatus::Completed { .. }))
        {
            return snap;
        }
        assert!(Instant::now() < deadline, "'{workflow}' never completed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Shared step-history printer — mirrors the TS demos' history loops.
pub fn print_history(history: &[StepRecord]) {
    for step in history {
        let icon = if step.result.is_ok() { "✓" } else { "✗" };
        println!("  {icon} {}", step.name);
    }
}

/// History printer with timestamps.
pub fn print_history_timed(history: &[StepRecord]) {
    for step in history {
        let icon = if step.result.is_ok() { "✓" } else { "✗" };
        println!(
            "  {icon} {:<22} @ {}",
            step.name,
            step.recorded_at.format("%H:%M:%S")
        );
    }
}

/// Installs a tracing subscriber so `ctx.log(...)` output is visible.
/// (`ctx.log` emits `tracing::info!` — without a subscriber it goes nowhere.)
pub fn init_logging() {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

/// `Date.now()` equivalent.
pub fn now_millis() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis()
}

/// Tiny pseudo-random alphanumeric suffix (demos only — not crypto).
pub fn rand_suffix(len: usize) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .subsec_nanos() as u64
        ^ (std::process::id() as u64) << 32;
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    (0..len)
        .map(|i| ALPHABET[((nanos >> (i % 13 * 3)) as usize + i * 31) % ALPHABET.len()] as char)
        .collect()
}
