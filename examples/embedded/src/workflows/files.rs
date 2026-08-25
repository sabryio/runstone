//! Equivalent of `step-fetch/retrieve-text.workflow.ts`.
//!
//! The TS version offloads HTTP to the engine via `ctx.fetch` so responses are
//! checkpointed and replayed on retry. In-process, the equivalent is a plain
//! `reqwest` call INSIDE a named `ctx.step`: the step's result (status + body)
//! is the checkpoint, so a retry replays the cached response instead of
//! re-fetching — exactly `ctx.fetch`'s semantics, minus the wire hop.

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use workflow_engine::{Context, Workflow, WorkflowError};

// ── Event ──────────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct TextFileRetrieveEvent {
    pub url: String,
}

impl workflow_engine::Event for TextFileRetrieveEvent {
    const NAME: &'static str = "textFile/retrieve";
}

// ── Checkpointed HTTP helper ───────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchedResponse {
    pub status: u16,
    pub body: String,
}

/// Fetches `url` inside a named checkpointed step. On retry the cached
/// response is returned without another network call.
async fn fetch_step(ctx: &Context, name: &str, url: &str) -> Result<FetchedResponse, WorkflowError> {
    let url = url.to_string();
    ctx.step(name, move || async move {
        let resp = reqwest::get(&url)
            .await
            .map_err(|e| WorkflowError::Internal(format!("fetch {url} failed: {e}")))?;
        let status = resp.status().as_u16();
        let body = resp
            .text()
            .await
            .map_err(|e| WorkflowError::Internal(format!("read body failed: {e}")))?;
        Ok(FetchedResponse { status, body })
    })
    .await
}

// ── Single-file workflow ───────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct RetrieveTextInput {
    pub url: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RetrieveTextOutput {
    pub url: String,
    pub example_occurrences: Option<u64>,
    pub fetch_status: u16,
}

pub struct RetrieveTextFile;

impl Workflow for RetrieveTextFile {
    const NAME: &'static str = "retrieve_text_file";
    type Input = RetrieveTextInput;
    type Output = RetrieveTextOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            // Checkpointed fetch (the ctx.fetch analog).
            let response = fetch_step(&ctx, "fetch-file", &input.url).await?;

            // Downstream work replays the cached body.
            let occurrences: Option<u64> = ctx
                .step("extract-text", || async {
                    let count = response.body.to_lowercase().matches("example").count() as u64;
                    ctx.log(&format!("found {count} occurrences of \"example\""));
                    Ok(Some(count))
                })
                .await?;

            Ok(RetrieveTextOutput {
                url: input.url,
                example_occurrences: occurrences,
                fetch_status: response.status,
            })
        })
    }
}

// ── Parallel-file workflow ─────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct FileRef {
    pub id: String,
    pub url: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessFilesInput {
    pub files: Vec<FileRef>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FileResult {
    pub id: String,
    pub status: u16,
    pub ok: bool,
    pub body_length: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessFilesOutput {
    pub results: Vec<FileResult>,
}

pub struct ProcessFiles;

impl Workflow for ProcessFiles {
    const NAME: &'static str = "process_files";
    type Input = ProcessFilesInput;
    type Output = ProcessFilesOutput;

    fn config(&self) -> workflow_engine::WorkflowConfig {
        workflow_engine::WorkflowConfig {
            concurrency_limit: Some(10), // "At most 10 runs simultaneously"
            ..Default::default()
        }
    }

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            // All fetches dispatched CONCURRENTLY via try_join_all over
            // individually named checkpointed steps (`fetch-{id}`) — a retry
            // replays completed fetches from cache and re-runs only the rest.
            let fetch_futs = input.files.iter().map(|f| {
                let ctx = ctx.clone();
                let id = f.id.clone();
                let url = f.url.clone();
                async move {
                    let resp = fetch_step(&ctx, &format!("fetch-{id}"), &url).await?;
                    Ok::<_, WorkflowError>((id, f.url.clone(), resp))
                }
            });
            let fetched = futures::future::try_join_all(fetch_futs).await?;

            // Aggregate after all responses are (re)played.
            let results: Vec<FileResult> = ctx
                .step("process-files", || async {
                    let mut results = Vec::new();
                    for (id, _url, resp) in &fetched {
                        ctx.log(&format!(
                            "file {id}: status={} body={}b",
                            resp.status,
                            resp.body.len()
                        ));
                        results.push(FileResult {
                            id: id.clone(),
                            status: resp.status,
                            ok: (200..300).contains(&resp.status),
                            body_length: resp.body.len(),
                        });
                    }
                    Ok(results)
                })
                .await?;

            Ok(ProcessFilesOutput { results })
        })
    }
}
