//! Equivalent of `csv-import/process-csv.workflow.ts` — an event-triggered
//! CSV import pipeline (`on: csvUploadedEvent` maps to
//! `registry.subscribe("imports/csv.uploaded", "process_csv", identity)`).

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use workflow_engine::{Context, Workflow, WorkflowError};

// ── Event definition (defineEvent equivalent) ──────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct CsvUploadedEvent {
    pub file: String,
    pub user_id: String,
}

impl workflow_engine::Event for CsvUploadedEvent {
    const NAME: &'static str = "imports/csv.uploaded";
}

// ── Mock processor ─────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CsvRow {
    id: String,
    name: String,
    email: String,
}

fn download_file(seed: u64) -> Vec<CsvRow> {
    // Deterministic pseudo-random count in 50..=99.
    let row_count = 50 + (seed % 50) as usize;
    (0..row_count)
        .map(|i| CsvRow {
            id: format!("row_{i}"),
            name: format!("User {i}"),
            email: format!("user{i}@example.com"),
        })
        .collect()
}

fn validate_rows(rows: &[CsvRow]) -> (Vec<CsvRow>, Vec<CsvRow>) {
    let (valid, invalid): (Vec<_>, Vec<_>) = rows
        .iter()
        .enumerate()
        .partition(|(i, _)| i % 31 != 0);
    (
        valid.into_iter().map(|(_, r)| r.clone()).collect(),
        invalid.into_iter().map(|(_, r)| r.clone()).collect(),
    )
}

// ── Workflow ───────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessCsvInput {
    pub file: String,
    pub user_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CsvImportOutput {
    pub status: String,
    pub processed_items: u32,
    pub failed_items: u32,
}

pub struct ProcessCsv;

impl Workflow for ProcessCsv {
    const NAME: &'static str = "process_csv";
    type Input = ProcessCsvInput;
    type Output = CsvImportOutput;

    fn run(
        &self,
        ctx: Context,
        input: Self::Input,
    ) -> BoxFuture<'static, Result<Self::Output, WorkflowError>> {
        Box::pin(async move {
            // Step 1: download + parse.
            let rows: Vec<CsvRow> = ctx
                .step("download-file", || async {
                    ctx.log(&format!("downloading CSV: {}", input.file));
                    Ok(download_file(crate::util::now_millis() as u64))
                })
                .await?;

            // Step 2: validate — separated so failures here don't re-download.
            let (valid, invalid): (Vec<CsvRow>, Vec<CsvRow>) = ctx
                .step("validate-rows", || async {
                    ctx.log(&format!("validating {} rows", rows.len()));
                    let (valid, invalid) = validate_rows(&rows);
                    Ok((valid, invalid))
                })
                .await?;

            // Step 3: bulk insert of valid rows.
            let valid_len = valid.len() as u32;
            let imported: u32 = ctx
                .step("import-rows", || async {
                    ctx.log(&format!("importing {valid_len} valid rows"));
                    Ok::<_, WorkflowError>(valid_len)
                })
                .await?;

            // Step 4: notify the uploader.
            ctx.step("notify-user", || async {
                ctx.log(&format!(
                    "notifying {} — import finished",
                    input.user_id
                ));
                Ok(())
            })
            .await?;

            Ok(CsvImportOutput {
                status: "success".into(),
                processed_items: imported,
                failed_items: invalid.len() as u32,
            })
        })
    }
}
