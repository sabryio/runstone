use crate::domain::types::{RunId, WorkflowError};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// SRP: pure enum describing where a run sits in its lifecycle. No behavior.
///
/// The legal transitions between these variants live in
/// [`RunStatus::can_transition_to`] and are enforced by every `StateStore`
/// adapter — see `STATE_MACHINES.md#run-lifecycle`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum RunStatus {
    Pending,
    Running,
    Completed { output: serde_json::Value },
    Failed { error: String },
    Cancelled,
}

/// Variant-only view of [`RunStatus`]: what a filter or a transition rule
/// needs, without the payload a terminal state carries.
///
/// Parsing is deliberately strict (`FromStr` rejects unknown labels) so a
/// typo'd `?status=` becomes a 400 at the edge instead of a silently empty
/// result set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatusKind {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl RunStatusKind {
    pub const ALL: [RunStatusKind; 5] = [
        RunStatusKind::Pending,
        RunStatusKind::Running,
        RunStatusKind::Completed,
        RunStatusKind::Failed,
        RunStatusKind::Cancelled,
    ];

    /// Stable snake_case label — identical to the wire value.
    pub fn as_str(&self) -> &'static str {
        match self {
            RunStatusKind::Pending => "pending",
            RunStatusKind::Running => "running",
            RunStatusKind::Completed => "completed",
            RunStatusKind::Failed => "failed",
            RunStatusKind::Cancelled => "cancelled",
        }
    }
}

impl std::fmt::Display for RunStatusKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for RunStatusKind {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "pending" => Ok(RunStatusKind::Pending),
            "running" => Ok(RunStatusKind::Running),
            "completed" => Ok(RunStatusKind::Completed),
            "failed" => Ok(RunStatusKind::Failed),
            "cancelled" => Ok(RunStatusKind::Cancelled),
            other => Err(format!(
                "unknown run status '{other}' (expected one of: pending, running, completed, failed, cancelled)"
            )),
        }
    }
}

impl RunStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            RunStatus::Completed { .. } | RunStatus::Failed { .. } | RunStatus::Cancelled
        )
    }

    pub fn kind(&self) -> RunStatusKind {
        match self {
            RunStatus::Pending => RunStatusKind::Pending,
            RunStatus::Running => RunStatusKind::Running,
            RunStatus::Completed { .. } => RunStatusKind::Completed,
            RunStatus::Failed { .. } => RunStatusKind::Failed,
            RunStatus::Cancelled => RunStatusKind::Cancelled,
        }
    }

    /// Stable snake_case label for logs and error messages.
    pub fn label(&self) -> &'static str {
        self.kind().as_str()
    }

    /// The run lifecycle, stated once instead of being implied by every caller:
    ///
    /// ```text
    /// Pending ──► Running ──► Completed
    ///    │           ├──────► Failed
    ///    │           └──────► Cancelled
    ///    ├──────────────────► Failed      (scheduled run aborted before it started)
    ///    └──────────────────► Cancelled   (cancelled while still queued)
    ///
    /// Completed | Failed | Cancelled ──► Running   (explicit restart: retry)
    /// ```
    ///
    /// Identical writes (`self == next`) are idempotent no-ops handled by
    /// `StateStore::set_status`; everything not listed here is rejected with
    /// `WorkflowError::InvalidTransition`, so a terminal result is never
    /// silently overwritten.
    pub fn can_transition_to(&self, next: &RunStatus) -> bool {
        use RunStatus::*;
        matches!(
            (self, next),
            (Pending, Running | Failed { .. } | Cancelled)
                | (Running, Completed { .. } | Failed { .. } | Cancelled)
                | (Completed { .. } | Failed { .. } | Cancelled, Running)
        )
    }

    /// Actions a client may still take on a run in this state — the same
    /// information as `can_transition_to`, expressed the way an API consumer
    /// (human or agent) needs it.
    pub fn allowed_actions(&self) -> &'static [&'static str] {
        match self.kind() {
            RunStatusKind::Pending | RunStatusKind::Running => &["cancel"],
            RunStatusKind::Completed | RunStatusKind::Failed | RunStatusKind::Cancelled => {
                &["retry"]
            }
        }
    }
}

/// Read-model returned by StateStore/RunReader and serialized straight over HTTP —
/// this is the wire contract both the Rust and TypeScript clients agree on.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunSnapshot {
    pub id: RunId,
    pub workflow: String,
    pub status: RunStatus,
    pub input: serde_json::Value,
    /// Set only for event-triggered runs; None for direct trigger() / schedule() calls.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<RunId>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepRecord {
    pub run_id: RunId,
    pub name: String,
    pub attempt: u32,
    pub result: Result<serde_json::Value, String>,
    pub recorded_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunFilter {
    pub workflow: Option<String>,
    /// Typed on purpose: a free-text status filter silently matched nothing
    /// when it was a `String`. Parse at the edge, compare variants here.
    pub status: Option<RunStatusKind>,
    pub since: Option<DateTime<Utc>>,
    pub event_id: Option<RunId>,
    pub limit: Option<u32>,
    /// Reserved for cursor pagination; adapters currently return
    /// `next_cursor: None`. Documented in `STATE_MACHINES.md` rather than
    /// silently ignored.
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Paginated<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineMetrics {
    pub pending: u64,
    pub running: u64,
    pub completed: u64,
    pub failed: u64,
    pub cancelled: u64,
}

pub type RunResult<T> = Result<T, WorkflowError>;

// ── System lifecycle event payloads ──────────────────────────────────────────

/// Outbound HTTP request submitted by a worker via `ctx.fetch()`.
/// The engine (Rust/reqwest) executes the request and checkpoints the response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchRequest {
    /// Step name — used as the checkpoint key for replay-on-crash.
    pub name: String,
    /// Target URL.
    pub url: String,
    /// HTTP method. Defaults to `"GET"`.
    #[serde(default = "fetch_default_method")]
    pub method: String,
    /// Request headers.
    #[serde(default)]
    pub headers: std::collections::HashMap<String, String>,
    /// Request body (UTF-8 text). `None` for GET/HEAD.
    pub body: Option<String>,
    /// Per-request timeout in milliseconds. Defaults to 30 000.
    #[serde(default = "fetch_default_timeout_ms")]
    pub timeout_ms: u64,
}

fn fetch_default_method() -> String {
    "GET".into()
}
fn fetch_default_timeout_ms() -> u64 {
    30_000
}

/// Serialized HTTP response returned to the worker and stored as a step checkpoint.
/// `.text()` and `.json()` on the TypeScript side are synchronous because the
/// body is already fully downloaded by the time the worker receives this.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchResponse {
    pub status: u16,
    /// `true` when `status` is in the 200–299 range.
    pub ok: bool,
    pub headers: std::collections::HashMap<String, String>,
    /// Response body as UTF-8 text.
    pub body: String,
}

/// whenever a run exhausts all retry attempts and transitions to Failed.
///
/// Any workflow can subscribe to this event via `on: workflowRunFailed` in the
/// TypeScript SDK — no Rust changes required. Mirrors Inngest's
/// `inngest/function.failed` pattern.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunFailedPayload {
    /// Error details from the exhausted run.
    pub error: RunFailedError,
    /// Name of the workflow that failed.
    pub workflow_id: String,
    /// ID of the specific run that failed.
    pub run_id: RunId,
    /// Original input that was passed to the failed run.
    pub input: serde_json::Value,
}

/// Error information carried inside [`RunFailedPayload`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunFailedError {
    pub message: String,
    /// Always `"WorkflowError"` for engine-level failures.
    pub name: String,
}

#[cfg(test)]
mod test {
    use super::*;

    fn all() -> Vec<RunStatus> {
        vec![
            RunStatus::Pending,
            RunStatus::Running,
            RunStatus::Completed {
                output: serde_json::json!(1),
            },
            RunStatus::Failed {
                error: "boom".into(),
            },
            RunStatus::Cancelled,
        ]
    }

    /// The transition table is the single source of truth: every pair is
    /// either explicitly allowed or explicitly rejected. Pinned so an
    /// accidental loosening (e.g. "any terminal → any") fails here first.
    #[test]
    fn transition_table_is_exact() {
        use RunStatus::*;
        let legal = |from: &RunStatus, to: &RunStatus| from.can_transition_to(to);

        assert!(legal(&Pending, &Running));
        assert!(legal(&Pending, &Cancelled));
        assert!(legal(&Pending, &Failed { error: "x".into() }));

        assert!(legal(
            &Running,
            &Completed {
                output: serde_json::json!(1)
            }
        ));
        assert!(legal(&Running, &Failed { error: "x".into() }));
        assert!(legal(&Running, &Cancelled));

        // Explicit restart only — never a silent overwrite.
        for terminal in [
            Completed {
                output: serde_json::json!(1),
            },
            Failed { error: "x".into() },
            Cancelled,
        ] {
            assert!(legal(&terminal, &Running), "restart from {terminal:?}");
            assert!(
                !legal(&terminal, &Cancelled),
                "terminal must not be overwritten: {terminal:?} → cancelled"
            );
            assert!(
                !legal(&terminal, &Failed { error: "y".into() }),
                "terminal must not be overwritten: {terminal:?} → failed"
            );
        }

        // Backwards and sideways moves are illegal.
        assert!(!legal(&Running, &Pending));
        assert!(!legal(
            &Completed {
                output: serde_json::json!(1)
            },
            &Pending
        ));
        assert!(!legal(
            &Pending,
            &Completed {
                output: serde_json::json!(1)
            }
        ));
    }

    /// Same-variant repeats are never "transitions" — `set_status` treats an
    /// identical write as an idempotent no-op instead.
    #[test]
    fn identical_status_is_not_a_transition() {
        for status in all() {
            assert!(
                !status.can_transition_to(&status),
                "{status:?} → itself must be a no-op, not a transition"
            );
        }
    }

    #[test]
    fn allowed_actions_follow_the_state() {
        assert_eq!(RunStatus::Pending.allowed_actions(), &["cancel"]);
        assert_eq!(RunStatus::Running.allowed_actions(), &["cancel"]);
        assert_eq!(
            RunStatus::Failed { error: "x".into() }.allowed_actions(),
            &["retry"]
        );
        assert_eq!(RunStatus::Cancelled.allowed_actions(), &["retry"]);
    }

    #[test]
    fn status_kind_round_trips_through_wire_labels() {
        for kind in RunStatusKind::ALL {
            assert_eq!(kind.to_string().parse::<RunStatusKind>(), Ok(kind));
            assert_eq!(
                serde_json::to_value(kind).unwrap(),
                serde_json::Value::String(kind.to_string())
            );
        }
        assert!("shipped".parse::<RunStatusKind>().is_err());
    }
}
