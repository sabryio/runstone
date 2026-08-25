use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;
use workflow_engine::WorkflowError;

/// Uniform error shape every SDK deserializes the same way, regardless of
/// which WorkflowError variant caused it (mirrors the Rust error taxonomy).
#[derive(Serialize)]
pub struct ApiError {
    pub error: String,
    pub message: String,
}

pub struct ApiWrap<T>(pub T);

impl From<WorkflowError> for ApiWrap<WorkflowError> {
    fn from(err: WorkflowError) -> Self {
        ApiWrap(err)
    }
}

impl IntoResponse for ApiWrap<WorkflowError> {
    fn into_response(self) -> Response {
        let (status, kind) = match &self.0 {
            WorkflowError::NotFound { .. } => (StatusCode::NOT_FOUND, "not_found"),
            WorkflowError::UnknownWorkflow { .. } => (StatusCode::NOT_FOUND, "unknown_workflow"),
            WorkflowError::InvalidInput { .. } => (StatusCode::BAD_REQUEST, "invalid_input"),
            WorkflowError::ConcurrencyLimitReached { .. } => {
                (StatusCode::TOO_MANY_REQUESTS, "concurrency_limit")
            }
            WorkflowError::Cancelled { .. } => (StatusCode::CONFLICT, "cancelled"),
            WorkflowError::InvalidTransition { .. } => {
                (StatusCode::CONFLICT, "invalid_transition")
            }
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        };
        let body = ApiError {
            error: kind.to_string(),
            message: self.0.to_string(),
        };
        (status, Json(body)).into_response()
    }
}

pub type ApiResult<T> = Result<Json<T>, ApiWrap<WorkflowError>>;
