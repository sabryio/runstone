use axum::extract::{FromRef, Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive};
use axum::response::{IntoResponse, Response, Sse};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures::stream::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use workflow_engine::{
    AdminClient, EventSubscriber, FetchRequest, FetchResponse, Orchestrator, Registry, RemoteHub,
    RunFilter, RunId, WorkflowError, WorkflowRegistration,
};

#[derive(Clone)]
pub struct AppState {
    pub orchestrator: Arc<Orchestrator>,
    pub remote: Arc<RemoteHub>,
    pub registry: Registry,
    pub event_bus: Arc<dyn EventSubscriber>,
    pub realtime_bus: Arc<dyn workflow_engine::RealtimeBus>,
}

impl FromRef<AppState> for Arc<Orchestrator> {
    fn from_ref(state: &AppState) -> Self {
        state.orchestrator.clone()
    }
}

impl FromRef<AppState> for Arc<RemoteHub> {
    fn from_ref(state: &AppState) -> Self {
        state.remote.clone()
    }
}

impl FromRef<AppState> for Registry {
    fn from_ref(state: &AppState) -> Self {
        state.registry.clone()
    }
}

impl FromRef<AppState> for Arc<dyn EventSubscriber> {
    fn from_ref(state: &AppState) -> Self {
        state.event_bus.clone()
    }
}

impl FromRef<AppState> for Arc<dyn workflow_engine::RealtimeBus> {
    fn from_ref(state: &AppState) -> Self {
        state.realtime_bus.clone()
    }
}

pub fn router(
    orchestrator: Arc<Orchestrator>,
    remote: Arc<RemoteHub>,
    registry: Registry,
    event_bus: Arc<dyn EventSubscriber>,
    realtime_bus: Arc<dyn workflow_engine::RealtimeBus>,
) -> Router {
    let state = AppState {
        orchestrator,
        remote,
        registry,
        event_bus,
        realtime_bus,
    };
    Router::new()
        .route("/trigger/:workflow", post(trigger))
        .route("/schedule/:workflow", post(schedule))
        .route("/publish/*event", post(publish))
        .route("/runs", get(list_runs))
        .route("/runs/:id", get(get_run))
        .route("/runs/:id/history", get(history))
        .route("/runs/:id/steps", post(write_step))
        .route("/runs/:id/cancel", post(cancel))
        .route("/runs/:id/retry", post(retry))
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .route("/channels/:channel/subscribe", get(subscribe_channel))
        .route("/internal/lease/:workflow", get(lease))
        .route("/internal/complete/:run_id", post(complete))
        .route("/internal/events/*event_name", get(wait_event))
        .route("/internal/realtime/publish", post(realtime_publish))
        .route("/internal/workers", post(register_worker))
        .route("/internal/fetch/:run_id", post(execute_fetch))
        .route("/internal/workers/:worker_id", delete(unregister_worker))
        .route("/admin/pause/:workflow", post(pause_workflow))
        .route("/admin/resume/:workflow", post(resume_workflow))
        .route("/admin/drain", post(drain))
        .route("/admin/dead-letters/:workflow", get(dead_letters))
        .route("/admin/dead-letters/:id/requeue", post(requeue_dead_letter))
        .with_state(state)
}

/// Uniform error shape every SDK deserializes the same way, regardless of
/// which WorkflowError variant caused it (mirrors the Rust error taxonomy).
#[derive(Serialize)]
struct ApiError {
    error: String,
    message: String,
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
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        };
        let body = ApiError {
            error: kind.to_string(),
            message: self.0.to_string(),
        };
        (status, Json(body)).into_response()
    }
}

struct ApiWrap<T>(T);
type ApiResult<T> = Result<Json<T>, ApiWrap<WorkflowError>>;

#[derive(Deserialize)]
struct TriggerRequest {
    input: serde_json::Value,
    idempotency_key: Option<String>,
}

#[derive(Serialize)]
struct TriggerResponse {
    run_id: RunId,
}

async fn trigger(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
    Json(req): Json<TriggerRequest>,
) -> ApiResult<TriggerResponse> {
    let run_id = match req.idempotency_key {
        Some(key) => orch.trigger_idempotent(&key, &workflow, req.input).await,
        None => orch.trigger(&workflow, req.input).await,
    }
    .map_err(ApiWrap)?;
    Ok(Json(TriggerResponse { run_id }))
}

#[derive(Deserialize)]
struct PublishRequest {
    payload: serde_json::Value,
    correlation_id: Option<String>,
}

#[derive(Serialize)]
struct PublishResponse {
    event_id: RunId,
}

async fn publish(
    State(orch): State<Arc<Orchestrator>>,
    Path(event): Path<String>,
    Json(req): Json<PublishRequest>,
) -> Result<Json<PublishResponse>, ApiWrap<WorkflowError>> {
    let event_id = orch
        .publish_correlated(&event, req.correlation_id.as_deref(), req.payload)
        .await
        .map_err(ApiWrap)?;
    Ok(Json(PublishResponse { event_id }))
}

#[derive(Deserialize)]
struct ScheduleRequest {
    input: serde_json::Value,
    at: chrono::DateTime<chrono::Utc>,
}

async fn schedule(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
    Json(req): Json<ScheduleRequest>,
) -> ApiResult<TriggerResponse> {
    let run_id = orch
        .schedule(&workflow, req.input, req.at)
        .await
        .map_err(ApiWrap)?;
    Ok(Json(TriggerResponse { run_id }))
}

async fn metrics(
    State(orch): State<Arc<Orchestrator>>,
) -> ApiResult<workflow_engine::EngineMetrics> {
    Ok(Json(orch.metrics().await.map_err(ApiWrap)?))
}

async fn pause_workflow(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
) -> StatusCode {
    AdminClient::new(orch).pause_workflow(&workflow);
    StatusCode::NO_CONTENT
}

async fn resume_workflow(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
) -> StatusCode {
    AdminClient::new(orch).resume_workflow(&workflow);
    StatusCode::NO_CONTENT
}

#[derive(Deserialize)]
struct DrainRequest {
    timeout_ms: u64,
}

async fn drain(
    State(orch): State<Arc<Orchestrator>>,
    Json(req): Json<DrainRequest>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    AdminClient::new(orch)
        .drain(Duration::from_millis(req.timeout_ms))
        .await
        .map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn dead_letters(
    State(orch): State<Arc<Orchestrator>>,
    Path(workflow): Path<String>,
) -> ApiResult<Vec<workflow_engine::RunSnapshot>> {
    let items = AdminClient::new(orch)
        .dead_letters(&workflow)
        .await
        .map_err(ApiWrap)?;
    Ok(Json(items))
}

async fn requeue_dead_letter(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let id = parse_run_id(&id)?;
    AdminClient::new(orch)
        .requeue_dead_letter(id)
        .await
        .map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct LeaseResponse {
    run_id: RunId,
    input: serde_json::Value,
}

/// Long-polls for the next pending run of `workflow`. Returns 204 if nothing
/// arrives within the poll window — the TS worker just calls again.
async fn lease(
    State(hub): State<Arc<RemoteHub>>,
    Path(workflow): Path<String>,
) -> Result<Response, ApiWrap<WorkflowError>> {
    let lease = hub
        .poll(&workflow, Duration::from_secs(25))
        .await
        .map_err(ApiWrap)?;
    Ok(match lease {
        Some(l) => Json(LeaseResponse {
            run_id: l.run_id,
            input: l.input,
        })
        .into_response(),
        None => StatusCode::NO_CONTENT.into_response(),
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CompleteRequest {
    Ok { output: serde_json::Value },
    Err { error: String },
}

async fn complete(
    State(hub): State<Arc<RemoteHub>>,
    Path(id): Path<String>,
    Json(req): Json<CompleteRequest>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let id = parse_run_id(&id)?;
    let result = match req {
        CompleteRequest::Ok { output } => Ok(output),
        CompleteRequest::Err { error } => Err(error),
    };
    hub.complete(id, result).map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_run(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
) -> ApiResult<workflow_engine::RunSnapshot> {
    let id = parse_run_id(&id)?;
    let snapshot = orch.get_run(id).await.map_err(ApiWrap)?;
    Ok(Json(snapshot))
}

#[derive(Deserialize)]
struct ListRunsQuery {
    workflow: Option<String>,
    event_id: Option<String>,
    limit: Option<u32>,
}

async fn list_runs(
    State(orch): State<Arc<Orchestrator>>,
    Query(q): Query<ListRunsQuery>,
) -> ApiResult<workflow_engine::Paginated<workflow_engine::RunSnapshot>> {
    let event_id = q
        .event_id
        .as_deref()
        .map(RunId::from_str)
        .transpose()
        .map_err(|_| {
            ApiWrap(WorkflowError::InvalidInput {
                workflow: "*".to_string(),
                reason: "invalid event_id format".to_string(),
            })
        })?;
    let filter = RunFilter {
        workflow: q.workflow,
        event_id,
        limit: q.limit,
        ..Default::default()
    };
    let page = orch.list_runs(filter).await.map_err(ApiWrap)?;
    Ok(Json(page))
}

async fn history(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
) -> ApiResult<Vec<workflow_engine::StepRecord>> {
    let id = parse_run_id(&id)?;
    let records = orch.history(id).await.map_err(ApiWrap)?;
    Ok(Json(records))
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum StepResultBody {
    Ok(serde_json::Value),
    Err(String),
}

#[derive(Deserialize)]
struct WriteStepRequest {
    name: String,
    result: StepResultBody,
}

/// Called by a remote worker (e.g. TypeScript) to persist a step result.
/// Enables replay-on-crash: if the worker restarts mid-run, completed steps
/// are skipped and execution resumes from the first un-checkpointed step.
async fn write_step(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
    Json(req): Json<WriteStepRequest>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let run_id = parse_run_id(&id)?;
    let result = match req.result {
        StepResultBody::Ok(v) => Ok(v),
        StepResultBody::Err(e) => Err(e),
    };
    orch.record_step(run_id, req.name, result)
        .await
        .map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn cancel(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let id = parse_run_id(&id)?;
    orch.cancel(id).await.map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn retry(
    State(orch): State<Arc<Orchestrator>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let id = parse_run_id(&id)?;
    orch.retry(id).await.map_err(ApiWrap)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    workflows: Vec<String>,
}

async fn health(State(orch): State<Arc<Orchestrator>>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        workflows: orch.registered_workflows(),
    })
}

// ── Worker registration ───────────────────────────────────────────────────────

#[derive(Deserialize)]
struct SubscriptionEntry {
    event: String,
    workflow: String,
}

#[derive(Deserialize)]
struct WorkflowEntry {
    name: String,
    /// Maps to `WorkflowConfig::concurrency_limit` — limits how many runs of
    /// this workflow execute simultaneously (mirrors Inngest's `concurrency`).
    concurrency_limit: Option<u32>,
}

#[derive(Deserialize)]
struct RegisterWorkerRequest {
    worker_id: String,
    workflows: Vec<WorkflowEntry>,
    #[serde(default)]
    subscriptions: Vec<SubscriptionEntry>,
}

#[derive(Serialize)]
struct RegisterWorkerResponse {
    registered: Vec<String>,
}

/// Called by a worker on startup to announce the workflows it can execute.
/// Dynamically registers each workflow as a RemoteWorkflow in the engine —
/// no Rust code changes or server restarts needed to add new workflows.
async fn register_worker(
    State(hub): State<Arc<RemoteHub>>,
    State(registry): State<Registry>,
    Json(req): Json<RegisterWorkerRequest>,
) -> Result<Json<RegisterWorkerResponse>, ApiWrap<WorkflowError>> {
    let names: Vec<String> = req.workflows.iter().map(|w| w.name.clone()).collect();
    let registrations: Vec<WorkflowRegistration> = req
        .workflows
        .into_iter()
        .map(|w| WorkflowRegistration {
            name: w.name,
            concurrency_limit: w.concurrency_limit,
        })
        .collect();
    hub.register_worker(req.worker_id, registrations, &registry);
    for sub in &req.subscriptions {
        registry.subscribe_remote(&sub.event, &sub.workflow);
    }
    tracing::info!(workflows = ?names, "worker registered workflows");
    Ok(Json(RegisterWorkerResponse { registered: names }))
}

/// Called by a worker on graceful shutdown to deregister its workflows.
/// If no other worker covers a workflow, it is removed from the registry
/// and its event subscriptions are cleaned up.
async fn unregister_worker(
    State(hub): State<Arc<RemoteHub>>,
    State(registry): State<Registry>,
    Path(worker_id): Path<String>,
) -> StatusCode {
    // Collect the workflow names this worker owns before the hub removes them,
    // so we can clean up their subscriptions afterward.
    let owned = hub.workflows_for_worker(&worker_id);
    hub.unregister_worker(&worker_id, &registry);
    // Remove subscriptions only for workflows that are now fully unregistered
    // (i.e. no other worker still covers them).
    for name in owned {
        if registry.get(&name).is_none() {
            registry.unsubscribe_remote(&name);
        }
    }
    StatusCode::NO_CONTENT
}

// ── Event long-poll (waitForEvent) ───────────────────────────────────────────

#[derive(Deserialize)]
struct WaitEventQuery {
    correlation_id: String,
    timeout_ms: Option<u64>,
}

#[derive(Serialize)]
struct WaitEventResponse {
    payload: serde_json::Value,
}

/// Long-polls until an event matching `event_name` and `correlation_id` arrives,
/// or the timeout elapses. Returns 200 + payload on arrival, 204 on timeout.
/// Used by TypeScript workers to implement `ctx.waitForEvent`.
async fn wait_event(
    State(bus): State<Arc<dyn EventSubscriber>>,
    Path(event_name): Path<String>,
    Query(q): Query<WaitEventQuery>,
) -> Result<Response, ApiWrap<WorkflowError>> {
    use futures::StreamExt as _;
    let timeout = Duration::from_millis(q.timeout_ms.unwrap_or(25_000));
    let mut stream = bus
        .subscribe(&event_name, Some(&q.correlation_id))
        .await
        .map_err(ApiWrap)?;
    match tokio::time::timeout(timeout, stream.next()).await {
        Ok(Some(payload)) => Ok(Json(WaitEventResponse { payload }).into_response()),
        _ => Ok(StatusCode::NO_CONTENT.into_response()),
    }
}

fn parse_run_id(raw: &str) -> Result<RunId, ApiWrap<WorkflowError>> {
    RunId::from_str(raw).map_err(|_| {
        ApiWrap(WorkflowError::InvalidInput {
            workflow: "*".to_string(),
            reason: format!("'{raw}' is not a valid run id"),
        })
    })
}

// ── Durable HTTP fetch (ctx.fetch) ───────────────────────────────────────────

/// Executes an outbound HTTP request on behalf of a TypeScript worker using
/// Rust/reqwest, then checkpoints the response as a step result.
///
/// On replay (worker restart or retry), the cached response is returned
/// immediately without re-executing the request — identical semantics to
/// Inngest's `step.fetch`.
///
/// Called by the TypeScript worker runtime when `ctx.fetch(name, url, init?)`
/// is used inside a workflow handler.
async fn execute_fetch(
    State(orch): State<Arc<Orchestrator>>,
    Path(run_id): Path<String>,
    Json(req): Json<FetchRequest>,
) -> Result<Json<FetchResponse>, ApiWrap<WorkflowError>> {
    let run_id = parse_run_id(&run_id)?;

    // Replay: if this step was already executed, return the cached response
    // without making another outbound request.
    if let Some(Ok(cached)) = orch
        .get_step_result(run_id, &req.name)
        .await
        .map_err(ApiWrap)?
    {
        let response: FetchResponse = serde_json::from_value(cached)
            .map_err(|e| ApiWrap(WorkflowError::Internal(e.to_string())))?;
        return Ok(Json(response));
    }

    // Execute outbound request via reqwest — Rust async I/O, not the JS worker.
    let client = reqwest::Client::new();
    let method: reqwest::Method = req.method.parse().map_err(|_| {
        ApiWrap(WorkflowError::InvalidInput {
            workflow: "*".into(),
            reason: format!("invalid HTTP method: {}", req.method),
        })
    })?;
    let mut builder = client
        .request(method, &req.url)
        .timeout(Duration::from_millis(req.timeout_ms));
    for (key, value) in &req.headers {
        builder = builder.header(key, value);
    }
    if let Some(body) = req.body {
        builder = builder.body(body);
    }

    let resp = builder.send().await.map_err(|e| {
        ApiWrap(WorkflowError::Internal(format!(
            "ctx.fetch request failed: {e}"
        )))
    })?;

    let status = resp.status().as_u16();
    let ok = (200..300).contains(&(status as u32));
    let headers: std::collections::HashMap<String, String> = resp
        .headers()
        .iter()
        .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.to_string(), v.to_string())))
        .collect();
    let body = resp.text().await.map_err(|e| {
        ApiWrap(WorkflowError::Internal(format!(
            "ctx.fetch failed reading response body: {e}"
        )))
    })?;

    let response = FetchResponse {
        status,
        ok,
        headers,
        body,
    };

    // Checkpoint — on retry the cached result is served above.
    let serialized = serde_json::to_value(&response)
        .map_err(|e| ApiWrap(WorkflowError::Internal(e.to_string())))?;
    orch.record_step(run_id, req.name, Ok(serialized))
        .await
        .map_err(ApiWrap)?;

    Ok(Json(response))
}

// ── Realtime SSE subscription ────────────────────────────────────────────────

#[derive(Deserialize)]
struct RealtimePublishRequest {
    channel: String,
    topic: String,
    run_id: String,
    message: serde_json::Value,
}

/// Called by TypeScript workers to publish realtime updates via the engine's RealtimeBus.
/// POST /internal/realtime/publish
async fn realtime_publish(
    State(realtime_bus): State<Arc<dyn workflow_engine::RealtimeBus>>,
    Json(req): Json<RealtimePublishRequest>,
) -> Result<StatusCode, ApiWrap<WorkflowError>> {
    let run_id = RunId::from_str(&req.run_id).map_err(|_| {
        ApiWrap(WorkflowError::InvalidInput {
            workflow: "*".to_string(),
            reason: format!("invalid run_id: {}", req.run_id),
        })
    })?;

    realtime_bus
        .publish(&req.channel, &req.topic, Some(run_id), req.message)
        .await
        .map_err(ApiWrap)?;

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct SubscribeQuery {
    topics: String,
    run_id: Option<String>,
}

/// SSE endpoint for subscribing to realtime channel updates.
/// GET /channels/:channel/subscribe?topics=progress,completed&run_id=xxx
async fn subscribe_channel(
    State(realtime_bus): State<Arc<dyn workflow_engine::RealtimeBus>>,
    Path(channel): Path<String>,
    Query(params): Query<SubscribeQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiWrap<WorkflowError>> {
    let topics: Vec<&str> = params.topics.split(',').map(|s| s.trim()).collect();

    let filter = params
        .run_id
        .as_deref()
        .map(RunId::from_str)
        .transpose()
        .map_err(|_| {
            ApiWrap(WorkflowError::InvalidInput {
                workflow: "*".to_string(),
                reason: "invalid run_id format".to_string(),
            })
        })?
        .map(|run_id| workflow_engine::ChannelFilter {
            run_id: Some(run_id),
        });

    let stream = realtime_bus
        .subscribe(&channel, &topics, filter)
        .await
        .map_err(ApiWrap)?;

    let sse_stream = stream.map(|msg| {
        let json = serde_json::to_string(&msg).unwrap_or_else(|_| "{}".to_string());
        Ok(Event::default().data(json))
    });

    Ok(Sse::new(sse_stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}
