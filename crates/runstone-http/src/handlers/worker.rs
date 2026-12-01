use crate::dto::{
    ApiWrap, CompleteRequest, LeaseResponse, RegisterWorkerRequest, RegisterWorkerResponse,
    parse_run_id,
};
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use runstone_core::{
    FetchRequest, FetchResponse, Orchestrator, Registry, RemoteHub, WorkflowError,
    WorkflowRegistration,
};
use std::sync::Arc;
use std::time::Duration;

pub async fn register_worker(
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
        // A name this hub does not own is a native Rust workflow. Attaching a
        // remote worker's event subscription to it would route events to a
        // handler that never asked for them — and leave the subscription
        // behind after the worker disconnects.
        if hub.is_owned(&sub.workflow) {
            registry.subscribe_remote(&sub.event, &sub.workflow);
        } else {
            tracing::warn!(
                event = %sub.event,
                workflow = %sub.workflow,
                "ignoring subscription for a workflow not registered by this worker"
            );
        }
    }

    tracing::info!(workflows = ?names, "worker registered workflows");
    Ok(Json(RegisterWorkerResponse { registered: names }))
}

pub async fn unregister_worker(
    State(hub): State<Arc<RemoteHub>>,
    State(registry): State<Registry>,
    Path(worker_id): Path<String>,
) -> StatusCode {
    let owned = hub.workflows_for_worker(&worker_id);
    hub.unregister_worker(&worker_id, &registry);
    for name in owned {
        // Only drop subscriptions once the workflow is truly gone; another
        // worker (or a native registration) may still serve it.
        if registry.get(&name).is_none() {
            registry.unsubscribe_remote(&name);
        }
    }
    StatusCode::NO_CONTENT
}

pub async fn lease(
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

pub async fn complete(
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

pub async fn execute_fetch(
    State(orch): State<Arc<Orchestrator>>,
    Path(run_id): Path<String>,
    Json(req): Json<FetchRequest>,
) -> Result<Json<FetchResponse>, ApiWrap<WorkflowError>> {
    let run_id = parse_run_id(&run_id)?;

    if let Some(Ok(cached)) = orch
        .get_step_result(run_id, &req.name)
        .await
        .map_err(ApiWrap)?
    {
        let response: FetchResponse = serde_json::from_value(cached)
            .map_err(|e| ApiWrap(WorkflowError::Internal(e.to_string())))?;
        return Ok(Json(response));
    }

    // Check the run before making an outbound request: a stale or bogus run id
    // must not cause arbitrary network traffic, and a terminal run can never
    // accept the checkpoint the response would be written as.
    let snapshot = orch.get_run(run_id).await.map_err(ApiWrap)?;
    if snapshot.status.is_terminal() {
        return Err(ApiWrap(WorkflowError::InvalidTransition {
            run_id,
            from: snapshot.status.label().to_string(),
            to: "checkpoint".to_string(),
        }));
    }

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

    let serialized = serde_json::to_value(&response)
        .map_err(|e| ApiWrap(WorkflowError::Internal(e.to_string())))?;
    orch.record_step(run_id, req.name, Ok(serialized))
        .await
        .map_err(ApiWrap)?;

    Ok(Json(response))
}
