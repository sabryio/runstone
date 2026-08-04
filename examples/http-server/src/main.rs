mod bootstrap;
mod composition;
mod dto;
mod handlers;
mod server;

#[tokio::main]
async fn main() {
    let config = bootstrap::load_config();
    bootstrap::init_logging(&config);

    let state = composition::build_app(config.clone());
    let app = server::router(state);

    let addr = format!("{}:{}", config.host, config.port);
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    tracing::info!("workflow-engine listening on {}", addr);
    axum::serve(listener, app).await.unwrap();
}
