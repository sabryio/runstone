//! `runstone` — starts the HTTP server.
//!
//! ```text
//! cargo install runstone     # installs this binary
//! runstone                   # 0.0.0.0:8080
//! RUNSTONE_PORT=9000 runstone
//! ```
//!
//! The binary is a thin shell over the library, exactly so that an embedding
//! application can do the same three things in its own `main`.

use runstone::http::{build_app, init_logging, load_config, serve};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = load_config()?;
    init_logging(&config);

    let addr = config.socket_addr();
    tracing::info!(%addr, "starting runstone");
    serve(build_app(), addr).await?;

    Ok(())
}
