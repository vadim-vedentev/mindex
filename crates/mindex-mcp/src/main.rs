//! `mindex` MCP v2.x server binary (`stdio` & Streamable HTTP).

use anyhow::Result;
use clap::{Parser, Subcommand};
use mindex_mcp::{DEFAULT_HTTP_ADDR, MindexServer, serve_http};
use mindex_query::QueryEngine;
use mindex_store::{MemoryStore, StoreConfig};
use rmcp::{ServiceExt, transport::stdio};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "mindex", version, about = "Local Associative Memory Index MCP server")]
struct Cli {
    /// Directory storing SurrealKV & Tantivy files (defaults to XDG local data dir / mindex).
    #[arg(long, env = "MINDEX_DATA_DIR", global = true)]
    data_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run MCP v2.x server over stdio (default).
    Stdio,
    /// Run Streamable HTTP MCP v2.x server.
    Serve {
        #[arg(long, default_value = DEFAULT_HTTP_ADDR)]
        http: SocketAddr,
    },
}

fn resolve_data_dir(explicit: Option<PathBuf>) -> PathBuf {
    if let Some(dir) = explicit {
        return dir;
    }
    let cwd_local = PathBuf::from(".mindex");
    if cwd_local.is_dir() {
        return cwd_local;
    }
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("mindex")
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();

    let cli = Cli::parse();
    let data_dir = resolve_data_dir(cli.data_dir);
    let store = Arc::new(MemoryStore::open(StoreConfig::new(data_dir.clone())).await?);
    let query = Arc::new(QueryEngine::new(Arc::clone(&store)));
    let server = MindexServer::new(Arc::clone(&store), query);

    match cli.command.unwrap_or(Commands::Stdio) {
        Commands::Stdio => {
            let service = server.serve(stdio()).await?;
            service.waiting().await?;
        }
        Commands::Serve { http } => {
            let ct = CancellationToken::new();
            let ct_sig = ct.clone();
            tokio::spawn(async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    ct_sig.cancel();
                }
            });
            tracing::info!(addr = %http, data_dir = %data_dir.display(), "serving mindex over Streamable HTTP");
            serve_http(http, server, ct).await?;
        }
    }

    store.close().await?;
    Ok(())
}
