use crate::server::MindexServer;
use anyhow::{Context, Result, anyhow};
use mindex_query::QueryEngine;
use mindex_store::{MemoryStore, StoreConfig};
use rmcp::serve_server;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const LOCK_FILE_NAME: &str = "mindex.lock";
const SOCK_FILE_NAME: &str = "mindex.sock";

/// Metadata recorded inside `mindex.lock` while the Leader owns `<data_dir>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockMetadata {
    pub pid: u32,
    pub sock_path: String,
    pub proto_version: String,
}

/// Exclusive filesystem leadership handle keeping `mindex.lock` & `mindex.sock` clean on shutdown.
pub struct LeaderLease {
    _lock_file: File,
    sock_path: PathBuf,
}

impl Drop for LeaderLease {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.sock_path);
    }
}

/// Attempts non-blocking `flock`/`try_lock` leadership election on `<data_dir>/mindex.lock`.
pub fn try_acquire_leader_lock(data_dir: &Path) -> Result<Option<(LeaderLease, PathBuf)>> {
    std::fs::create_dir_all(data_dir)
        .with_context(|| format!("failed to create mindex data_dir {}", data_dir.display()))?;
    let lock_path = data_dir.join(LOCK_FILE_NAME);
    let sock_path = data_dir.join(SOCK_FILE_NAME);

    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .with_context(|| format!("failed to open lock file {}", lock_path.display()))?;

    match file.try_lock() {
        Ok(()) => {
            let meta = LockMetadata {
                pid: std::process::id(),
                sock_path: sock_path.display().to_string(),
                proto_version: "2026-07-28".to_owned(),
            };
            let serialized = serde_json::to_vec_pretty(&meta)?;
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            file.write_all(&serialized)?;
            let _ = file.sync_data();
            // Safe because we hold the exclusive flock on mindex.lock.
            let _ = std::fs::remove_file(&sock_path);
            Ok(Some((
                LeaderLease {
                    _lock_file: file,
                    sock_path: sock_path.clone(),
                },
                sock_path,
            )))
        }
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(err)) => {
            Err(err).with_context(|| format!("error locking {}", lock_path.display()))
        }
    }
}

/// Spawns a background UDS listener accepting Follower JSON-RPC streams and draining in-flight calls on shutdown.
pub fn spawn_uds_listener(
    sock_path: &Path,
    server: MindexServer,
    shutdown: CancellationToken,
) -> Result<JoinHandle<()>> {
    let listener = UnixListener::bind(sock_path)
        .with_context(|| format!("failed to bind Unix socket {}", sock_path.display()))?;

    let handle = tokio::spawn(async move {
        let mut active_clients: Vec<JoinHandle<()>> = Vec::new();
        loop {
            active_clients.retain(|h| !h.is_finished());
            tokio::select! {
                _ = shutdown.cancelled() => {
                    break;
                }
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, _)) => {
                            let srv = server.clone();
                            let client_shutdown = shutdown.clone();
                            let h = tokio::spawn(async move {
                                match serve_server(srv, tokio::io::split(stream)).await {
                                    Ok(running) => {
                                        let cancel_handle = running.cancellation_token();
                                        let wait_fut = running.waiting();
                                        tokio::pin!(wait_fut);
                                        tokio::select! {
                                            res = &mut wait_fut => {
                                                if let Err(err) = res {
                                                    tracing::debug!(error = %err, "UDS client ended with error");
                                                }
                                            }
                                            _ = client_shutdown.cancelled() => {
                                                cancel_handle.cancel();
                                                let _ = tokio::time::timeout(Duration::from_secs(2), wait_fut).await;
                                            }
                                        }
                                    }
                                    Err(err) => {
                                        tracing::debug!(error = %err, "failed to initialize UDS MCP server");
                                    }
                                }
                            });
                            active_clients.push(h);
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "UDS accept error");
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    }
                }
            }
        }
        for h in active_clients {
            let _ = tokio::time::timeout(Duration::from_secs(2), h).await;
        }
    });

    Ok(handle)
}

/// Runs `mindex stdio` using transparent UDS auto-broker leader election and failover.
pub async fn run_stdio_auto_broker(
    data_dir: PathBuf,
    linger_secs: u64,
    external_shutdown: CancellationToken,
) -> Result<()> {
    let (_lease_opt, stream_pair) =
        acquire_or_connect(&data_dir, external_shutdown.clone()).await?;

    match stream_pair {
        BrokerConnection::Leader {
            store,
            server,
            lease,
            uds_task,
            uds_shutdown,
        } => {
            tracing::debug!(data_dir = %data_dir.display(), "running mindex stdio as UDS Leader");
            let running = serve_server(server, rmcp::transport::stdio()).await?;
            let serve_cancel = running.cancellation_token();
            let wait_res = tokio::select! {
                res = running.waiting() => res,
                _ = external_shutdown.cancelled() => {
                    serve_cancel.cancel();
                    Ok(rmcp::service::QuitReason::Cancelled)
                }
            };
            if let Err(err) = wait_res {
                tracing::debug!(error = %err, "stdio Leader service exited");
            }
            if linger_secs > 0 {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(linger_secs)) => {}
                    _ = external_shutdown.cancelled() => {}
                }
            }
            uds_shutdown.cancel();
            let _ = uds_task.await;
            store.close().await?;
            drop(lease);
            Ok(())
        }
        BrokerConnection::Follower(initial_stream) => {
            tracing::debug!(data_dir = %data_dir.display(), "running mindex stdio as UDS Follower");
            run_follower_proxy(data_dir, initial_stream, linger_secs, external_shutdown).await
        }
    }
}

enum BrokerConnection {
    Leader {
        store: Arc<MemoryStore>,
        server: MindexServer,
        lease: LeaderLease,
        uds_task: JoinHandle<()>,
        uds_shutdown: CancellationToken,
    },
    Follower(UnixStream),
}

async fn start_leader(
    data_dir: &Path,
    lease: LeaderLease,
    sock_path: PathBuf,
) -> Result<BrokerConnection> {
    let store = Arc::new(MemoryStore::open(StoreConfig::new(data_dir.to_path_buf())).await?);
    let query = Arc::new(QueryEngine::new(Arc::clone(&store)));
    let server = MindexServer::new(Arc::clone(&store), query);
    let uds_shutdown = CancellationToken::new();
    let uds_task = spawn_uds_listener(&sock_path, server.clone(), uds_shutdown.clone())?;
    Ok(BrokerConnection::Leader {
        store,
        server,
        lease,
        uds_task,
        uds_shutdown,
    })
}

async fn acquire_or_connect(
    data_dir: &Path,
    shutdown: CancellationToken,
) -> Result<((), BrokerConnection)> {
    let sock_path = data_dir.join(SOCK_FILE_NAME);
    for attempt in 0..40_u32 {
        if shutdown.is_cancelled() {
            return Err(anyhow!("shutdown requested during broker startup"));
        }
        if let Some((lease, bound_sock)) = try_acquire_leader_lock(data_dir)? {
            let conn = start_leader(data_dir, lease, bound_sock).await?;
            return Ok(((), conn));
        }
        match UnixStream::connect(&sock_path).await {
            Ok(stream) => return Ok(((), BrokerConnection::Follower(stream))),
            Err(err) => {
                let backoff_ms = 10 + u64::from(attempt.min(8)) * 5;
                tracing::trace!(attempt, error = %err, "waiting for UDS leader socket");
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
        }
    }
    Err(anyhow!(
        "timed out racing UDS leader lock and connecting to {}",
        sock_path.display()
    ))
}

struct PromotedLeaderGuard {
    store: Arc<MemoryStore>,
    lease: LeaderLease,
    uds_task: JoinHandle<()>,
    uds_shutdown: CancellationToken,
    local_server_task: JoinHandle<()>,
    linger_secs: u64,
}

impl PromotedLeaderGuard {
    async fn shutdown(self) -> Result<()> {
        if self.linger_secs > 0 {
            tokio::time::sleep(Duration::from_secs(self.linger_secs)).await;
        }
        let _ = self.local_server_task.await;
        self.uds_shutdown.cancel();
        let _ = self.uds_task.await;
        self.store.close().await?;
        drop(self.lease);
        Ok(())
    }
}

enum BackendPipe {
    Uds(
        BufReader<tokio::net::unix::OwnedReadHalf>,
        tokio::net::unix::OwnedWriteHalf,
    ),
    Local(
        BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
        tokio::io::WriteHalf<tokio::io::DuplexStream>,
        PromotedLeaderGuard,
    ),
}

impl BackendPipe {
    async fn read_line(&mut self, buf: &mut String) -> std::io::Result<usize> {
        match self {
            Self::Uds(r, _) => r.read_line(buf).await,
            Self::Local(r, _, _) => r.read_line(buf).await,
        }
    }

    async fn write_line(&mut self, line: &str) -> std::io::Result<()> {
        match self {
            Self::Uds(_, w) => {
                w.write_all(line.as_bytes()).await?;
                w.write_all(b"\n").await?;
                w.flush().await
            }
            Self::Local(_, w, _) => {
                w.write_all(line.as_bytes()).await?;
                w.write_all(b"\n").await?;
                w.flush().await
            }
        }
    }

    async fn close(self) -> Result<()> {
        match self {
            Self::Uds(_, mut w) => {
                let _ = w.shutdown().await;
                Ok(())
            }
            Self::Local(_, mut w, guard) => {
                let _ = w.shutdown().await;
                guard.shutdown().await
            }
        }
    }
}

async fn run_follower_proxy(
    data_dir: PathBuf,
    initial_stream: UnixStream,
    linger_secs: u64,
    shutdown: CancellationToken,
) -> Result<()> {
    let (r, w) = initial_stream.into_split();
    let mut backend: Option<BackendPipe> = Some(BackendPipe::Uds(BufReader::new(r), w));
    let mut stdin_reader = BufReader::new(tokio::io::stdin());
    let mut stdout = tokio::io::stdout();

    let mut init_params: Option<Value> = None;
    let mut saw_initialized = false;
    let mut in_flight: Vec<(Value, String)> = Vec::new();
    let mut stdin_closed = false;
    let mut stdin_buf = String::new();
    let mut backend_buf = String::new();

    loop {
        if stdin_closed && in_flight.is_empty() {
            break;
        }

        stdin_buf.clear();
        backend_buf.clear();

        tokio::select! {
            _ = shutdown.cancelled() => {
                break;
            }
            read_res = stdin_reader.read_line(&mut stdin_buf), if !stdin_closed => {
                match read_res {
                    Ok(0) => {
                        stdin_closed = true;
                    }
                    Ok(_) => {
                        let trimmed = stdin_buf.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                            let method = parsed.get("method").and_then(Value::as_str);
                            if method == Some("initialize") {
                                init_params = parsed.get("params").cloned();
                            } else if method == Some("notifications/initialized") {
                                saw_initialized = true;
                            }
                            if let Some(id) = parsed.get("id").filter(|v| !v.is_null()) {
                                in_flight.push((id.clone(), trimmed.to_owned()));
                            }
                        }
                        if backend.is_none() {
                            backend = Some(
                                reconnect_or_promote(
                                    &data_dir,
                                    None,
                                    &init_params,
                                    saw_initialized,
                                    &in_flight,
                                    linger_secs,
                                    &shutdown,
                                )
                                .await?,
                            );
                        } else if let Some(ref mut pipe) = backend
                            && let Err(err) = pipe.write_line(trimmed).await
                        {
                            tracing::debug!(error = %err, "backend write failed; promoting or reconnecting");
                            let old = backend.take();
                            backend = Some(
                                reconnect_or_promote(
                                    &data_dir,
                                    old,
                                    &init_params,
                                    saw_initialized,
                                    &in_flight,
                                    linger_secs,
                                    &shutdown,
                                )
                                .await?,
                            );
                        }
                    }
                    Err(err) => return Err(err.into()),
                }
            }
            back_res = async {
                match backend.as_mut() {
                    Some(pipe) => pipe.read_line(&mut backend_buf).await,
                    None => std::future::pending().await,
                }
            }, if backend.is_some() => {
                match back_res {
                    Ok(0) => {
                        let old = backend.take();
                        if let Some(old_pipe) = old {
                            old_pipe.close().await?;
                        }
                        if in_flight.is_empty() {
                            // Lazy failover: remain disconnected until either stdin closes or next request arrives.
                            continue;
                        }
                        tracing::debug!("UDS leader disconnected with pending requests; promoting or reconnecting");
                        backend = Some(
                            reconnect_or_promote(
                                &data_dir,
                                None,
                                &init_params,
                                saw_initialized,
                                &in_flight,
                                linger_secs,
                                &shutdown,
                            )
                            .await?,
                        );
                    }
                    Ok(_) => {
                        let trimmed = backend_buf.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
                            && let Some(id) = parsed.get("id")
                        {
                            in_flight.retain(|(pending_id, _)| pending_id != id);
                        }
                        stdout.write_all(trimmed.as_bytes()).await?;
                        stdout.write_all(b"\n").await?;
                        stdout.flush().await?;
                    }
                    Err(err) => {
                        let old = backend.take();
                        if let Some(old_pipe) = old {
                            let _ = old_pipe.close().await;
                        }
                        if in_flight.is_empty() {
                            tracing::debug!(error = %err, "idle backend closed; deferring reconnect");
                            continue;
                        }
                        tracing::debug!(error = %err, "backend read error; reconnecting");
                        backend = Some(
                            reconnect_or_promote(
                                &data_dir,
                                None,
                                &init_params,
                                saw_initialized,
                                &in_flight,
                                linger_secs,
                                &shutdown,
                            )
                            .await?,
                        );
                    }
                }
            }
        }
    }

    stdout.flush().await?;
    if let Some(pipe) = backend {
        pipe.close().await?;
    }
    Ok(())
}

async fn reconnect_or_promote(
    data_dir: &Path,
    old_backend: Option<BackendPipe>,
    init_params: &Option<Value>,
    saw_initialized: bool,
    in_flight: &[(Value, String)],
    linger_secs: u64,
    shutdown: &CancellationToken,
) -> Result<BackendPipe> {
    if let Some(old) = old_backend {
        let _ = old.close().await;
    }

    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 0..8_u32 {
        match try_establish_failover_backend(
            data_dir,
            init_params,
            saw_initialized,
            in_flight,
            linger_secs,
            shutdown,
        )
        .await
        {
            Ok(pipe) => return Ok(pipe),
            Err(err) => {
                tracing::debug!(attempt, error = %err, "transient failover error; retrying");
                last_err = Some(err);
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow!("failed to reconnect or promote UDS broker")))
}

async fn try_establish_failover_backend(
    data_dir: &Path,
    init_params: &Option<Value>,
    saw_initialized: bool,
    in_flight: &[(Value, String)],
    linger_secs: u64,
    shutdown: &CancellationToken,
) -> Result<BackendPipe> {
    let (_, conn) = acquire_or_connect(data_dir, shutdown.clone()).await?;
    let mut next = match conn {
        BrokerConnection::Follower(stream) => {
            let (r, w) = stream.into_split();
            BackendPipe::Uds(BufReader::new(r), w)
        }
        BrokerConnection::Leader {
            store,
            server,
            lease,
            uds_task,
            uds_shutdown,
        } => {
            let (client_io, server_io) = tokio::io::duplex(65_536);
            let local_server_task = tokio::spawn(async move {
                match serve_server(server, tokio::io::split(server_io)).await {
                    Ok(running) => {
                        let _ = running.waiting().await;
                    }
                    Err(err) => {
                        tracing::debug!(error = %err, "promoted local MCP server error");
                    }
                }
            });
            let (cr, cw) = tokio::io::split(client_io);
            let guard = PromotedLeaderGuard {
                store,
                lease,
                uds_task,
                uds_shutdown,
                local_server_task,
                linger_secs,
            };
            BackendPipe::Local(BufReader::new(cr), cw, guard)
        }
    };

    if let Some(params) = init_params {
        let synthetic_id = "__mindex_failover_init__";
        let init_msg = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": synthetic_id,
            "method": "initialize",
            "params": params,
        }))?;
        if let Err(err) = next.write_line(&init_msg).await {
            let _ = next.close().await;
            return Err(err.into());
        }
        let mut resp_line = String::new();
        loop {
            resp_line.clear();
            let n = match next.read_line(&mut resp_line).await {
                Ok(n) => n,
                Err(err) => {
                    let _ = next.close().await;
                    return Err(err.into());
                }
            };
            if n == 0 {
                let _ = next.close().await;
                return Err(anyhow!("EOF while replaying initialize after failover"));
            }
            if let Ok(parsed) = serde_json::from_str::<Value>(resp_line.trim())
                && parsed.get("id").and_then(Value::as_str) == Some(synthetic_id)
            {
                break;
            }
        }
        if saw_initialized {
            let notif = serde_json::to_string(&json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized"
            }))?;
            if let Err(err) = next.write_line(&notif).await {
                let _ = next.close().await;
                return Err(err.into());
            }
        }
    }

    for (_, line) in in_flight {
        if let Err(err) = next.write_line(line).await {
            let _ = next.close().await;
            return Err(err.into());
        }
    }

    Ok(next)
}

/// Sends a single stateless `2026-07-28` MCP tool call over a local socket/stream (`mindex inspect`, `export`, etc.).
pub async fn call_tool_over_uds(
    data_dir: &Path,
    tool_name: &str,
    arguments: Value,
) -> Result<Value> {
    let sock_path = data_dir.join(SOCK_FILE_NAME);
    let stream = UnixStream::connect(&sock_path)
        .await
        .with_context(|| format!("failed to connect to {}", sock_path.display()))?;
    call_tool_over_rw(tokio::io::split(stream), tool_name, arguments).await
}

async fn call_tool_over_rw<R, W>(
    (read_half, mut write_half): (R, W),
    tool_name: &str,
    arguments: Value,
) -> Result<Value>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut reader = BufReader::new(read_half);
    let req = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {},
                "io.modelcontextprotocol/clientInfo": {
                    "name": "mindex-cli",
                    "version": env!("CARGO_PKG_VERSION")
                }
            },
            "name": tool_name,
            "arguments": arguments,
        }
    }))?;
    write_half.write_all(req.as_bytes()).await?;
    write_half.write_all(b"\n").await?;
    write_half.flush().await?;

    let mut resp_line = String::new();
    let n = reader.read_line(&mut resp_line).await?;
    if n == 0 {
        return Err(anyhow!("EOF waiting for tool response on UDS"));
    }
    let val: Value = serde_json::from_str(resp_line.trim())?;
    if let Some(err) = val.get("error") {
        return Err(anyhow!("MCP error from daemon: {err}"));
    }
    Ok(val["result"].clone())
}

/// Runs Streamable HTTP server while holding `mindex.lock` and also serving `mindex.sock` for local `stdio` sharing.
pub async fn run_http_leader(
    data_dir: PathBuf,
    addr: std::net::SocketAddr,
    shutdown: CancellationToken,
) -> Result<()> {
    let Some((lease, sock_path)) = try_acquire_leader_lock(&data_dir)? else {
        return Err(anyhow!(
            "another mindex leader already holds lock in {}",
            data_dir.display()
        ));
    };
    let store = Arc::new(MemoryStore::open(StoreConfig::new(data_dir.clone())).await?);
    let query = Arc::new(QueryEngine::new(Arc::clone(&store)));
    let server = MindexServer::new(Arc::clone(&store), query);

    let uds_shutdown = shutdown.child_token();
    let uds_task = spawn_uds_listener(&sock_path, server.clone(), uds_shutdown.clone())?;

    tracing::info!(
        addr = %addr,
        sock = %sock_path.display(),
        data_dir = %data_dir.display(),
        "serving mindex (Streamable HTTP + UDS broker)"
    );

    let http_res = crate::server::serve_http(addr, server, shutdown.clone()).await;
    uds_shutdown.cancel();
    let _ = uds_task.await;
    store.close().await?;
    drop(lease);
    http_res?;
    Ok(())
}
