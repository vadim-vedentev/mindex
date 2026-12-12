use crate::server::MindexServer;
use anyhow::{Context, Result, anyhow};
use futures::StreamExt;
use mindex_query::QueryEngine;
use mindex_store::{MemoryStore, StoreConfig};
use rmcp::serve_server;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{ErrorKind, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::codec::{FramedRead, LinesCodec, LinesCodecError};
use tokio_util::sync::CancellationToken;

const LOCK_FILE_NAME: &str = "mindex.lock";
const SOCK_FILE_NAME: &str = "mindex.sock";
const MAX_IPC_FRAME_BYTES: usize = 16 * 1024 * 1024;
const FAILOVER_INIT_TIMEOUT: Duration = Duration::from_secs(10);
const UDS_CLI_CALL_TIMEOUT: Duration = Duration::from_secs(30);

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
    sock_unlinked: bool,
}

impl LeaderLease {
    /// Removes `mindex.sock` eagerly before closing storage so late followers do not dial a closing daemon.
    pub fn unlink_socket(&mut self) {
        if !self.sock_unlinked {
            let _ = std::fs::remove_file(&self.sock_path);
            self.sock_unlinked = true;
        }
    }
}

impl Drop for LeaderLease {
    fn drop(&mut self) {
        self.unlink_socket();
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
                    sock_unlinked: false,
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

fn bind_uds_listener(sock_path: &Path) -> Result<UnixListener> {
    let listener = UnixListener::bind(sock_path)
        .with_context(|| format!("failed to bind Unix socket {}", sock_path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(sock_path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("failed to chmod Unix socket {}", sock_path.display()))?;
    }
    Ok(listener)
}

fn spawn_uds_listener_with_readiness(
    listener: UnixListener,
    ready_rx: watch::Receiver<Option<MindexServer>>,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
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
                            let mut rx = ready_rx.clone();
                            let client_shutdown = shutdown.clone();
                            let h = tokio::spawn(async move {
                                let server = {
                                    let existing = rx.borrow().clone();
                                    if let Some(s) = existing {
                                        s
                                    } else {
                                        tokio::select! {
                                            _ = client_shutdown.cancelled() => return,
                                            res = rx.wait_for(Option::is_some) => match res {
                                                Ok(guard) => match guard.as_ref() {
                                                    Some(s) => s.clone(),
                                                    None => return,
                                                },
                                                Err(_) => return,
                                            }
                                        }
                                    }
                                };

                                match serve_server(server, tokio::io::split(stream)).await {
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
                            tokio::select! {
                                _ = shutdown.cancelled() => break,
                                _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                            }
                        }
                    }
                }
            }
        }
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            futures::future::join_all(active_clients),
        )
        .await;
    })
}

/// Spawns a background UDS listener accepting Follower JSON-RPC streams and draining in-flight calls on shutdown.
pub fn spawn_uds_listener(
    sock_path: &Path,
    server: MindexServer,
    shutdown: CancellationToken,
) -> Result<JoinHandle<()>> {
    let listener = bind_uds_listener(sock_path)?;
    let (ready_tx, ready_rx) = watch::channel(Some(server));
    let task = spawn_uds_listener_with_readiness(listener, ready_rx, shutdown.clone());
    tokio::spawn(async move {
        shutdown.cancelled().await;
        drop(ready_tx);
    });
    Ok(task)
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
            mut lease,
            uds_task,
            uds_shutdown,
            ready_tx,
        } => {
            tracing::debug!(data_dir = %data_dir.display(), "running mindex stdio as UDS Leader");
            let running = serve_server(server, rmcp::transport::stdio()).await?;
            let serve_cancel = running.cancellation_token();
            let wait_fut = running.waiting();
            tokio::pin!(wait_fut);
            let wait_res = tokio::select! {
                res = &mut wait_fut => res,
                _ = external_shutdown.cancelled() => {
                    serve_cancel.cancel();
                    let _ = tokio::time::timeout(Duration::from_secs(2), wait_fut).await;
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
            // Unlink socket BEFORE draining active UDS clients so late followers stop dialing.
            lease.unlink_socket();
            uds_shutdown.cancel();
            let _ = uds_task.await;
            drop(ready_tx);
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
        ready_tx: watch::Sender<Option<MindexServer>>,
    },
    Follower(UnixStream),
}

async fn start_leader(
    data_dir: &Path,
    mut lease: LeaderLease,
    sock_path: PathBuf,
) -> Result<BrokerConnection> {
    // Bind mindex.sock immediately after acquiring flock so concurrent followers can connect
    // right away and await store readiness rather than failing with ConnectionRefused/NotFound.
    let uds_shutdown = CancellationToken::new();
    let listener = bind_uds_listener(&sock_path)?;
    let (ready_tx, ready_rx) = watch::channel(None);
    let uds_task = spawn_uds_listener_with_readiness(listener, ready_rx, uds_shutdown.clone());

    let store = match MemoryStore::open(StoreConfig::new(data_dir.to_path_buf())).await {
        Ok(s) => Arc::new(s),
        Err(err) => {
            drop(ready_tx);
            uds_shutdown.cancel();
            let _ = uds_task.await;
            lease.unlink_socket();
            return Err(err.into());
        }
    };
    let query = Arc::new(QueryEngine::new(Arc::clone(&store)));
    let server = MindexServer::new(Arc::clone(&store), query).with_allow_external_paths(true);
    let _ = ready_tx.send(Some(server.clone()));
    Ok(BrokerConnection::Leader {
        store,
        server,
        lease,
        uds_task,
        uds_shutdown,
        ready_tx,
    })
}

async fn sleep_or_cancel(dur: Duration, shutdown: &CancellationToken) -> Result<()> {
    tokio::select! {
        _ = shutdown.cancelled() => Err(anyhow!("shutdown requested")),
        _ = tokio::time::sleep(dur) => Ok(()),
    }
}

async fn acquire_or_connect(
    data_dir: &Path,
    shutdown: CancellationToken,
) -> Result<((), BrokerConnection)> {
    let sock_path = data_dir.join(SOCK_FILE_NAME);
    for attempt in 0..60_u32 {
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
                let base_ms = 10 + u64::from(attempt.min(8)) * 5;
                let jitter_ms = u64::from(std::process::id().wrapping_add(attempt) % 13);
                tracing::trace!(attempt, error = %err, "waiting for UDS leader socket");
                sleep_or_cancel(Duration::from_millis(base_ms + jitter_ms), &shutdown).await?;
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
    ready_tx: watch::Sender<Option<MindexServer>>,
    linger_secs: u64,
    shutdown: CancellationToken,
}

impl PromotedLeaderGuard {
    async fn shutdown(mut self) -> Result<()> {
        if self.linger_secs > 0 {
            let _ = sleep_or_cancel(Duration::from_secs(self.linger_secs), &self.shutdown).await;
        }
        self.lease.unlink_socket();
        let _ = tokio::time::timeout(Duration::from_secs(2), self.local_server_task).await;
        self.uds_shutdown.cancel();
        let _ = self.uds_task.await;
        drop(self.ready_tx);
        self.store.close().await?;
        drop(self.lease);
        Ok(())
    }
}

enum BackendPipe {
    Uds(
        FramedRead<tokio::net::unix::OwnedReadHalf, LinesCodec>,
        tokio::net::unix::OwnedWriteHalf,
    ),
    Local(
        FramedRead<tokio::io::ReadHalf<tokio::io::DuplexStream>, LinesCodec>,
        tokio::io::WriteHalf<tokio::io::DuplexStream>,
        PromotedLeaderGuard,
    ),
}

fn map_codec_err(err: LinesCodecError) -> std::io::Error {
    match err {
        LinesCodecError::MaxLineLengthExceeded => std::io::Error::new(
            ErrorKind::InvalidData,
            "IPC JSON-RPC line exceeded maximum frame length",
        ),
        LinesCodecError::Io(io_err) => io_err,
    }
}

impl BackendPipe {
    fn from_uds(stream: UnixStream) -> Self {
        let (r, w) = stream.into_split();
        Self::Uds(
            FramedRead::with_capacity(
                r,
                LinesCodec::new_with_max_length(MAX_IPC_FRAME_BYTES),
                8192,
            ),
            w,
        )
    }

    fn from_local(stream: tokio::io::DuplexStream, guard: PromotedLeaderGuard) -> Self {
        let (r, w) = tokio::io::split(stream);
        Self::Local(
            FramedRead::with_capacity(
                r,
                LinesCodec::new_with_max_length(MAX_IPC_FRAME_BYTES),
                8192,
            ),
            w,
            guard,
        )
    }

    async fn next_line(&mut self) -> std::io::Result<Option<String>> {
        match self {
            Self::Uds(r, _) => r.next().await.transpose().map_err(map_codec_err),
            Self::Local(r, _, _) => r.next().await.transpose().map_err(map_codec_err),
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
            Self::Uds(r, mut w) => {
                drop(r);
                let _ = w.shutdown().await;
                Ok(())
            }
            Self::Local(r, mut w, guard) => {
                drop(r);
                let _ = w.shutdown().await;
                guard.shutdown().await
            }
        }
    }
}

#[derive(Clone)]
struct InFlightRequest {
    id: Value,
    line: String,
    idempotent: bool,
    is_initialize: bool,
}

fn is_request_idempotent(parsed: &Value) -> bool {
    match parsed.get("method").and_then(Value::as_str) {
        Some("tools/call") => {
            let params = parsed.get("params");
            match params.and_then(|p| p.get("name")).and_then(Value::as_str) {
                Some("memory_remember" | "memory_link") => false,
                Some("memory_maintain") => {
                    let action = params
                        .and_then(|p| p.get("arguments"))
                        .and_then(|a| a.get("action"))
                        .and_then(Value::as_str);
                    !matches!(action, Some("import_jsonl" | "export_jsonl"))
                }
                _ => true,
            }
        }
        _ => true,
    }
}

async fn abort_non_idempotent_in_flight(
    in_flight: &mut Vec<InFlightRequest>,
    stdout: &mut tokio::io::Stdout,
) -> Result<()> {
    let mut kept = Vec::with_capacity(in_flight.len());
    for req in in_flight.drain(..) {
        if req.idempotent {
            kept.push(req);
        } else {
            let err_msg = serde_json::to_string(&json!({
                "jsonrpc": "2.0",
                "id": req.id,
                "error": {
                    "code": -32000,
                    "message": "UDS leader disconnected while non-idempotent request was in flight; re-check store before retrying",
                }
            }))?;
            stdout.write_all(err_msg.as_bytes()).await?;
            stdout.write_all(b"\n").await?;
        }
    }
    stdout.flush().await?;
    *in_flight = kept;
    Ok(())
}

async fn run_follower_proxy(
    data_dir: PathBuf,
    initial_stream: UnixStream,
    linger_secs: u64,
    shutdown: CancellationToken,
) -> Result<()> {
    let mut backend: Option<BackendPipe> = Some(BackendPipe::from_uds(initial_stream));
    let mut stdin_reader = FramedRead::with_capacity(
        tokio::io::stdin(),
        LinesCodec::new_with_max_length(MAX_IPC_FRAME_BYTES),
        8192,
    );
    let mut stdout = tokio::io::stdout();

    let mut init_params: Option<Value> = None;
    let mut saw_initialized = false;
    let mut in_flight: Vec<InFlightRequest> = Vec::new();
    let mut stdin_closed = false;

    loop {
        if stdin_closed && in_flight.is_empty() {
            break;
        }

        tokio::select! {
            _ = shutdown.cancelled() => {
                break;
            }
            read_res = stdin_reader.next(), if !stdin_closed => {
                match read_res {
                    None => {
                        stdin_closed = true;
                    }
                    Some(Err(err)) => return Err(map_codec_err(err).into()),
                    Some(Ok(line)) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let mut pending: Option<InFlightRequest> = None;
                        if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                            let method = parsed.get("method").and_then(Value::as_str);
                            if method == Some("initialize") {
                                init_params = parsed.get("params").cloned();
                            } else if method == Some("notifications/initialized") {
                                saw_initialized = true;
                            }
                            if method.is_some()
                                && let Some(id) = parsed.get("id").filter(|v| !v.is_null())
                            {
                                pending = Some(InFlightRequest {
                                    id: id.clone(),
                                    line: trimmed.to_owned(),
                                    idempotent: is_request_idempotent(&parsed),
                                    is_initialize: method == Some("initialize"),
                                });
                            }
                        }

                        if backend.is_none() {
                            let promoted = tokio::select! {
                                _ = shutdown.cancelled() => break,
                                res = reconnect_or_promote(
                                    &data_dir,
                                    None,
                                    &init_params,
                                    saw_initialized,
                                    &in_flight,
                                    linger_secs,
                                    &shutdown,
                                ) => res?,
                            };
                            backend = Some(promoted);
                        }

                        if let Some(ref mut pipe) = backend
                            && let Err(err) = pipe.write_line(trimmed).await
                        {
                            tracing::debug!(error = %err, "backend write failed; promoting or reconnecting");
                            let old = backend.take();
                            abort_non_idempotent_in_flight(&mut in_flight, &mut stdout).await?;
                            let mut next_pipe = tokio::select! {
                                _ = shutdown.cancelled() => break,
                                res = reconnect_or_promote(
                                    &data_dir,
                                    old,
                                    &init_params,
                                    saw_initialized,
                                    &in_flight,
                                    linger_secs,
                                    &shutdown,
                                ) => res?,
                            };
                            next_pipe.write_line(trimmed).await?;
                            backend = Some(next_pipe);
                        }

                        if let Some(req) = pending {
                            in_flight.push(req);
                        }
                    }
                }
            }
            back_res = async {
                match backend.as_mut() {
                    Some(pipe) => pipe.next_line().await,
                    None => std::future::pending().await,
                }
            }, if backend.is_some() => {
                match back_res {
                    Ok(None) => {
                        let old = backend.take();
                        if let Some(old_pipe) = old {
                            old_pipe.close().await?;
                        }
                        abort_non_idempotent_in_flight(&mut in_flight, &mut stdout).await?;
                        if in_flight.is_empty() {
                            // Lazy failover: remain disconnected until either stdin closes or next request arrives.
                            continue;
                        }
                        tracing::debug!("UDS leader disconnected with pending idempotent requests; promoting or reconnecting");
                        let promoted = tokio::select! {
                            _ = shutdown.cancelled() => break,
                            res = reconnect_or_promote(
                                &data_dir,
                                None,
                                &init_params,
                                saw_initialized,
                                &in_flight,
                                linger_secs,
                                &shutdown,
                            ) => res?,
                        };
                        backend = Some(promoted);
                    }
                    Ok(Some(line)) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
                            && let Some(id) = parsed.get("id")
                        {
                            in_flight.retain(|req| &req.id != id);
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
                        abort_non_idempotent_in_flight(&mut in_flight, &mut stdout).await?;
                        if in_flight.is_empty() {
                            tracing::debug!(error = %err, "idle backend closed; deferring reconnect");
                            continue;
                        }
                        tracing::debug!(error = %err, "backend read error; reconnecting");
                        let promoted = tokio::select! {
                            _ = shutdown.cancelled() => break,
                            res = reconnect_or_promote(
                                &data_dir,
                                None,
                                &init_params,
                                saw_initialized,
                                &in_flight,
                                linger_secs,
                                &shutdown,
                            ) => res?,
                        };
                        backend = Some(promoted);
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
    in_flight: &[InFlightRequest],
    linger_secs: u64,
    shutdown: &CancellationToken,
) -> Result<BackendPipe> {
    if let Some(old) = old_backend {
        let _ = old.close().await;
    }

    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 0..8_u32 {
        if shutdown.is_cancelled() {
            return Err(anyhow!("shutdown requested during failover"));
        }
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
                sleep_or_cancel(Duration::from_millis(15), shutdown).await?;
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow!("failed to reconnect or promote UDS broker")))
}

async fn try_establish_failover_backend(
    data_dir: &Path,
    init_params: &Option<Value>,
    saw_initialized: bool,
    in_flight: &[InFlightRequest],
    linger_secs: u64,
    shutdown: &CancellationToken,
) -> Result<BackendPipe> {
    let (_, conn) = acquire_or_connect(data_dir, shutdown.clone()).await?;
    let mut next = match conn {
        BrokerConnection::Follower(stream) => BackendPipe::from_uds(stream),
        BrokerConnection::Leader {
            store,
            server,
            lease,
            uds_task,
            uds_shutdown,
            ready_tx,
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
            let guard = PromotedLeaderGuard {
                store,
                lease,
                uds_task,
                uds_shutdown,
                local_server_task,
                ready_tx,
                linger_secs,
                shutdown: shutdown.clone(),
            };
            BackendPipe::from_local(client_io, guard)
        }
    };

    let init_already_in_flight = in_flight.iter().any(|r| r.is_initialize);
    if !init_already_in_flight && let Some(params) = init_params {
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
        let deadline = tokio::time::Instant::now() + FAILOVER_INIT_TIMEOUT;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                let _ = next.close().await;
                return Err(anyhow!("timed out replaying initialize after failover"));
            }
            let line_opt = tokio::select! {
                _ = shutdown.cancelled() => {
                    let _ = next.close().await;
                    return Err(anyhow!("shutdown requested while replaying initialize"));
                }
                res = tokio::time::timeout(remaining, next.next_line()) => match res {
                    Ok(Ok(v)) => v,
                    Ok(Err(err)) => {
                        let _ = next.close().await;
                        return Err(err.into());
                    }
                    Err(_) => {
                        let _ = next.close().await;
                        return Err(anyhow!("timed out replaying initialize after failover"));
                    }
                }
            };
            let Some(resp_line) = line_opt else {
                let _ = next.close().await;
                return Err(anyhow!("EOF while replaying initialize after failover"));
            };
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

    for req in in_flight.iter().filter(|r| r.idempotent) {
        if let Err(err) = next.write_line(&req.line).await {
            let _ = next.close().await;
            return Err(err.into());
        }
    }

    Ok(next)
}

async fn connect_uds_with_retry(data_dir: &Path) -> Result<UnixStream> {
    let sock_path = data_dir.join(SOCK_FILE_NAME);
    let mut last_err: Option<std::io::Error> = None;
    for attempt in 0..40_u32 {
        match UnixStream::connect(&sock_path).await {
            Ok(s) => return Ok(s),
            Err(err) => {
                let base_ms = 10 + u64::from(attempt.min(8)) * 5;
                let jitter_ms = u64::from(std::process::id().wrapping_add(attempt) % 11);
                last_err = Some(err);
                tokio::time::sleep(Duration::from_millis(base_ms + jitter_ms)).await;
            }
        }
    }
    Err(last_err
        .map(|e| anyhow!(e))
        .unwrap_or_else(|| anyhow!("connect retry exhausted")))
    .with_context(|| format!("failed to connect to {}", sock_path.display()))
}

/// Sends a single stateless `2026-07-28` MCP tool call over a local socket/stream (`mindex export`, etc.).
pub async fn call_tool_over_uds(
    data_dir: &Path,
    tool_name: &str,
    arguments: Value,
) -> Result<Value> {
    let mut results = call_tools_over_uds(data_dir, &[(tool_name, arguments)]).await?;
    results
        .pop()
        .ok_or_else(|| anyhow!("missing tool response on UDS"))
}

/// Sends a sequence of stateless `2026-07-28` MCP tool calls over one reused UDS connection
/// with bounded per-call timeouts (`mindex inspect`).
pub async fn call_tools_over_uds(data_dir: &Path, calls: &[(&str, Value)]) -> Result<Vec<Value>> {
    if calls.is_empty() {
        return Ok(Vec::new());
    }
    let stream = connect_uds_with_retry(data_dir).await?;
    call_tools_over_rw(tokio::io::split(stream), calls).await
}

async fn call_tools_over_rw<R, W>(
    (read_half, mut write_half): (R, W),
    calls: &[(&str, Value)],
) -> Result<Vec<Value>>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut reader = FramedRead::with_capacity(
        read_half,
        LinesCodec::new_with_max_length(MAX_IPC_FRAME_BYTES),
        8192,
    );
    let mut out = Vec::with_capacity(calls.len());
    for (idx, (tool_name, arguments)) in calls.iter().enumerate() {
        let req_id = (idx + 1) as u64;
        let req = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": req_id,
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

        let deadline = tokio::time::Instant::now() + UDS_CLI_CALL_TIMEOUT;
        let result = loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(anyhow!(
                    "timed out waiting for tool '{tool_name}' response on UDS"
                ));
            }
            let frame_opt = tokio::time::timeout(remaining, reader.next())
                .await
                .map_err(|_| anyhow!("timed out waiting for tool '{tool_name}' response on UDS"))?;
            let Some(frame) = frame_opt else {
                return Err(anyhow!(
                    "EOF waiting for tool '{tool_name}' response on UDS"
                ));
            };
            let resp_line = frame.map_err(map_codec_err)?;
            let trimmed = resp_line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let val: Value = serde_json::from_str(trimmed)?;
            if val.get("id") != Some(&json!(req_id)) {
                continue;
            }
            if let Some(err) = val.get("error") {
                return Err(anyhow!("MCP error from daemon: {err}"));
            }
            break val["result"].clone();
        };
        out.push(result);
    }
    Ok(out)
}

/// Runs Streamable HTTP server while holding `mindex.lock` and also serving `mindex.sock` for local `stdio` sharing.
pub async fn run_http_leader(
    data_dir: PathBuf,
    addr: std::net::SocketAddr,
    shutdown: CancellationToken,
) -> Result<()> {
    let Some((mut lease, sock_path)) = try_acquire_leader_lock(&data_dir)? else {
        return Err(anyhow!(
            "another mindex leader already holds lock in {}",
            data_dir.display()
        ));
    };

    let uds_shutdown = shutdown.child_token();
    let listener = bind_uds_listener(&sock_path)?;
    let (ready_tx, ready_rx) = watch::channel(None);
    let uds_task = spawn_uds_listener_with_readiness(listener, ready_rx, uds_shutdown.clone());

    let store = match MemoryStore::open(StoreConfig::new(data_dir.clone())).await {
        Ok(s) => Arc::new(s),
        Err(err) => {
            drop(ready_tx);
            uds_shutdown.cancel();
            let _ = uds_task.await;
            lease.unlink_socket();
            return Err(err.into());
        }
    };
    let query = Arc::new(QueryEngine::new(Arc::clone(&store)));
    // HTTP server isolates paths inside data_dir; local UDS CLI connections allow arbitrary paths.
    let http_server = MindexServer::new(Arc::clone(&store), query);
    let uds_server = http_server.clone().with_allow_external_paths(true);
    let _ = ready_tx.send(Some(uds_server));

    tracing::info!(
        addr = %addr,
        sock = %sock_path.display(),
        data_dir = %data_dir.display(),
        "serving mindex (Streamable HTTP + UDS broker)"
    );

    let http_res = crate::server::serve_http(addr, http_server, shutdown.clone()).await;
    lease.unlink_socket();
    uds_shutdown.cancel();
    let _ = uds_task.await;
    drop(ready_tx);
    store.close().await?;
    drop(lease);
    http_res?;
    Ok(())
}
