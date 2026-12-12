use crate::{prompts, resources, tools};
use axum::{
    Router,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use mindex_query::QueryEngine;
use mindex_store::MemoryStore;
use rmcp::{
    ErrorData as McpError, RoleServer, ServerHandler,
    model::{
        CacheScope, CallToolRequestParams, CallToolResponse, CancelTaskParams, DiscoverResult,
        GetPromptRequestParams, GetPromptResponse, GetTaskParams, GetTaskResult, Implementation,
        ListPromptsResult, ListResourceTemplatesResult, ListResourcesResult, ListToolsResult,
        PaginatedRequestParams, ProtocolVersion, ReadResourceRequestParams, ReadResourceResponse,
        ServerCapabilities, ServerConfig, UpdateTaskParams,
    },
    service::RequestContext,
    task_manager::TaskManager,
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    },
};
use std::borrow::Cow;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub const DEFAULT_HTTP_ADDR: &str = "127.0.0.1:8742";

/// Stateful backing handle shared across stateless MCP v2.x requests and transports.
#[derive(Clone)]
pub struct MindexServer {
    store: Arc<MemoryStore>,
    query: Arc<QueryEngine>,
    tasks: TaskManager,
    allow_external_paths: bool,
}

impl MindexServer {
    pub fn new(store: Arc<MemoryStore>, query: Arc<QueryEngine>) -> Self {
        Self {
            store,
            query,
            tasks: TaskManager::new(),
            allow_external_paths: false,
        }
    }

    #[must_use]
    pub fn with_allow_external_paths(mut self, allow: bool) -> Self {
        self.allow_external_paths = allow;
        self
    }

    #[must_use]
    pub fn allow_external_paths(&self) -> bool {
        self.allow_external_paths
    }

    #[must_use]
    pub fn store(&self) -> &Arc<MemoryStore> {
        &self.store
    }

    #[must_use]
    pub fn query(&self) -> &Arc<QueryEngine> {
        &self.query
    }

    #[must_use]
    pub fn tasks(&self) -> &TaskManager {
        &self.tasks
    }
}

impl ServerHandler for MindexServer {
    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(&[
            ProtocolVersion::V_2026_07_28,
            ProtocolVersion::V_2025_11_25,
            ProtocolVersion::V_2025_06_18,
            ProtocolVersion::V_2025_03_26,
        ])
    }

    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_resources()
            .enable_prompts()
            .enable_tasks()
            .build();
        ServerConfig::new(capabilities)
            .with_protocol_version(ProtocolVersion::V_2026_07_28)
            .with_server_info(Implementation::new("mindex", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "Memory Index (mindex): local immutable associative memory engine. \
                 Use `memory_context` before planning, `memory_query` / `memory_get` for recall, \
                 `memory_remember` for automatic or explicit compact capture, and `memory_link` \
                 for immutable epistemic assertions (supersedes, retracts, resolves, corroborates, contradicts).",
            )
    }

    async fn discover(
        &self,
        _context: RequestContext<RoleServer>,
    ) -> Result<DiscoverResult, McpError> {
        Ok(DiscoverResult::from_server_info(
            self.supported_protocol_versions().into_owned(),
            self.get_info(),
        )
        .with_ttl_ms(300_000)
        .with_cache_scope(CacheScope::Private))
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(tools::tool_definitions())
            .with_ttl_ms(300_000)
            .with_cache_scope(CacheScope::Private))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let client_supports_tasks = context
            .client_capabilities()
            .is_some_and(|caps| caps.supports_tasks());
        tools::dispatch_tool(
            &self.store,
            &self.query,
            &self.tasks,
            client_supports_tasks,
            self.allow_external_paths,
            request,
        )
        .await
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, McpError> {
        let store = Arc::clone(&self.store);
        let items = tokio::task::spawn_blocking(move || resources::list_static_resources(&store))
            .await
            .map_err(|e| {
                McpError::internal_error(format!("list_resources task failed: {e}"), None)
            })??;
        Ok(ListResourcesResult::with_all_items(items)
            .with_ttl_ms(5_000)
            .with_cache_scope(CacheScope::Private))
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, McpError> {
        Ok(
            ListResourceTemplatesResult::with_all_items(resources::resource_templates())
                .with_ttl_ms(300_000)
                .with_cache_scope(CacheScope::Private),
        )
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, McpError> {
        let store = Arc::clone(&self.store);
        let query = Arc::clone(&self.query);
        let uri = request.uri;
        let res =
            tokio::task::spawn_blocking(move || resources::read_resource_uri(&store, &query, &uri))
                .await
                .map_err(|e| {
                    McpError::internal_error(format!("read_resource task failed: {e}"), None)
                })??;
        Ok(res.into())
    }

    async fn list_prompts(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListPromptsResult, McpError> {
        Ok(
            ListPromptsResult::with_all_items(prompts::prompt_definitions())
                .with_ttl_ms(300_000)
                .with_cache_scope(CacheScope::Private),
        )
    }

    async fn get_prompt(
        &self,
        request: GetPromptRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<GetPromptResponse, McpError> {
        prompts::get_prompt_by_name(&request.name, request.arguments.as_ref()).map(Into::into)
    }

    async fn get_task(
        &self,
        request: GetTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<GetTaskResult, McpError> {
        let detailed = self.tasks.get_task(&request.task_id)?;
        Ok(GetTaskResult::new(detailed))
    }

    async fn update_task(
        &self,
        request: UpdateTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<(), McpError> {
        self.tasks
            .update_task(&request.task_id, request.input_responses)
    }

    async fn cancel_task(
        &self,
        request: CancelTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<(), McpError> {
        self.tasks.cancel_task(&request.task_id)
    }
}

#[derive(Clone, Default)]
struct HttpGuardConfig {
    extra_host: Option<Arc<str>>,
}

fn extract_authority_host(authority: &str) -> Option<&str> {
    let trimmed = authority.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let (addr, after) = rest.split_once(']')?;
        if let Some(port) = after.strip_prefix(':') {
            if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
        } else if !after.is_empty() {
            return None;
        }
        return Some(addr);
    }
    match trimmed.split_once(':') {
        Some((host, port)) => {
            if host.is_empty() || port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            Some(host)
        }
        None => Some(trimmed),
    }
}

fn is_allowed_host(authority: &str, extra_host: Option<&str>) -> bool {
    let Some(host) = extract_authority_host(authority) else {
        return false;
    };
    let lower = host.to_ascii_lowercase();
    if matches!(lower.as_str(), "localhost" | "127.0.0.1" | "::1") {
        return true;
    }
    extra_host.is_some_and(|allowed| lower == allowed.to_ascii_lowercase())
}

fn is_allowed_origin(origin: &str, extra_host: Option<&str>) -> bool {
    let trimmed = origin.trim();
    let Some(rest) = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
    else {
        return false;
    };
    let authority = rest.split('/').next().unwrap_or("");
    is_allowed_host(authority, extra_host)
}

async fn enforce_http_host_and_origin(
    State(cfg): State<HttpGuardConfig>,
    req: Request,
    next: Next,
) -> Response {
    let extra = cfg.extra_host.as_deref();
    if let Some(host_val) = req.headers().get(header::HOST) {
        let ok = host_val
            .to_str()
            .is_ok_and(|raw| is_allowed_host(raw, extra));
        if !ok {
            return (
                StatusCode::FORBIDDEN,
                r#"{"error":"forbidden_host","message":"Host header is not allowed"}"#,
            )
                .into_response();
        }
    }
    if let Some(origin_val) = req.headers().get(header::ORIGIN) {
        let ok = origin_val
            .to_str()
            .is_ok_and(|raw| is_allowed_origin(raw, extra));
        if !ok {
            return (
                StatusCode::FORBIDDEN,
                r#"{"error":"forbidden_origin","message":"Origin header is not allowed"}"#,
            )
                .into_response();
        }
    }
    next.run(req).await
}

/// Builds an Axum [`Router`] mounting the Streamable HTTP `/mcp` service with stateless JSON-RPC
/// support and loopback `Host`/`Origin` DNS-rebinding defense.
pub fn build_http_router(server: MindexServer, cancellation_token: CancellationToken) -> Router {
    build_http_router_with_guard(server, cancellation_token, HttpGuardConfig::default())
}

fn build_http_router_with_guard(
    server: MindexServer,
    cancellation_token: CancellationToken,
    guard_cfg: HttpGuardConfig,
) -> Router {
    let mut config =
        StreamableHttpServerConfig::default().with_cancellation_token(cancellation_token);
    config.legacy_session_mode = false;
    config.json_response = true;

    let session_manager = Arc::new(LocalSessionManager::default());
    let mcp_service =
        StreamableHttpService::new(move || Ok(server.clone()), session_manager, config);

    Router::new()
        .nest_service("/mcp", mcp_service)
        .layer(middleware::from_fn_with_state(
            guard_cfg,
            enforce_http_host_and_origin,
        ))
}

/// Serves MCP v2.x over Streamable HTTP until `cancellation_token` triggers.
pub async fn serve_http(
    addr: SocketAddr,
    server: MindexServer,
    cancellation_token: CancellationToken,
) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    let extra_host = (!addr.ip().is_loopback() && !addr.ip().is_unspecified())
        .then(|| Arc::<str>::from(addr.ip().to_string()));
    let router = build_http_router_with_guard(
        server,
        cancellation_token.clone(),
        HttpGuardConfig { extra_host },
    );
    axum::serve(listener, router)
        .with_graceful_shutdown(cancellation_token.cancelled_owned())
        .await
}
