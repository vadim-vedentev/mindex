use chrono::Utc;
use mindex_core::{
    CaptureMode, CaptureSource, EdgeKind, MAX_RATIONALE_BYTES, MAX_SESSION_ID_BYTES, MemoryDraft,
    MemoryId, MemoryKind, Namespace, RefTarget, RelationDraft, SOFT_BODY_BYTES, ScopeRuleAction,
    scan_secrets,
};
use mindex_query::{
    ContextRequest, DetailLevel, MemoryQuery, QueryEngine, QueryError, RefMatchMode, RefQuery,
    StatusFilter, parse_date_bound,
};
use mindex_store::MemoryStore;
use rmcp::{
    ErrorData as McpError,
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, CreateTaskResult, ElicitRequest,
        ElicitRequestParams, ElicitationSchema, InputRequest, InputRequiredResult, InputResponses,
        JsonObject, MetaObject, RequestMetaObject, Tool, ToolAnnotations,
    },
    schemars::{JsonSchema, generate::SchemaSettings},
    task_manager::{TaskExit, TaskManager, TaskOptions},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, LazyLock};

const MAX_GET_IDS: usize = 64;
const MAX_ACTIVE_FILES: usize = 64;
const MAX_FALLBACK_NAMESPACES: usize = 8;

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(untagged)]
pub enum OneOrMany<T> {
    One(T),
    Many(Vec<T>),
}

impl<T> OneOrMany<T> {
    pub fn into_vec(self) -> Vec<T> {
        match self {
            Self::One(item) => vec![item],
            Self::Many(items) => items,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct RelationInput {
    pub target_id: String,
    pub kind: EdgeKind,
    #[serde(default)]
    pub rationale: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct RememberItemInput {
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub kind: Option<MemoryKind>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub references: Vec<RefTarget>,
    #[serde(default)]
    pub relations: Vec<RelationInput>,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct RememberArgs {
    pub items: OneOrMany<RememberItemInput>,
    #[serde(default)]
    pub capture_mode: Option<CaptureMode>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct GetArgs {
    pub ids: OneOrMany<String>,
    #[serde(default = "default_true")]
    pub include_relations: bool,
    #[serde(default)]
    pub include_history: bool,
    #[serde(default)]
    pub follow_supersedes: bool,
    #[serde(default)]
    pub as_of: Option<String>,
    #[serde(default)]
    pub neighbor_depth: Option<u8>,
    #[serde(default)]
    pub cross_scope_neighbors: bool,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "snake_case")]
pub enum RefKindFilter {
    Memory,
    GitObject,
    Session,
    FileSpan,
    Uri,
}

impl RefKindFilter {
    fn to_kind_byte(self) -> u8 {
        match self {
            Self::Memory => RefTarget::KIND_MEMORY,
            Self::GitObject => RefTarget::KIND_GIT_OBJECT,
            Self::Session => RefTarget::KIND_SESSION,
            Self::FileSpan => RefTarget::KIND_FILE_SPAN,
            Self::Uri => RefTarget::KIND_URI,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct RefFilterInput {
    #[serde(default)]
    pub kind: Option<RefKindFilter>,
    pub value: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema, Default)]
#[schemars(crate = "rmcp::schemars")]
pub struct QueryArgs {
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub seed_id: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default = "default_true")]
    pub include_sub_namespaces: bool,
    #[serde(default)]
    pub include_ancestors: bool,
    #[serde(default)]
    pub fallback_namespaces: Vec<String>,
    #[serde(default = "default_true")]
    pub use_scope_rules: bool,
    #[serde(default)]
    pub allow_cross_scope_activation: bool,
    #[serde(default)]
    pub reference: Option<RefFilterInput>,
    #[serde(default)]
    pub date_from: Option<String>,
    #[serde(default)]
    pub date_to: Option<String>,
    #[serde(default)]
    pub as_of: Option<String>,
    #[serde(default)]
    pub kinds: Option<Vec<MemoryKind>>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub status_filter: StatusFilter,
    #[serde(default = "default_associate_depth")]
    pub associate_depth: u8,
    #[serde(default = "default_true")]
    pub follow_supersedes: bool,
    #[serde(default)]
    pub detail: DetailLevel,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub max_tokens: Option<usize>,
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct LinkArgs {
    #[serde(default)]
    pub from_id: Option<String>,
    pub to_id: String,
    pub kind: EdgeKind,
    #[serde(default)]
    pub rationale: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub references: Vec<RefTarget>,
    #[serde(default)]
    pub require_confirmation: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct ContextArgs {
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default = "default_true")]
    pub include_ancestors: bool,
    #[serde(default)]
    pub fallback_namespaces: Vec<String>,
    #[serde(default = "default_true")]
    pub use_scope_rules: bool,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub git_branch: Option<String>,
    #[serde(default)]
    pub active_files: Vec<String>,
    #[serde(default)]
    pub task_hint: Option<String>,
    #[serde(default)]
    pub max_tokens: Option<usize>,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema, Default)]
#[schemars(crate = "rmcp::schemars")]
pub struct NamespacesArgs {
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub include_rollups: bool,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "snake_case")]
pub enum MaintainAction {
    Stats,
    Scrub,
    RebuildFts,
    ExportJsonl,
    ImportJsonl,
    ScopeInherit,
    ScopeUninherit,
    ScopeRules,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct MaintainArgs {
    pub action: MaintainAction,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub child_namespace: Option<String>,
    #[serde(default)]
    pub parent_namespace: Option<String>,
    #[serde(default)]
    pub rationale: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub include_history: bool,
    #[serde(default)]
    pub async_task: bool,
}

fn default_true() -> bool {
    true
}

fn default_associate_depth() -> u8 {
    1
}

fn default_limit() -> usize {
    10
}

fn parse_memory_id(raw: &str) -> Result<MemoryId, McpError> {
    MemoryId::from_str(raw)
        .map_err(|_| McpError::invalid_params(format!("invalid memory id: {raw}"), None))
}

fn tool_schema<T: JsonSchema>() -> Arc<JsonObject> {
    let schema = SchemaSettings::draft2020_12()
        .into_generator()
        .into_root_schema_for::<T>();
    match serde_json::to_value(schema) {
        Ok(Value::Object(mut map)) => {
            map.remove("title");
            map.remove("description");
            Arc::new(map)
        }
        _ => Arc::new(JsonObject::new()),
    }
}

fn cache_meta(ttl_ms: u64, scope: &str) -> MetaObject {
    let mut meta = MetaObject::new();
    meta.0.insert(
        "io.modelcontextprotocol/cache".to_owned(),
        json!({
            "ttlMs": ttl_ms,
            "cacheScope": scope,
        }),
    );
    meta
}

fn extract_session_id(explicit: Option<&str>, meta: Option<&RequestMetaObject>) -> Option<String> {
    if let Some(s) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(s.to_owned());
    }
    let meta = meta?;
    for key in [
        "sessionId",
        "session_id",
        "io.modelcontextprotocol/sessionId",
    ] {
        if let Some(val) = meta.0.get(key).and_then(Value::as_str) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

fn decode_args<T: for<'de> Deserialize<'de>>(
    params: &CallToolRequestParams,
) -> Result<T, McpError> {
    let map = params.arguments.clone().unwrap_or_default();
    serde_json::from_value(Value::Object(map))
        .map_err(|err| McpError::invalid_params(format!("invalid tool arguments: {err}"), None))
}

static TOOL_DEFINITIONS: LazyLock<Vec<Tool>> = LazyLock::new(build_tool_definitions);

/// Returns the 7 cached MCP tool definitions with JSON Schema `2020-12` schemas and behavioral hints.
pub fn tool_definitions() -> Vec<Tool> {
    TOOL_DEFINITIONS.clone()
}

fn build_tool_definitions() -> Vec<Tool> {
    let make_tool = |name: &'static str,
                     title: &'static str,
                     description: &'static str,
                     schema: Arc<JsonObject>,
                     read_only: bool,
                     idempotent: bool| {
        Tool::new(name, description, schema)
            .with_title(title)
            .with_annotations(
                ToolAnnotations::with_title(title)
                    .read_only(read_only)
                    .destructive(false)
                    .idempotent(idempotent)
                    .open_world(false),
            )
    };

    vec![
        make_tool(
            "memory_remember",
            "Remember Memories",
            "Persist 1..=32 compact, immutable memories (automatically during agent sessions or explicitly on user demand) with secret guards, dedup, references, and typed epistemic links.",
            tool_schema::<RememberArgs>(),
            false,
            false,
        ),
        make_tool(
            "memory_get",
            "Get Memories",
            "Fetch full memory items by ID(s) with effective epistemic state, edge assertions, history chain, and optional temporal as_of resolution.",
            tool_schema::<GetArgs>(),
            true,
            true,
        ),
        make_tool(
            "memory_query",
            "Query Memories",
            "Hybrid associative search combining Tantivy BM25 keywords, layered namespace scopes (ancestors, fallbacks, persisted scope rules), reference/date filters, scope-bounded graph spreading activation, supersession resolution, and max_tokens packing.",
            tool_schema::<QueryArgs>(),
            true,
            true,
        ),
        make_tool(
            "memory_link",
            "Link Memories",
            "Append an immutable epistemic or associative edge assertion (supersedes, retracts, resolves, corroborates, contradicts, scopes, depends_on, etc.) between two memories.",
            tool_schema::<LinkArgs>(),
            false,
            false,
        ),
        make_tool(
            "memory_context",
            "Session Context Bootstrap",
            "Single-call session priming across layered scopes (primary namespace, ancestors, persisted scope rules, fallback namespaces) packing key decisions, pitfalls, open tasks, active-file/branch memories, and task matches into a strict token budget.",
            tool_schema::<ContextArgs>(),
            true,
            true,
        ),
        make_tool(
            "memory_namespaces",
            "List Memory Namespaces",
            "Discover domain namespaces, hierarchical subtree rollups, active scope-inheritance rules, and per-namespace epistemic counts and timestamps.",
            tool_schema::<NamespacesArgs>(),
            true,
            true,
        ),
        make_tool(
            "memory_maintain",
            "Maintain Memory Store",
            "Run store diagnostics, scoped secret/graph scrub audit, Tantivy FTS rebuild, scoped JSONL snapshot export/import, or append-only scope-inheritance rule management (supports SEP-2663 background task tracking via async_task=true).",
            tool_schema::<MaintainArgs>(),
            false,
            true,
        ),
    ]
}

/// Dispatches `tools/call` across the 7 `mindex` tools.
pub async fn dispatch_tool(
    store: &Arc<MemoryStore>,
    query: &Arc<QueryEngine>,
    tasks: &TaskManager,
    client_supports_tasks: bool,
    allow_external_paths: bool,
    params: CallToolRequestParams,
) -> Result<CallToolResponse, McpError> {
    match params.name.as_ref() {
        "memory_remember" => handle_remember(store, params).await.map(Into::into),
        "memory_get" => handle_get(query, params).await.map(Into::into),
        "memory_query" => handle_query(query, params).await.map(Into::into),
        "memory_link" => handle_link(store, params).await,
        "memory_context" => handle_context(query, params).await.map(Into::into),
        "memory_namespaces" => handle_namespaces(store, params).await.map(Into::into),
        "memory_maintain" => {
            handle_maintain(
                store,
                tasks,
                client_supports_tasks,
                allow_external_paths,
                params,
            )
            .await
        }
        other => Err(McpError::invalid_params(
            format!("unknown tool: {other}"),
            None,
        )),
    }
}

async fn handle_remember(
    store: &Arc<MemoryStore>,
    params: CallToolRequestParams,
) -> Result<CallToolResult, McpError> {
    let args: RememberArgs = decode_args(&params)?;
    let raw_items = args.items.into_vec();
    if raw_items.is_empty() || raw_items.len() > 32 {
        return Ok(CallToolResult::structured_error(json!({
            "error": "invalid_batch_size",
            "message": "items must contain between 1 and 32 memory items",
            "count": raw_items.len(),
        })));
    }

    let mode = args.capture_mode.unwrap_or(CaptureMode::Auto);
    let top_session = extract_session_id(args.session_id.as_deref(), params.meta.as_ref());
    let top_agent = args
        .agent
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    let mut drafts = Vec::with_capacity(raw_items.len());
    for item in raw_items {
        let mut relations = Vec::with_capacity(item.relations.len());
        for rel in item.relations {
            relations.push(RelationDraft {
                target_id: parse_memory_id(&rel.target_id)?,
                kind: rel.kind,
                rationale: rel.rationale,
            });
        }

        drafts.push(MemoryDraft {
            summary: item.summary,
            body: item.body,
            namespace: item.namespace.unwrap_or_else(|| "default".to_owned()),
            kind: item.kind.unwrap_or(MemoryKind::Observation),
            tags: item.tags,
            references: item.references,
            source: CaptureSource {
                agent: top_agent.clone(),
                session_id: top_session.clone(),
                mode,
            },
            relations,
        });
    }

    match store.remember_batch(drafts).await {
        Ok(outcomes) => {
            let mut warnings = Vec::new();
            let stored: Vec<Value> = outcomes
                .into_iter()
                .map(|o| {
                    if let Some(dup) = o.deduplicated_of {
                        warnings.push(format!(
                            "auto-capture suppressed near/exact duplicate in favor of {dup}"
                        ));
                    } else if o.item.body.len() > SOFT_BODY_BYTES {
                        warnings.push(format!(
                            "memory {} body is {} bytes (soft target <= {} bytes); consider splitting or attaching RefTarget pointers",
                            o.item.id,
                            o.item.body.len(),
                            SOFT_BODY_BYTES
                        ));
                    }
                    warnings.extend(o.advisory_warnings);
                    json!({
                        "id": o.item.id,
                        "created_at_ms": o.item.created_at_ms,
                        "namespace": o.item.namespace,
                        "kind": o.item.kind,
                        "deduplicated_of": o.deduplicated_of,
                        "edges_created": o.edges_created,
                        "effective_state": o.effective_state,
                    })
                })
                .collect();
            Ok(CallToolResult::structured(json!({
                "stored": stored,
                "warnings": warnings,
            })))
        }
        Err(err) => Ok(CallToolResult::structured_error(json!({
            "error": "remember_rejected",
            "message": err.to_string(),
        }))),
    }
}

async fn handle_get(
    query: &Arc<QueryEngine>,
    params: CallToolRequestParams,
) -> Result<CallToolResult, McpError> {
    let args: GetArgs = decode_args(&params)?;
    let raw_ids = args.ids.into_vec();
    if raw_ids.is_empty() {
        return Ok(CallToolResult::structured_error(json!({
            "error": "missing_ids",
            "message": "at least one memory id must be provided",
        })));
    }
    if raw_ids.len() > MAX_GET_IDS {
        return Ok(CallToolResult::structured_error(json!({
            "error": "invalid_batch_size",
            "message": format!("ids must contain at most {MAX_GET_IDS} memory ids"),
            "count": raw_ids.len(),
        })));
    }

    let mut ids = Vec::with_capacity(raw_ids.len());
    for raw in raw_ids {
        ids.push(parse_memory_id(&raw)?);
    }

    let as_of_ms = match args.as_of.as_deref() {
        Some(raw) => Some(
            parse_date_bound(raw, true)
                .map_err(|e| McpError::invalid_params(e.to_string(), None))?,
        ),
        None => None,
    };

    let include_relations = args.include_relations;
    let include_history = args.include_history;
    let follow_supersedes = args.follow_supersedes;
    let neighbor_depth = args.neighbor_depth.unwrap_or(0).min(2);
    let cross_scope_neighbors = args.cross_scope_neighbors;
    let q_engine = Arc::clone(query);

    let details = tokio::task::spawn_blocking(move || {
        q_engine.get_memories_with_options(
            &ids,
            include_relations,
            include_history,
            follow_supersedes,
            as_of_ms,
            neighbor_depth,
            cross_scope_neighbors,
        )
    })
    .await
    .map_err(|e| McpError::internal_error(format!("memory_get task failed: {e}"), None))?
    .map_err(|e| McpError::internal_error(e.to_string(), None))?;

    if details.is_empty() {
        return Ok(CallToolResult::structured_error(json!({
            "error": "not_found",
            "message": "none of the requested memory ids exist",
        })));
    }

    Ok(CallToolResult::structured(json!({
        "memories": details,
        "count": details.len(),
    })))
}

async fn handle_query(
    query: &Arc<QueryEngine>,
    params: CallToolRequestParams,
) -> Result<CallToolResult, McpError> {
    let args: QueryArgs = decode_args(&params)?;

    let seed_id = match args.seed_id.as_deref() {
        Some(raw) => Some(parse_memory_id(raw)?),
        None => None,
    };
    let namespace = match args.namespace.as_deref() {
        Some(raw) => {
            Some(Namespace::parse(raw).map_err(|e| McpError::invalid_params(e.to_string(), None))?)
        }
        None => None,
    };
    if args.fallback_namespaces.len() > MAX_FALLBACK_NAMESPACES {
        return Err(McpError::invalid_params(
            format!("fallback_namespaces may contain at most {MAX_FALLBACK_NAMESPACES} entries"),
            None,
        ));
    }
    let mut fallback_namespaces = Vec::with_capacity(args.fallback_namespaces.len());
    for raw in &args.fallback_namespaces {
        fallback_namespaces.push(
            Namespace::parse(raw).map_err(|e| McpError::invalid_params(e.to_string(), None))?,
        );
    }
    let date_from_ms = match args.date_from.as_deref() {
        Some(raw) => Some(
            parse_date_bound(raw, false)
                .map_err(|e| McpError::invalid_params(e.to_string(), None))?,
        ),
        None => None,
    };
    let date_to_ms = match args.date_to.as_deref() {
        Some(raw) => Some(
            parse_date_bound(raw, true)
                .map_err(|e| McpError::invalid_params(e.to_string(), None))?,
        ),
        None => None,
    };
    let as_of_ms = match args.as_of.as_deref() {
        Some(raw) => Some(
            parse_date_bound(raw, true)
                .map_err(|e| McpError::invalid_params(e.to_string(), None))?,
        ),
        None => None,
    };

    let q = MemoryQuery {
        query: args.query,
        seed_id,
        namespace,
        include_sub_namespaces: args.include_sub_namespaces,
        include_ancestors: args.include_ancestors,
        fallback_namespaces,
        use_scope_rules: args.use_scope_rules,
        allow_cross_scope_activation: args.allow_cross_scope_activation,
        reference: args.reference.map(|r| RefQuery {
            kind: r.kind.map(RefKindFilter::to_kind_byte),
            value: r.value,
            match_mode: RefMatchMode::Contains,
        }),
        date_from_ms,
        date_to_ms,
        kinds: args.kinds,
        tags: args.tags,
        status_filter: args.status_filter,
        associate_depth: args.associate_depth.min(3),
        follow_supersedes: args.follow_supersedes,
        as_of_ms,
        detail: args.detail,
        limit: args.limit.clamp(1, 50),
        max_tokens: args.max_tokens.or(Some(2000)),
        cursor: args.cursor,
    };

    let q_engine = Arc::clone(query);
    let result = tokio::task::spawn_blocking(move || q_engine.query(q))
        .await
        .map_err(|e| McpError::internal_error(format!("memory_query task failed: {e}"), None))?
        .map_err(|err| match err {
            QueryError::InvalidCursor(_) => McpError::invalid_params(err.to_string(), None),
            other => McpError::internal_error(other.to_string(), None),
        })?;
    let val =
        serde_json::to_value(result).map_err(|e| McpError::internal_error(e.to_string(), None))?;
    Ok(CallToolResult::structured(val).with_meta(Some(cache_meta(0, "private"))))
}

enum MrtrDecision {
    Missing,
    Accepted,
    Declined,
}

fn evaluate_mrtr_confirmation(responses: Option<&InputResponses>) -> MrtrDecision {
    let Some(map) = responses else {
        return MrtrDecision::Missing;
    };
    let Some(entry) = map.get("confirm_link") else {
        return MrtrDecision::Missing;
    };
    let accepted = entry
        .get("action")
        .and_then(Value::as_str)
        .is_some_and(|a| a == "accept")
        && entry
            .get("content")
            .and_then(|c| c.get("confirm"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
    if accepted {
        MrtrDecision::Accepted
    } else {
        MrtrDecision::Declined
    }
}

async fn handle_link(
    store: &Arc<MemoryStore>,
    params: CallToolRequestParams,
) -> Result<CallToolResponse, McpError> {
    let args: LinkArgs = decode_args(&params)?;
    let to_id = parse_memory_id(&args.to_id)?;
    let edge_kind = args.kind;
    let session_id = extract_session_id(args.session_id.as_deref(), params.meta.as_ref());

    // Validate source arguments, bounds, and secrets BEFORE existence checks or MRTR elicitation.
    let parsed_from = args.from_id.as_deref().map(parse_memory_id).transpose()?;
    if parsed_from == Some(to_id) {
        return Ok(CallToolResult::structured_error(json!({
            "error": "self_link",
            "message": "from_id and to_id cannot refer to the same memory",
        }))
        .into());
    }
    if parsed_from.is_some() && !args.references.is_empty() {
        return Ok(CallToolResult::structured_error(json!({
            "error": "invalid_link_args",
            "message": "references can only be supplied when creating an inline anchor memory (omit from_id)",
        }))
        .into());
    }
    if let Some(ref rat) = args.rationale {
        if rat.len() > MAX_RATIONALE_BYTES {
            return Ok(CallToolResult::structured_error(json!({
                "error": "link_rejected",
                "message": format!(
                    "edge rationale length {} bytes exceeds hard limit of {} bytes",
                    rat.len(),
                    MAX_RATIONALE_BYTES
                ),
            }))
            .into());
        }
        if let Err(err) = scan_secrets(rat) {
            return Ok(CallToolResult::structured_error(json!({
                "error": "link_rejected",
                "message": err.to_string(),
            }))
            .into());
        }
    }
    if let Some(ref sid) = session_id {
        if sid.len() > MAX_SESSION_ID_BYTES || sid.contains('\0') {
            return Ok(CallToolResult::structured_error(json!({
                "error": "link_rejected",
                "message": format!("session_id is invalid or exceeds {MAX_SESSION_ID_BYTES} bytes"),
            }))
            .into());
        }
        if let Err(err) = scan_secrets(sid) {
            return Ok(CallToolResult::structured_error(json!({
                "error": "link_rejected",
                "message": err.to_string(),
            }))
            .into());
        }
    }
    let validated_inline_anchor = if parsed_from.is_none() {
        let Some(rationale) = args
            .rationale
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Ok(CallToolResult::structured_error(json!({
                "error": "missing_source",
                "message": "provide either from_id or rationale to anchor an inline assertion",
            }))
            .into());
        };
        let explicit_ns = match args.namespace.as_deref() {
            Some(raw) => Some(
                Namespace::parse(raw).map_err(|e| McpError::invalid_params(e.to_string(), None))?,
            ),
            None => None,
        };
        Some((rationale.to_owned(), explicit_ns))
    } else {
        None
    };

    let Some(target_meta) = store.node_meta(to_id) else {
        return Ok(CallToolResult::structured_error(json!({
            "error": "memory_not_found",
            "message": format!("target memory {to_id} does not exist"),
        }))
        .into());
    };
    if let Some(fid) = parsed_from
        && store.node_meta(fid).is_none()
    {
        return Ok(CallToolResult::structured_error(json!({
            "error": "memory_not_found",
            "message": format!("source memory {fid} does not exist"),
        }))
        .into());
    }
    let target_state = store.effective_state(to_id, None);

    if args.require_confirmation {
        match evaluate_mrtr_confirmation(params.input_responses.as_ref()) {
            MrtrDecision::Missing => {
                let mut requests = BTreeMap::new();
                let schema = ElicitationSchema::builder()
                    .required_bool("confirm")
                    .build()
                    .map_err(|e| McpError::internal_error(e, None))?;
                let prompt_msg = format!(
                    "Confirm adding {:?} assertion targeting memory {} (current state: {:?})",
                    edge_kind, to_id, target_state
                );
                let elicit = ElicitRequest::new(ElicitRequestParams::FormElicitationParams {
                    meta: None,
                    message: prompt_msg,
                    requested_schema: schema,
                });
                requests.insert("confirm_link".to_owned(), InputRequest::Elicitation(elicit));
                return Ok(CallToolResponse::InputRequired(
                    InputRequiredResult::from_input_requests(requests),
                ));
            }
            MrtrDecision::Declined => {
                return Ok(CallToolResult::structured(json!({
                    "cancelled": true,
                    "reason": "user_declined",
                    "to_id": to_id,
                    "kind": edge_kind,
                }))
                .into());
            }
            MrtrDecision::Accepted => {}
        }
    }

    let Some(from_id) = parsed_from else {
        let Some((rationale_owned, explicit_ns)) = validated_inline_anchor else {
            return Err(McpError::internal_error(
                "inline anchor validation missing".to_owned(),
                None,
            ));
        };
        // Inherit `to_id`'s namespace by default so inline supersession/scope anchors never
        // disappear into `"default"` outside the target's scope.
        let ns_owned = explicit_ns
            .unwrap_or_else(|| target_meta.namespace.clone())
            .as_str()
            .to_owned();
        let draft = MemoryDraft {
            summary: None,
            body: Some(rationale_owned),
            namespace: ns_owned,
            kind: MemoryKind::Observation,
            tags: Vec::new(),
            references: args.references,
            source: CaptureSource {
                agent: None,
                session_id: session_id.clone(),
                mode: CaptureMode::Explicit,
            },
            relations: vec![RelationDraft {
                target_id: to_id,
                kind: edge_kind,
                rationale: args.rationale,
            }],
        };
        return match store.remember(draft).await {
            Ok(outcome) => {
                let Some(edge_id) = outcome.edges_created.first().copied() else {
                    return Err(McpError::internal_error(
                        "atomic inline anchor missing created edge id".to_owned(),
                        None,
                    ));
                };
                let target_new_state = store.effective_state(to_id, None);
                Ok(CallToolResult::structured(json!({
                    "edge_id": edge_id,
                    "from_id": outcome.item.id,
                    "to_id": to_id,
                    "kind": edge_kind,
                    "created_at_ms": edge_id.timestamp_ms(),
                    "target_new_state": target_new_state,
                }))
                .into())
            }
            Err(err) => Ok(CallToolResult::structured_error(json!({
                "error": "inline_anchor_failed",
                "message": err.to_string(),
            }))
            .into()),
        };
    };

    match store
        .link(from_id, to_id, edge_kind, session_id, args.rationale)
        .await
    {
        Ok((edge, target_new_state)) => Ok(CallToolResult::structured(json!({
            "edge_id": edge.id,
            "from_id": edge.from,
            "to_id": edge.to,
            "kind": edge.kind,
            "created_at_ms": edge.created_at_ms,
            "target_new_state": target_new_state,
        }))
        .into()),
        Err(err) => Ok(CallToolResult::structured_error(json!({
            "error": "link_rejected",
            "message": err.to_string(),
        }))
        .into()),
    }
}

async fn handle_context(
    query: &Arc<QueryEngine>,
    params: CallToolRequestParams,
) -> Result<CallToolResult, McpError> {
    let args: ContextArgs = decode_args(&params)?;
    if args.active_files.len() > MAX_ACTIVE_FILES {
        return Ok(CallToolResult::structured_error(json!({
            "error": "too_many_active_files",
            "message": format!("active_files must contain at most {MAX_ACTIVE_FILES} paths"),
            "count": args.active_files.len(),
        })));
    }
    let namespace = match args.namespace.as_deref() {
        Some(raw) => {
            Some(Namespace::parse(raw).map_err(|e| McpError::invalid_params(e.to_string(), None))?)
        }
        None => None,
    };
    if args.fallback_namespaces.len() > MAX_FALLBACK_NAMESPACES {
        return Err(McpError::invalid_params(
            format!("fallback_namespaces may contain at most {MAX_FALLBACK_NAMESPACES} entries"),
            None,
        ));
    }
    let mut fallback_namespaces = Vec::with_capacity(args.fallback_namespaces.len());
    for raw in &args.fallback_namespaces {
        fallback_namespaces.push(
            Namespace::parse(raw).map_err(|e| McpError::invalid_params(e.to_string(), None))?,
        );
    }
    let session_id = extract_session_id(args.session_id.as_deref(), params.meta.as_ref());

    let req = ContextRequest {
        namespace,
        include_ancestors: args.include_ancestors,
        fallback_namespaces,
        use_scope_rules: args.use_scope_rules,
        session_id,
        git_branch: args.git_branch,
        active_files: args.active_files,
        task_hint: args.task_hint,
        max_tokens: args.max_tokens.unwrap_or(1800),
    };
    let q_engine = Arc::clone(query);
    let res = tokio::task::spawn_blocking(move || q_engine.context_bundle(req))
        .await
        .map_err(|e| McpError::internal_error(format!("memory_context task failed: {e}"), None))?
        .map_err(|e| McpError::internal_error(e.to_string(), None))?;

    let val =
        serde_json::to_value(res).map_err(|e| McpError::internal_error(e.to_string(), None))?;
    Ok(CallToolResult::structured(val).with_meta(Some(cache_meta(0, "private"))))
}

async fn handle_namespaces(
    store: &Arc<MemoryStore>,
    params: CallToolRequestParams,
) -> Result<CallToolResult, McpError> {
    let args: NamespacesArgs = decode_args(&params)?;
    let prefix = match args.prefix.as_deref() {
        Some(raw) => {
            Some(Namespace::parse(raw).map_err(|e| McpError::invalid_params(e.to_string(), None))?)
        }
        None => None,
    };
    let include_rollups = args.include_rollups;
    let s = Arc::clone(store);
    let (mut namespaces, rollups, scope_rules) = tokio::task::spawn_blocking(move || {
        let (concrete, rollups) = s.namespace_stats_with_rollups(prefix.as_ref());
        let rules = s.active_scope_links(prefix.as_ref(), None);
        (concrete, rollups, rules)
    })
    .await
    .map_err(|e| McpError::internal_error(format!("memory_namespaces task failed: {e}"), None))?;

    if include_rollups {
        let mut merged: BTreeMap<String, mindex_store::NamespaceInfo> = namespaces
            .into_iter()
            .map(|n| (n.namespace.clone(), n))
            .collect();
        for rollup in &rollups {
            merged.insert(rollup.namespace.clone(), rollup.clone());
        }
        namespaces = merged.into_values().collect();
    }

    Ok(CallToolResult::structured(json!({
        "namespaces": namespaces,
        "rollups": rollups,
        "scope_rules": scope_rules,
        "count": namespaces.len(),
    })))
}

async fn handle_maintain(
    store: &Arc<MemoryStore>,
    tasks: &TaskManager,
    client_supports_tasks: bool,
    allow_external_paths: bool,
    params: CallToolRequestParams,
) -> Result<CallToolResponse, McpError> {
    let args: MaintainArgs = decode_args(&params)?;
    let session_id = extract_session_id(args.session_id.as_deref(), params.meta.as_ref());
    if args.async_task && client_supports_tasks {
        let store_bg = Arc::clone(store);
        let options = TaskOptions::new()
            .with_status_message(format!("running mindex maintenance: {:?}", args.action));
        let task = tasks.spawn(options, move |_ctx| {
            Box::pin(async move {
                run_maintain_action(&store_bg, args, session_id, allow_external_paths)
                    .await
                    .map_err(TaskExit::Error)
            })
        });
        return Ok(CallToolResponse::Task(CreateTaskResult::new(task)));
    }

    let result = run_maintain_action(store, args, session_id, allow_external_paths).await?;
    Ok(result.into())
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut stack: Vec<Component<'_>> = Vec::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if let Some(last) = stack.last()
                    && matches!(last, Component::Normal(_))
                {
                    stack.pop();
                }
            }
            other => stack.push(other),
        }
    }
    stack.iter().collect()
}

fn resolve_maintain_path(
    data_dir: &Path,
    raw_path: Option<&str>,
    allow_external_paths: bool,
    action_label: &str,
) -> Result<PathBuf, CallToolResult> {
    let Some(trimmed) = raw_path.map(str::trim).filter(|s| !s.is_empty()) else {
        return Err(CallToolResult::structured_error(json!({
            "error": "missing_path",
            "message": format!("path is required for {action_label}"),
        })));
    };
    if trimmed.contains('\0') {
        return Err(CallToolResult::structured_error(json!({
            "error": "invalid_path",
            "message": "path cannot contain null bytes",
        })));
    }
    if allow_external_paths {
        return Ok(PathBuf::from(trimmed));
    }

    let base = std::fs::canonicalize(data_dir).map_err(|err| {
        CallToolResult::structured_error(json!({
            "error": "invalid_data_dir",
            "message": format!("failed to canonicalize data_dir {}: {err}", data_dir.display()),
        }))
    })?;

    // Confine HTTP snapshots strictly inside `<data_dir>/snapshots/` so live `kv/`, `fts/`,
    // `mindex.lock`, and `mindex.sock` files can never be overwritten or read.
    let snapshots_base = base.join("snapshots");
    if std::fs::symlink_metadata(&snapshots_base).is_ok() {
        let canon_snap = std::fs::canonicalize(&snapshots_base).map_err(|_| {
            CallToolResult::structured_error(json!({
                "error": "path_outside_data_dir",
                "message": "snapshots directory inside data_dir could not be verified",
            }))
        })?;
        if !canon_snap.starts_with(&base) || canon_snap == base {
            return Err(CallToolResult::structured_error(json!({
                "error": "path_outside_data_dir",
                "message": "snapshots directory resolves outside data_dir",
            })));
        }
    }

    let raw = Path::new(trimmed);
    let candidate = if raw.is_absolute() {
        raw.to_path_buf()
    } else {
        snapshots_base.join(raw)
    };
    let normalized = normalize_lexical(&candidate);

    // Walk up from `normalized` to the deepest path entry present (without following a dangling symlink).
    let mut cur = normalized.as_path();
    let mut tail_rev: Vec<std::ffi::OsString> = Vec::new();
    while std::fs::symlink_metadata(cur).is_err() {
        let Some(name) = cur.file_name() else {
            break;
        };
        tail_rev.push(name.to_os_string());
        let Some(parent) = cur.parent() else {
            break;
        };
        cur = parent;
    }

    let canon_ancestor = std::fs::canonicalize(cur).map_err(|_| {
        CallToolResult::structured_error(json!({
            "error": "path_outside_data_dir",
            "message": "external file paths are disabled on this transport; path could not be verified inside data_dir/snapshots",
        }))
    })?;
    let mut resolved = canon_ancestor;
    for comp in tail_rev.into_iter().rev() {
        resolved.push(comp);
    }

    if !resolved.starts_with(&snapshots_base) || resolved == snapshots_base {
        return Err(CallToolResult::structured_error(json!({
            "error": "path_outside_data_dir",
            "message": "external file paths are disabled on this transport; path must resolve strictly inside data_dir/snapshots",
        })));
    }
    Ok(resolved)
}

async fn resolve_maintain_path_async(
    store: &Arc<MemoryStore>,
    path: Option<&str>,
    allow_external_paths: bool,
    action_label: &'static str,
) -> Result<Result<PathBuf, CallToolResult>, McpError> {
    let data_dir = store.data_dir().to_path_buf();
    let raw_owned = path.map(str::to_owned);
    tokio::task::spawn_blocking(move || {
        resolve_maintain_path(
            &data_dir,
            raw_owned.as_deref(),
            allow_external_paths,
            action_label,
        )
    })
    .await
    .map_err(|e| McpError::internal_error(format!("resolve_maintain_path task failed: {e}"), None))
}

async fn run_maintain_action(
    store: &Arc<MemoryStore>,
    args: MaintainArgs,
    session_id: Option<String>,
    allow_external_paths: bool,
) -> Result<CallToolResult, McpError> {
    let scope_ns = match args.namespace.as_deref() {
        Some(raw) => {
            Some(Namespace::parse(raw).map_err(|e| McpError::invalid_params(e.to_string(), None))?)
        }
        None => None,
    };

    match args.action {
        MaintainAction::Stats => {
            let stats = store.stats();
            Ok(CallToolResult::structured(json!(stats)))
        }
        MaintainAction::Scrub => {
            store
                .flush()
                .await
                .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            let stats = store.stats();
            let s = Arc::clone(store);
            let ns_clone = scope_ns.clone();
            let report = tokio::task::spawn_blocking(move || s.scrub_scoped(ns_clone.as_ref()))
                .await
                .map_err(|e| McpError::internal_error(format!("scrub task failed: {e}"), None))?
                .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            Ok(CallToolResult::structured(json!({
                "action": "scrub",
                "namespace": scope_ns.as_ref().map(Namespace::as_str),
                "stats": stats,
                "scanned_items": report.scanned_items,
                "scanned_edges": report.scanned_edges,
                "scanned_scope_rules": report.scanned_scope_rules,
                "findings": report.findings,
                "clean": report.findings.is_empty(),
                "audited_at_ms": Utc::now().timestamp_millis().max(0),
            })))
        }
        MaintainAction::RebuildFts => {
            let indexed = store
                .rebuild_fts()
                .await
                .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            Ok(CallToolResult::structured(json!({
                "action": "rebuild_fts",
                "indexed_items": indexed,
            })))
        }
        MaintainAction::ExportJsonl => {
            let resolved = match resolve_maintain_path_async(
                store,
                args.path.as_deref(),
                allow_external_paths,
                "export_jsonl",
            )
            .await?
            {
                Ok(p) => p,
                Err(err_res) => return Ok(err_res),
            };
            let s = Arc::clone(store);
            let export_path = resolved.clone();
            let ns_clone = scope_ns.clone();
            let exported = tokio::task::spawn_blocking(move || {
                s.export_jsonl_scoped(&export_path, ns_clone.as_ref())
            })
            .await
            .map_err(|e| McpError::internal_error(format!("export task failed: {e}"), None))?
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            Ok(CallToolResult::structured(json!({
                "action": "export_jsonl",
                "path": resolved.display().to_string(),
                "namespace": scope_ns.as_ref().map(Namespace::as_str),
                "records_exported": exported,
            })))
        }
        MaintainAction::ImportJsonl => {
            let resolved = match resolve_maintain_path_async(
                store,
                args.path.as_deref(),
                allow_external_paths,
                "import_jsonl",
            )
            .await?
            {
                Ok(p) => p,
                Err(err_res) => return Ok(err_res),
            };
            let (memories, edges) = store
                .import_jsonl(&resolved)
                .await
                .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            Ok(CallToolResult::structured(json!({
                "action": "import_jsonl",
                "path": resolved.display().to_string(),
                "memories_imported": memories,
                "edges_imported": edges,
            })))
        }
        MaintainAction::ScopeInherit | MaintainAction::ScopeUninherit => {
            let Some(child_raw) = args.child_namespace.as_deref() else {
                return Ok(CallToolResult::structured_error(json!({
                    "error": "missing_child_namespace",
                    "message": "child_namespace is required for scope_inherit/scope_uninherit",
                })));
            };
            let Some(parent_raw) = args.parent_namespace.as_deref() else {
                return Ok(CallToolResult::structured_error(json!({
                    "error": "missing_parent_namespace",
                    "message": "parent_namespace is required for scope_inherit/scope_uninherit",
                })));
            };
            let child = Namespace::parse(child_raw)
                .map_err(|e| McpError::invalid_params(e.to_string(), None))?;
            let parent = Namespace::parse(parent_raw)
                .map_err(|e| McpError::invalid_params(e.to_string(), None))?;
            let rule_action = if matches!(args.action, MaintainAction::ScopeInherit) {
                ScopeRuleAction::Inherit
            } else {
                ScopeRuleAction::Uninherit
            };
            match store
                .set_scope_rule(
                    child.clone(),
                    parent,
                    rule_action,
                    session_id,
                    args.rationale,
                )
                .await
            {
                Ok(rule) => {
                    let effective = store.resolve_inherited_scopes(&child, None);
                    Ok(CallToolResult::structured(json!({
                        "action": if matches!(rule_action, ScopeRuleAction::Inherit) { "scope_inherit" } else { "scope_uninherit" },
                        "rule": rule,
                        "effective_inherited": effective
                            .into_iter()
                            .map(|(ns, hop)| json!({ "namespace": ns, "hop": hop }))
                            .collect::<Vec<_>>(),
                    })))
                }
                Err(err) => Ok(CallToolResult::structured_error(json!({
                    "error": "scope_rule_rejected",
                    "message": err.to_string(),
                }))),
            }
        }
        MaintainAction::ScopeRules => {
            let s = Arc::clone(store);
            let ns_clone = scope_ns.clone();
            let include_history = args.include_history;
            let (active, history) = tokio::task::spawn_blocking(move || {
                let active = s.active_scope_links(ns_clone.as_ref(), None);
                let history = if include_history {
                    s.scope_rules_history(ns_clone.as_ref())
                } else {
                    Vec::new()
                };
                (active, history)
            })
            .await
            .map_err(|e| McpError::internal_error(format!("scope_rules task failed: {e}"), None))?;
            let mut payload = json!({
                "action": "scope_rules",
                "namespace": scope_ns.as_ref().map(Namespace::as_str),
                "active_rules": active,
                "count": active.len(),
            });
            if include_history && let Some(map) = payload.as_object_mut() {
                map.insert("history".to_owned(), json!(history));
            }
            Ok(CallToolResult::structured(payload))
        }
    }
}
