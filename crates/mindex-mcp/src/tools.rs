use chrono::Utc;
use mindex_core::{
    CaptureMode, CaptureSource, EdgeKind, GitObjKind, MAX_REFERENCES, MemoryDraft, MemoryId,
    MemoryKind, Namespace, RefTarget, RelationDraft, scan_secrets,
};
use mindex_query::{
    ContextRequest, DetailLevel, MemoryQuery, QueryEngine, RefQuery, StatusFilter, parse_date_bound,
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
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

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

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "snake_case")]
pub enum MemoryKindInput {
    Fact,
    Decision,
    Procedure,
    Pitfall,
    Observation,
    Task,
    SessionDigest,
}

impl From<MemoryKindInput> for MemoryKind {
    fn from(k: MemoryKindInput) -> Self {
        match k {
            MemoryKindInput::Fact => Self::Fact,
            MemoryKindInput::Decision => Self::Decision,
            MemoryKindInput::Procedure => Self::Procedure,
            MemoryKindInput::Pitfall => Self::Pitfall,
            MemoryKindInput::Observation => Self::Observation,
            MemoryKindInput::Task => Self::Task,
            MemoryKindInput::SessionDigest => Self::SessionDigest,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "snake_case")]
pub enum EdgeKindInput {
    Supersedes,
    Retracts,
    Resolves,
    Refines,
    Merges,
    SplitsFrom,
    Corroborates,
    Contradicts,
    Scopes,
    DependsOn,
    CausedBy,
    LeadsTo,
    RelatesTo,
}

impl From<EdgeKindInput> for EdgeKind {
    fn from(k: EdgeKindInput) -> Self {
        match k {
            EdgeKindInput::Supersedes => Self::Supersedes,
            EdgeKindInput::Retracts => Self::Retracts,
            EdgeKindInput::Resolves => Self::Resolves,
            EdgeKindInput::Refines => Self::Refines,
            EdgeKindInput::Merges => Self::Merges,
            EdgeKindInput::SplitsFrom => Self::SplitsFrom,
            EdgeKindInput::Corroborates => Self::Corroborates,
            EdgeKindInput::Contradicts => Self::Contradicts,
            EdgeKindInput::Scopes => Self::Scopes,
            EdgeKindInput::DependsOn => Self::DependsOn,
            EdgeKindInput::CausedBy => Self::CausedBy,
            EdgeKindInput::LeadsTo => Self::LeadsTo,
            EdgeKindInput::RelatesTo => Self::RelatesTo,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "snake_case")]
pub enum GitObjKindInput {
    Commit,
    Tree,
    Blob,
    Tag,
    Branch,
    Diff,
}

impl From<GitObjKindInput> for GitObjKind {
    fn from(k: GitObjKindInput) -> Self {
        match k {
            GitObjKindInput::Commit => Self::Commit,
            GitObjKindInput::Tree => Self::Tree,
            GitObjKindInput::Blob => Self::Blob,
            GitObjKindInput::Tag => Self::Tag,
            GitObjKindInput::Branch => Self::Branch,
            GitObjKindInput::Diff => Self::Diff,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema, Default)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "snake_case")]
pub enum CaptureModeInput {
    #[default]
    Auto,
    Explicit,
}

impl From<CaptureModeInput> for CaptureMode {
    fn from(m: CaptureModeInput) -> Self {
        match m {
            CaptureModeInput::Auto => Self::Auto,
            CaptureModeInput::Explicit => Self::Explicit,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RefTargetInput {
    Memory {
        id: String,
    },
    GitObject {
        #[serde(default)]
        repo: Option<String>,
        kind: GitObjKindInput,
        oid: String,
        #[serde(default)]
        path: Option<String>,
    },
    Session {
        #[serde(default)]
        agent: Option<String>,
        session_id: String,
        #[serde(default)]
        step: Option<u64>,
    },
    FileSpan {
        path: String,
        #[serde(default)]
        line_start: Option<u32>,
        #[serde(default)]
        line_end: Option<u32>,
    },
    Uri {
        scheme: String,
        value: String,
    },
}

impl TryFrom<RefTargetInput> for RefTarget {
    type Error = McpError;

    fn try_from(input: RefTargetInput) -> Result<Self, Self::Error> {
        match input {
            RefTargetInput::Memory { id } => {
                let parsed = parse_memory_id(&id)?;
                Ok(Self::Memory { id: parsed })
            }
            RefTargetInput::GitObject {
                repo,
                kind,
                oid,
                path,
            } => Ok(Self::GitObject {
                repo,
                kind: kind.into(),
                oid,
                path,
            }),
            RefTargetInput::Session {
                agent,
                session_id,
                step,
            } => Ok(Self::Session {
                agent,
                session_id,
                step,
            }),
            RefTargetInput::FileSpan {
                path,
                line_start,
                line_end,
            } => Ok(Self::FileSpan {
                path,
                line_start,
                line_end,
            }),
            RefTargetInput::Uri { scheme, value } => Ok(Self::Uri { scheme, value }),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct RelationInput {
    pub target_id: String,
    pub kind: EdgeKindInput,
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
    pub kind: Option<MemoryKindInput>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub references: Vec<RefTargetInput>,
    #[serde(default)]
    pub relations: Vec<RelationInput>,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct RememberArgs {
    pub items: OneOrMany<RememberItemInput>,
    #[serde(default)]
    pub capture_mode: Option<CaptureModeInput>,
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

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema, Default)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "snake_case")]
pub enum StatusFilterInput {
    #[default]
    ActiveOnly,
    IncludeInactive,
    ContestedOnly,
    TasksOpen,
}

impl From<StatusFilterInput> for StatusFilter {
    fn from(s: StatusFilterInput) -> Self {
        match s {
            StatusFilterInput::ActiveOnly => Self::ActiveOnly,
            StatusFilterInput::IncludeInactive => Self::IncludeInactive,
            StatusFilterInput::ContestedOnly => Self::ContestedOnly,
            StatusFilterInput::TasksOpen => Self::TasksOpen,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema, Default)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "snake_case")]
pub enum DetailLevelInput {
    #[default]
    Cards,
    Hybrid,
    Full,
}

impl From<DetailLevelInput> for DetailLevel {
    fn from(d: DetailLevelInput) -> Self {
        match d {
            DetailLevelInput::Cards => Self::Cards,
            DetailLevelInput::Hybrid => Self::Hybrid,
            DetailLevelInput::Full => Self::Full,
        }
    }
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
    pub reference: Option<RefFilterInput>,
    #[serde(default)]
    pub date_from: Option<String>,
    #[serde(default)]
    pub date_to: Option<String>,
    #[serde(default)]
    pub as_of: Option<String>,
    #[serde(default)]
    pub kinds: Option<Vec<MemoryKindInput>>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub status_filter: StatusFilterInput,
    #[serde(default = "default_associate_depth")]
    pub associate_depth: u8,
    #[serde(default = "default_true")]
    pub follow_supersedes: bool,
    #[serde(default)]
    pub detail: DetailLevelInput,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub max_tokens: Option<usize>,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct LinkArgs {
    #[serde(default)]
    pub from_id: Option<String>,
    pub to_id: String,
    pub kind: EdgeKindInput,
    #[serde(default)]
    pub rationale: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub references: Vec<RefTargetInput>,
    #[serde(default)]
    pub require_confirmation: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema, Default)]
#[schemars(crate = "rmcp::schemars")]
pub struct ContextArgs {
    #[serde(default)]
    pub namespace: Option<String>,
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
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
pub struct MaintainArgs {
    pub action: MaintainAction,
    #[serde(default)]
    pub path: Option<String>,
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

/// Returns the 7 MCP tool definitions with JSON Schema `2020-12` schemas and behavioral hints.
pub fn tool_definitions() -> Vec<Tool> {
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
            "Hybrid associative search combining Tantivy BM25 keywords, reference/date/namespace filters, multi-hop graph spreading activation, supersession resolution, and max_tokens packing.",
            tool_schema::<QueryArgs>(),
            true,
            true,
        ),
        make_tool(
            "memory_link",
            "Link Memories",
            "Append an immutable epistemic or associative edge assertion (supersedes, retracts, resolves, corroborates, contradicts, depends_on, etc.) between two memories.",
            tool_schema::<LinkArgs>(),
            false,
            false,
        ),
        make_tool(
            "memory_context",
            "Session Context Bootstrap",
            "Single-call session priming that packs key decisions, pitfalls, open tasks, active-file memories, and task matches into a strict token budget.",
            tool_schema::<ContextArgs>(),
            true,
            true,
        ),
        make_tool(
            "memory_namespaces",
            "List Memory Namespaces",
            "Discover domain namespaces and inspect active/superseded/retracted/contested counts and latest timestamps.",
            tool_schema::<NamespacesArgs>(),
            true,
            true,
        ),
        make_tool(
            "memory_maintain",
            "Maintain Memory Store",
            "Run store diagnostics, secret/graph scrub audit, Tantivy FTS rebuild, or JSONL snapshot export/import (supports SEP-2663 background task tracking via async_task=true).",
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
    params: CallToolRequestParams,
) -> Result<CallToolResponse, McpError> {
    match params.name.as_ref() {
        "memory_remember" => handle_remember(store, params).await.map(Into::into),
        "memory_get" => handle_get(query, params).map(Into::into),
        "memory_query" => handle_query(query, params).map(Into::into),
        "memory_link" => handle_link(store, params).await,
        "memory_context" => handle_context(query, params).map(Into::into),
        "memory_namespaces" => handle_namespaces(store, params).map(Into::into),
        "memory_maintain" => handle_maintain(store, tasks, client_supports_tasks, params).await,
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

    let mode: CaptureMode = args.capture_mode.unwrap_or_default().into();
    let top_session = extract_session_id(args.session_id.as_deref(), params.meta.as_ref());
    let top_agent = args
        .agent
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    let mut drafts = Vec::with_capacity(raw_items.len());
    for item in raw_items {
        let mut refs = Vec::with_capacity(item.references.len());
        for r in item.references {
            refs.push(RefTarget::try_from(r)?);
        }
        let has_session_ref = refs.iter().any(|r| matches!(r, RefTarget::Session { .. }));
        if !has_session_ref
            && refs.len() < MAX_REFERENCES
            && let Some(sid) = &top_session
        {
            refs.push(RefTarget::Session {
                agent: top_agent.clone(),
                session_id: sid.clone(),
                step: None,
            });
        }

        let mut relations = Vec::with_capacity(item.relations.len());
        for rel in item.relations {
            relations.push(RelationDraft {
                target_id: parse_memory_id(&rel.target_id)?,
                kind: rel.kind.into(),
                rationale: rel.rationale,
            });
        }

        drafts.push(MemoryDraft {
            summary: item.summary,
            body: item.body,
            namespace: item.namespace.unwrap_or_else(|| "default".to_owned()),
            kind: item.kind.map(Into::into).unwrap_or(MemoryKind::Observation),
            tags: item.tags,
            references: refs,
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
                    }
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

fn handle_get(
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

    let details = query
        .get_memories(
            &ids,
            args.include_relations,
            args.include_history,
            args.follow_supersedes,
            as_of_ms,
            args.neighbor_depth.unwrap_or(0).min(2),
        )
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

fn handle_query(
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
        reference: args.reference.map(|r| RefQuery {
            kind: r.kind.map(RefKindFilter::to_kind_byte),
            value: r.value,
        }),
        date_from_ms,
        date_to_ms,
        kinds: args
            .kinds
            .map(|ks| ks.into_iter().map(Into::into).collect()),
        tags: args.tags,
        status_filter: args.status_filter.into(),
        associate_depth: args.associate_depth.min(3),
        follow_supersedes: args.follow_supersedes,
        as_of_ms,
        detail: args.detail.into(),
        limit: args.limit.clamp(1, 50),
        max_tokens: args.max_tokens.or(Some(2000)),
    };

    let result = query
        .query(q)
        .map_err(|e| McpError::internal_error(e.to_string(), None))?;
    let val =
        serde_json::to_value(result).map_err(|e| McpError::internal_error(e.to_string(), None))?;
    Ok(CallToolResult::structured(val).with_meta(Some(cache_meta(0, "private"))))
}

fn confirm_mrtr_satisfied(responses: Option<&InputResponses>) -> bool {
    let Some(map) = responses else {
        return false;
    };
    let Some(entry) = map.get("confirm_link") else {
        return false;
    };
    entry
        .get("action")
        .and_then(Value::as_str)
        .is_some_and(|a| a == "accept")
        && entry
            .get("content")
            .and_then(|c| c.get("confirm"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
}

async fn handle_link(
    store: &Arc<MemoryStore>,
    params: CallToolRequestParams,
) -> Result<CallToolResponse, McpError> {
    let args: LinkArgs = decode_args(&params)?;
    let to_id = parse_memory_id(&args.to_id)?;
    let edge_kind: EdgeKind = args.kind.into();
    let session_id = extract_session_id(args.session_id.as_deref(), params.meta.as_ref());

    let Some((_target_item, target_state)) = store
        .get(to_id)
        .map_err(|e| McpError::internal_error(e.to_string(), None))?
    else {
        return Ok(CallToolResult::structured_error(json!({
            "error": "memory_not_found",
            "message": format!("target memory {to_id} does not exist"),
        }))
        .into());
    };

    if args.require_confirmation && !confirm_mrtr_satisfied(params.input_responses.as_ref()) {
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

    let from_id = match args.from_id.as_deref() {
        Some(raw) => parse_memory_id(raw)?,
        None => {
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
            let mut refs = Vec::with_capacity(args.references.len());
            for r in args.references {
                refs.push(RefTarget::try_from(r)?);
            }
            let draft = MemoryDraft {
                summary: None,
                body: Some(rationale.to_owned()),
                namespace: args.namespace.unwrap_or_else(|| "default".to_owned()),
                kind: MemoryKind::Observation,
                tags: Vec::new(),
                references: refs,
                source: CaptureSource {
                    agent: None,
                    session_id: session_id.clone(),
                    mode: CaptureMode::Explicit,
                },
                relations: Vec::new(),
            };
            match store.remember(draft).await {
                Ok(outcome) => outcome.item.id,
                Err(err) => {
                    return Ok(CallToolResult::structured_error(json!({
                        "error": "inline_anchor_failed",
                        "message": err.to_string(),
                    }))
                    .into());
                }
            }
        }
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

fn handle_context(
    query: &Arc<QueryEngine>,
    params: CallToolRequestParams,
) -> Result<CallToolResult, McpError> {
    let args: ContextArgs = decode_args(&params)?;
    let namespace = match args.namespace.as_deref() {
        Some(raw) => {
            Some(Namespace::parse(raw).map_err(|e| McpError::invalid_params(e.to_string(), None))?)
        }
        None => None,
    };
    let session_id = extract_session_id(args.session_id.as_deref(), params.meta.as_ref());

    let res = query
        .context_bundle(ContextRequest {
            namespace,
            session_id,
            git_branch: args.git_branch,
            active_files: args.active_files,
            task_hint: args.task_hint,
            max_tokens: args.max_tokens.unwrap_or(1800),
        })
        .map_err(|e| McpError::internal_error(e.to_string(), None))?;

    let val =
        serde_json::to_value(res).map_err(|e| McpError::internal_error(e.to_string(), None))?;
    Ok(CallToolResult::structured(val).with_meta(Some(cache_meta(0, "private"))))
}

fn handle_namespaces(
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
    let list = store.namespace_stats(prefix.as_ref());
    Ok(CallToolResult::structured(json!({
        "namespaces": list,
        "count": list.len(),
    })))
}

async fn handle_maintain(
    store: &Arc<MemoryStore>,
    tasks: &TaskManager,
    client_supports_tasks: bool,
    params: CallToolRequestParams,
) -> Result<CallToolResponse, McpError> {
    let args: MaintainArgs = decode_args(&params)?;
    if args.async_task && client_supports_tasks {
        let store_bg = Arc::clone(store);
        let action = args.action;
        let path = args.path.clone();
        let options = TaskOptions::new()
            .with_status_message(format!("running mindex maintenance: {action:?}"));
        let task = tasks.spawn(options, move |_ctx| {
            Box::pin(async move {
                run_maintain_action(&store_bg, action, path.as_deref())
                    .await
                    .map_err(TaskExit::Error)
            })
        });
        return Ok(CallToolResponse::Task(CreateTaskResult::new(task)));
    }

    let result = run_maintain_action(store, args.action, args.path.as_deref()).await?;
    Ok(result.into())
}

async fn run_maintain_action(
    store: &Arc<MemoryStore>,
    action: MaintainAction,
    path: Option<&str>,
) -> Result<CallToolResult, McpError> {
    match action {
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
            let recent_ids = store
                .scan_by_date(None, None, 10_000)
                .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            let items = store
                .get_many(&recent_ids)
                .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            let mut secret_flags = Vec::new();
            let mut missing_edge_peers = Vec::new();
            for (item, _) in &items {
                if let Err(err) =
                    scan_secrets(&item.summary).and_then(|()| scan_secrets(&item.body))
                {
                    secret_flags.push(json!({ "id": item.id, "rule": err.to_string() }));
                }
                for edge in store.edges_out(item.id).iter() {
                    if !store.hot_graph().contains(edge.peer) {
                        missing_edge_peers
                            .push(json!({ "from": item.id, "missing_to": edge.peer }));
                    }
                }
            }
            Ok(CallToolResult::structured(json!({
                "stats": stats,
                "audited_items": items.len(),
                "secret_flags": secret_flags,
                "missing_edge_peers": missing_edge_peers,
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
            let Some(p) = path.map(str::trim).filter(|s| !s.is_empty()) else {
                return Ok(CallToolResult::structured_error(json!({
                    "error": "missing_path",
                    "message": "path is required for export_jsonl",
                })));
            };
            let exported = store
                .export_jsonl(&PathBuf::from(p))
                .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            Ok(CallToolResult::structured(json!({
                "action": "export_jsonl",
                "path": p,
                "records_exported": exported,
            })))
        }
        MaintainAction::ImportJsonl => {
            let Some(p) = path.map(str::trim).filter(|s| !s.is_empty()) else {
                return Ok(CallToolResult::structured_error(json!({
                    "error": "missing_path",
                    "message": "path is required for import_jsonl",
                })));
            };
            let (memories, edges) = store
                .import_jsonl(&PathBuf::from(p))
                .await
                .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            Ok(CallToolResult::structured(json!({
                "action": "import_jsonl",
                "path": p,
                "memories_imported": memories,
                "edges_imported": edges,
            })))
        }
    }
}
