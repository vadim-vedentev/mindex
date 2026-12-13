use crate::error::QueryError;
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use mindex_core::{
    EdgeAssertion, EffectiveState, MemoryCard, MemoryId, MemoryItem, MemoryKind, Namespace,
};
use mindex_store::RefMatchMode;
use serde::{Deserialize, Serialize};

/// Filter governing which `EffectiveState` variants appear in query results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum StatusFilter {
    #[default]
    ActiveOnly,
    IncludeInactive,
    ContestedOnly,
    TasksOpen,
}

/// Controls how much payload each hit carries to protect agent context windows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum DetailLevel {
    #[default]
    Cards,
    Hybrid,
    Full,
}

/// Optional reference filter criteria.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefQuery {
    pub kind: Option<u8>,
    pub value: String,
    #[serde(default)]
    pub match_mode: RefMatchMode,
}

/// Unified associative & filtered query request.
#[derive(Debug, Clone)]
pub struct MemoryQuery {
    pub query: Option<String>,
    pub seed_id: Option<MemoryId>,
    pub namespace: Option<Namespace>,
    pub include_sub_namespaces: bool,
    pub include_ancestors: bool,
    pub fallback_namespaces: Vec<Namespace>,
    pub use_scope_rules: bool,
    pub allow_cross_scope_activation: bool,
    pub reference: Option<RefQuery>,
    pub date_from_ms: Option<u64>,
    pub date_to_ms: Option<u64>,
    pub kinds: Option<Vec<MemoryKind>>,
    pub tags: Vec<String>,
    pub status_filter: StatusFilter,
    pub associate_depth: u8,
    pub follow_supersedes: bool,
    pub as_of_ms: Option<u64>,
    pub detail: DetailLevel,
    pub limit: usize,
    pub max_tokens: Option<usize>,
    pub cursor: Option<String>,
}

impl Default for MemoryQuery {
    fn default() -> Self {
        Self {
            query: None,
            seed_id: None,
            namespace: None,
            include_sub_namespaces: true,
            include_ancestors: false,
            fallback_namespaces: Vec::new(),
            use_scope_rules: true,
            allow_cross_scope_activation: false,
            reference: None,
            date_from_ms: None,
            date_to_ms: None,
            kinds: None,
            tags: Vec::new(),
            status_filter: StatusFilter::ActiveOnly,
            associate_depth: 1,
            follow_supersedes: true,
            as_of_ms: None,
            detail: DetailLevel::Cards,
            limit: 10,
            max_tokens: Some(2000),
            cursor: None,
        }
    }
}

/// Ranked result item returned by associative search.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryHit {
    pub card: MemoryCard,
    pub score: f32,
    pub bm25_score: f32,
    pub activation_score: f32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub association_reasons: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub supersedes_matched: Vec<MemoryId>,
}

/// Complete response from `QueryEngine::query`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryResult {
    pub hits: Vec<QueryHit>,
    pub total_candidates: usize,
    pub estimated_tokens: usize,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Full memory detail returned by `memory_get`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryDetail {
    pub item: MemoryItem,
    pub effective_state: EffectiveState,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scope_qualifiers: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<EdgeAssertion>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub history_chain: Vec<MemoryId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub neighbors: Vec<QueryHit>,
}

/// Parameters for `memory_context` session priming.
#[derive(Debug, Clone)]
pub struct ContextRequest {
    pub namespace: Option<Namespace>,
    pub include_ancestors: bool,
    pub fallback_namespaces: Vec<Namespace>,
    pub use_scope_rules: bool,
    pub session_id: Option<String>,
    pub git_branch: Option<String>,
    pub active_files: Vec<String>,
    pub task_hint: Option<String>,
    pub max_tokens: usize,
}

impl Default for ContextRequest {
    fn default() -> Self {
        Self {
            namespace: None,
            include_ancestors: true,
            fallback_namespaces: Vec::new(),
            use_scope_rules: true,
            session_id: None,
            git_branch: None,
            active_files: Vec::new(),
            task_hint: None,
            max_tokens: 0,
        }
    }
}

/// Parses RFC-3339 timestamps, `YYYY-MM-DD`, epoch millis, or relative offsets (`-7d`, `-24h`, `-30m`).
pub fn parse_date_bound(raw: &str, is_upper_bound: bool) -> Result<u64, QueryError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(QueryError::InvalidDate(raw.to_owned()));
    }
    if let Ok(ms) = trimmed.parse::<u64>() {
        return Ok(ms);
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.timestamp_millis().max(0) as u64);
    }
    if let Ok(date) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        let naive = if is_upper_bound {
            date.and_hms_milli_opt(23, 59, 59, 999)
        } else {
            date.and_hms_milli_opt(0, 0, 0, 0)
        }
        .ok_or_else(|| QueryError::InvalidDate(raw.to_owned()))?;
        return Ok(Utc.from_utc_datetime(&naive).timestamp_millis().max(0) as u64);
    }
    if let Some(rest) = trimmed.strip_prefix('-')
        && let Some(unit) = rest.chars().next_back()
    {
        let num_str = &rest[..rest.len() - unit.len_utf8()];
        if num_str.is_empty() || !num_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(QueryError::InvalidDate(raw.to_owned()));
        }
        let qty: i64 = num_str
            .parse()
            .map_err(|_| QueryError::InvalidDate(raw.to_owned()))?;
        let secs = match unit {
            'd' | 'D' => qty.saturating_mul(86_400),
            'h' | 'H' => qty.saturating_mul(3_600),
            'm' | 'M' => qty.saturating_mul(60),
            's' | 'S' => qty,
            _ => return Err(QueryError::InvalidDate(raw.to_owned())),
        };
        let target_ms = Utc::now()
            .timestamp_millis()
            .saturating_sub(secs.saturating_mul(1000))
            .max(0);
        return Ok(target_ms as u64);
    }
    Err(QueryError::InvalidDate(raw.to_owned()))
}
