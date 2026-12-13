use crate::epistemic::{EdgeAssertion, EffectiveState};
use crate::error::CoreError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;
use std::sync::Mutex;
use ulid::Ulid;

static ULID_GEN: Mutex<ulid::Generator> = Mutex::new(ulid::Generator::new());

/// Monotonic time-ordered unique identifier backed by a 128-bit ULID.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemoryId(pub Ulid);

impl MemoryId {
    /// Generates a new monotonic ULID with current UTC millisecond timestamp and CSPRNG entropy.
    #[must_use]
    pub fn new() -> Self {
        let mut guard = match ULID_GEN.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Ok(u) = guard.generate() {
            Self(u)
        } else {
            Self(Ulid::new())
        }
    }

    /// Extracts the 48-bit UTC millisecond timestamp encoded in this ULID.
    #[must_use]
    pub fn timestamp_ms(&self) -> u64 {
        self.0.timestamp_ms()
    }

    /// Returns the big-endian 16-byte representation suitable for sorted KV keys.
    #[must_use]
    pub fn to_bytes(&self) -> [u8; 16] {
        self.0.to_bytes()
    }

    /// Reconstructs a `MemoryId` from raw 16-byte big-endian representation.
    #[must_use]
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Ulid::from_bytes(bytes))
    }

    /// Constructs the minimum ULID for a given millisecond timestamp (for range scan bounds).
    #[must_use]
    pub fn min_for_timestamp_ms(ms: u64) -> Self {
        let clamped = u128::from(ms) << 80;
        Self(Ulid::from(clamped))
    }

    /// Constructs the maximum ULID for a given millisecond timestamp (for range scan bounds).
    #[must_use]
    pub fn max_for_timestamp_ms(ms: u64) -> Self {
        let clamped = (u128::from(ms) << 80) | ((1_u128 << 80) - 1);
        Self(Ulid::from(clamped))
    }
}

impl Default for MemoryId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for MemoryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MemoryId({})", self.0)
    }
}

impl fmt::Display for MemoryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for MemoryId {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ulid::from_string(s.trim())
            .map(Self)
            .map_err(|_| CoreError::InvalidId(s.to_owned()))
    }
}

impl Serialize for MemoryId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            serializer.serialize_str(&self.0.to_string())
        } else {
            self.0.to_bytes().serialize(serializer)
        }
    }
}

impl<'de> Deserialize<'de> for MemoryId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            let s = String::deserialize(deserializer)?;
            Self::from_str(&s).map_err(serde::de::Error::custom)
        } else {
            let bytes = <[u8; 16]>::deserialize(deserializer)?;
            Ok(Self::from_bytes(bytes))
        }
    }
}

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for MemoryId {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "MemoryId".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "description": "26-character ULID memory identifier"
        })
    }
}

/// Validated hierarchical domain namespace (`"repo/mindex/storage"`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Namespace(String);

impl Namespace {
    pub const MAX_BYTES: usize = 128;

    /// Canonical top-level root segments recommended across local stores.
    pub const CANONICAL_ROOTS: &[&str] = &[
        "repo", "user", "host", "lang", "org", "session", "test", "default",
    ];

    /// Parses and normalizes a namespace string (`"default"` when empty/whitespace).
    pub fn parse(raw: &str) -> Result<Self, CoreError> {
        let trimmed = raw.trim().trim_matches('/');
        if trimmed.is_empty() {
            return Ok(Self("default".to_owned()));
        }
        let normalized = trimmed.to_ascii_lowercase();
        if normalized.len() > Self::MAX_BYTES {
            return Err(CoreError::InvalidNamespace(raw.to_owned()));
        }
        for seg in normalized.split('/') {
            if seg.is_empty()
                || !seg.bytes().all(|b| {
                    b.is_ascii_lowercase()
                        || b.is_ascii_digit()
                        || b == b'_'
                        || b == b'-'
                        || b == b'.'
                })
            {
                return Err(CoreError::InvalidNamespace(raw.to_owned()));
            }
        }
        Ok(Self(normalized))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the leading `/`-delimited root segment (`"repo/mindex/storage"` -> `"repo"`).
    #[must_use]
    pub fn root_segment(&self) -> &str {
        self.0.split('/').next().unwrap_or(self.0.as_str())
    }

    /// Returns the number of `/`-delimited segments (`"repo/mindex/storage"` -> `3`).
    #[must_use]
    pub fn depth(&self) -> usize {
        self.0.split('/').count()
    }

    /// Returns `true` when the root segment belongs to [`Self::CANONICAL_ROOTS`].
    #[must_use]
    pub fn is_canonical_root(&self) -> bool {
        Self::CANONICAL_ROOTS.contains(&self.root_segment())
    }

    /// Returns strict parent ancestors from nearest parent to root
    /// (`"repo/mindex/storage"` -> `["repo/mindex", "repo"]`).
    #[must_use]
    pub fn ancestors(&self) -> Vec<Self> {
        let mut out = Vec::new();
        let mut slice = self.0.as_str();
        while let Some((parent, _)) = slice.rsplit_once('/') {
            out.push(Self(parent.to_owned()));
            slice = parent;
        }
        out
    }

    /// Returns `true` if `self` equals `prefix` or is a hierarchical child (`"prefix/..."`).
    #[must_use]
    pub fn matches_prefix(&self, prefix: &Self) -> bool {
        self.0 == prefix.0
            || (self.0.starts_with(&prefix.0)
                && self.0.as_bytes().get(prefix.0.len()) == Some(&b'/'))
    }

    /// Returns `true` if `self` matches `target` under exact, downward-child, and/or upward-ancestor rules.
    #[must_use]
    pub fn matches_lineage(
        &self,
        target: &Self,
        include_children: bool,
        include_ancestors: bool,
    ) -> bool {
        if self == target {
            return true;
        }
        if include_children && self.matches_prefix(target) {
            return true;
        }
        include_ancestors && target.matches_prefix(self)
    }
}

/// Single scope layer participating in a resolved [`ScopeFilter`].
#[derive(Debug, Clone, PartialEq)]
pub struct ScopeLayer {
    pub namespace: Namespace,
    pub include_children: bool,
    pub include_ancestors: bool,
    pub weight: f32,
}

/// Ordered specificity-weighted scope matcher shared across storage, FTS, and query planning.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ScopeFilter {
    pub layers: Vec<ScopeLayer>,
}

impl ScopeFilter {
    /// Creates an unscoped filter matching all namespaces with weight `1.0`.
    #[must_use]
    pub const fn unscoped() -> Self {
        Self { layers: Vec::new() }
    }

    /// Creates a single-namespace scope filter.
    #[must_use]
    pub fn single(namespace: Namespace, include_children: bool, include_ancestors: bool) -> Self {
        Self {
            layers: vec![ScopeLayer {
                namespace,
                include_children,
                include_ancestors,
                weight: 1.0,
            }],
        }
    }

    #[must_use]
    pub fn is_unscoped(&self) -> bool {
        self.layers.is_empty()
    }

    /// Returns `true` when `candidate` is permitted by this scope filter.
    #[must_use]
    pub fn matches(&self, candidate: &Namespace) -> bool {
        self.layers.is_empty()
            || self.layers.iter().any(|layer| {
                candidate.matches_lineage(
                    &layer.namespace,
                    layer.include_children,
                    layer.include_ancestors,
                )
            })
    }

    /// Computes the ranking specificity multiplier in `[0.55, 1.0]` for `candidate` (`0.0` if out of scope).
    #[must_use]
    pub fn specificity_weight(&self, candidate: &Namespace) -> f32 {
        if self.layers.is_empty() {
            return 1.0;
        }
        let mut best = 0.0_f32;
        for layer in &self.layers {
            if candidate == &layer.namespace
                || (layer.include_children && candidate.matches_prefix(&layer.namespace))
            {
                best = best.max(layer.weight);
            } else if layer.include_ancestors && layer.namespace.matches_prefix(candidate) {
                let delta = layer.namespace.depth().saturating_sub(candidate.depth());
                let decayed = (layer.weight * 0.85_f32.powi(delta.min(4) as i32)).max(0.55);
                best = best.max(decayed);
            }
        }
        best
    }
}

/// Action recorded by an immutable append-only [`ScopeRule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ScopeRuleAction {
    Inherit,
    Uninherit,
}

/// Immutable timestamped scope-inheritance rule persisted under `0x0B`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeRule {
    pub id: MemoryId,
    pub created_at_ms: u64,
    pub child: Namespace,
    pub parent: Namespace,
    pub action: ScopeRuleAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rationale: Option<String>,
}

impl Default for Namespace {
    fn default() -> Self {
        Self("default".to_owned())
    }
}

impl fmt::Display for Namespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Semantic category of an atomic memory item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum MemoryKind {
    Fact,
    Decision,
    Procedure,
    Pitfall,
    #[default]
    Observation,
    Task,
    SessionDigest,
}

impl MemoryKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fact => "fact",
            Self::Decision => "decision",
            Self::Procedure => "procedure",
            Self::Pitfall => "pitfall",
            Self::Observation => "observation",
            Self::Task => "task",
            Self::SessionDigest => "session_digest",
        }
    }

    #[must_use]
    pub const fn to_byte(self) -> u8 {
        match self {
            Self::Fact => 1,
            Self::Decision => 2,
            Self::Procedure => 3,
            Self::Pitfall => 4,
            Self::Observation => 5,
            Self::Task => 6,
            Self::SessionDigest => 7,
        }
    }

    #[must_use]
    pub const fn from_byte(b: u8) -> Option<Self> {
        match b {
            1 => Some(Self::Fact),
            2 => Some(Self::Decision),
            3 => Some(Self::Procedure),
            4 => Some(Self::Pitfall),
            5 => Some(Self::Observation),
            6 => Some(Self::Task),
            7 => Some(Self::SessionDigest),
            _ => None,
        }
    }
}

/// Git object subtype for structured VCS references.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum GitObjKind {
    Commit,
    Tree,
    Blob,
    Tag,
    Branch,
    Diff,
}

impl GitObjKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Commit => "commit",
            Self::Tree => "tree",
            Self::Blob => "blob",
            Self::Tag => "tag",
            Self::Branch => "branch",
            Self::Diff => "diff",
        }
    }
}

/// Canonical external or internal reference attached to a memory item.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RefTarget {
    Memory {
        id: MemoryId,
    },
    GitObject {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repo: Option<String>,
        kind: GitObjKind,
        oid: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        path: Option<String>,
    },
    Session {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<String>,
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        step: Option<u64>,
    },
    FileSpan {
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        line_start: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        line_end: Option<u32>,
    },
    Uri {
        scheme: String,
        value: String,
    },
}

impl RefTarget {
    pub const KIND_MEMORY: u8 = 1;
    pub const KIND_GIT_OBJECT: u8 = 2;
    pub const KIND_SESSION: u8 = 3;
    pub const KIND_FILE_SPAN: u8 = 4;
    pub const KIND_URI: u8 = 5;

    /// Normalizes path separators, git OID casing, rejects NUL bytes, and validates non-empty identifiers.
    pub fn normalize(self) -> Result<Self, CoreError> {
        self.visit_text_fields(|s| {
            if s.contains('\0') {
                Err(CoreError::InvalidReference(
                    "reference fields cannot contain NUL bytes".to_owned(),
                ))
            } else {
                Ok(())
            }
        })?;
        match self {
            Self::Memory { id } => Ok(Self::Memory { id }),
            Self::GitObject {
                repo,
                kind,
                oid,
                path,
            } => {
                let oid_norm = oid.trim().to_ascii_lowercase();
                if oid_norm.is_empty() {
                    return Err(CoreError::InvalidReference(
                        "git_object.oid must be non-empty".to_owned(),
                    ));
                }
                let repo_norm = repo
                    .map(|r| r.trim().to_ascii_lowercase())
                    .filter(|r| !r.is_empty());
                let path_norm = path
                    .map(|p| normalize_posix_path(&p))
                    .filter(|p| !p.is_empty());
                Ok(Self::GitObject {
                    repo: repo_norm,
                    kind,
                    oid: oid_norm,
                    path: path_norm,
                })
            }
            Self::Session {
                agent,
                session_id,
                step,
            } => {
                let sid = session_id.trim().to_owned();
                if sid.is_empty() {
                    return Err(CoreError::InvalidReference(
                        "session.session_id must be non-empty".to_owned(),
                    ));
                }
                let agent_norm = agent
                    .map(|a| a.trim().to_ascii_lowercase())
                    .filter(|a| !a.is_empty());
                Ok(Self::Session {
                    agent: agent_norm,
                    session_id: sid,
                    step,
                })
            }
            Self::FileSpan {
                path,
                line_start,
                line_end,
            } => {
                let norm = normalize_posix_path(&path);
                if norm.is_empty() {
                    return Err(CoreError::InvalidReference(
                        "file_span.path must be non-empty".to_owned(),
                    ));
                }
                Ok(Self::FileSpan {
                    path: norm,
                    line_start,
                    line_end,
                })
            }
            Self::Uri { scheme, value } => {
                let scheme_norm = scheme.trim().to_ascii_lowercase();
                let val_norm = value.trim().to_owned();
                if scheme_norm.is_empty() || val_norm.is_empty() {
                    return Err(CoreError::InvalidReference(
                        "uri.scheme and uri.value must be non-empty".to_owned(),
                    ));
                }
                Ok(Self::Uri {
                    scheme: scheme_norm,
                    value: val_norm,
                })
            }
        }
    }

    /// Produces `(ref_kind_byte, canonical_lookup_key)` used for `0x05ref:` index entries
    /// and shared-reference associative bridge keys.
    #[must_use]
    pub fn canonical_index_key(&self) -> (u8, String) {
        match self {
            Self::Memory { id } => (Self::KIND_MEMORY, id.to_string()),
            Self::GitObject {
                repo, kind, oid, ..
            } => {
                let key = match repo {
                    Some(r) if !r.is_empty() => format!("{}:{oid}@{r}", kind.as_str()),
                    _ => format!("{}:{oid}", kind.as_str()),
                };
                (Self::KIND_GIT_OBJECT, key)
            }
            Self::Session { session_id, .. } => (Self::KIND_SESSION, session_id.clone()),
            Self::FileSpan { path, .. } => (Self::KIND_FILE_SPAN, path.clone()),
            Self::Uri { scheme, value } => (Self::KIND_URI, format!("{scheme}:{value}")),
        }
    }

    /// Produces a searchable plain-text summary for full-text indexing.
    #[must_use]
    pub fn search_tokens(&self) -> String {
        match self {
            Self::Memory { id } => format!("mem {id}"),
            Self::GitObject {
                repo,
                kind,
                oid,
                path,
            } => {
                let mut parts = vec!["git".to_owned(), kind.as_str().to_owned(), oid.clone()];
                if let Some(r) = repo {
                    parts.push(r.clone());
                }
                if let Some(p) = path {
                    parts.push(p.clone());
                }
                parts.join(" ")
            }
            Self::Session {
                agent, session_id, ..
            } => match agent {
                Some(a) => format!("session {a} {session_id}"),
                None => format!("session {session_id}"),
            },
            Self::FileSpan { path, .. } => format!("file {path}"),
            Self::Uri { scheme, value } => format!("{scheme} {value}"),
        }
    }

    /// Associative bridge weight when two distinct memories share this reference.
    #[must_use]
    pub const fn shared_bridge_weight(&self) -> f32 {
        match self {
            Self::Memory { .. } => 0.70,
            Self::GitObject { .. } | Self::FileSpan { .. } | Self::Uri { .. } => 0.50,
            Self::Session { .. } => 0.35,
        }
    }

    /// Visits all user-supplied text fields inside this reference for validation or secret scanning.
    pub fn visit_text_fields<E>(&self, mut f: impl FnMut(&str) -> Result<(), E>) -> Result<(), E> {
        match self {
            Self::Memory { .. } => Ok(()),
            Self::GitObject {
                repo, oid, path, ..
            } => {
                if let Some(r) = repo {
                    f(r)?;
                }
                f(oid)?;
                if let Some(p) = path {
                    f(p)?;
                }
                Ok(())
            }
            Self::Session {
                agent, session_id, ..
            } => {
                if let Some(a) = agent {
                    f(a)?;
                }
                f(session_id)?;
                Ok(())
            }
            Self::FileSpan { path, .. } => f(path),
            Self::Uri { scheme, value } => {
                f(scheme)?;
                f(value)
            }
        }
    }
}

/// Normalizes redundant `./`, `\`, and repeated `/` components without filesystem I/O.
#[must_use]
pub fn normalize_posix_path(raw: &str) -> String {
    let replaced = raw.trim().replace('\\', "/");
    let mut parts: Vec<&str> = Vec::new();
    for seg in replaced.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if !parts.is_empty() && parts.last() != Some(&"..") {
                    parts.pop();
                } else if !replaced.starts_with('/') {
                    parts.push("..");
                }
            }
            other => parts.push(other),
        }
    }
    if replaced.starts_with('/') {
        format!("/{}", parts.join("/"))
    } else {
        parts.join("/")
    }
}

/// How the memory was captured during an agent run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum CaptureMode {
    #[default]
    Auto,
    Explicit,
}

/// Attribution metadata stored alongside the immutable memory item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct CaptureSource {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default)]
    pub mode: CaptureMode,
}

/// Immutable memory record persisted in `SurrealKV`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryItem {
    pub id: MemoryId,
    pub created_at_ms: u64,
    pub namespace: Namespace,
    pub kind: MemoryKind,
    pub summary: String,
    pub body: String,
    pub tags: Vec<String>,
    pub references: Vec<RefTarget>,
    pub source: CaptureSource,
    pub content_hash: u64,
    pub simhash: u64,
}

/// Compact context-window projection returned by default in search/associative recall.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoryCard {
    pub id: MemoryId,
    pub created_at_ms: u64,
    pub namespace: Namespace,
    pub kind: MemoryKind,
    pub effective_state: EffectiveState,
    pub summary: String,
    pub tags: Vec<String>,
    pub ref_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scope_qualifiers: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub references: Vec<RefTarget>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<EdgeAssertion>,
}
