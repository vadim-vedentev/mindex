use crate::error::StoreError;
use mindex_core::{
    CaptureMode, CaptureSource, EdgeAssertion, EdgeKind, GitObjKind, MemoryId, MemoryItem,
    MemoryKind, Namespace, RefTarget, ScopeRule, ScopeRuleAction,
};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

#[derive(Serialize, Deserialize)]
struct WireCaptureSource<'a> {
    agent: Option<Cow<'a, str>>,
    session_id: Option<Cow<'a, str>>,
    mode: CaptureMode,
}

#[derive(Serialize, Deserialize)]
enum WireRefTarget<'a> {
    Memory {
        id: [u8; 16],
    },
    GitObject {
        repo: Option<Cow<'a, str>>,
        kind: GitObjKind,
        oid: Cow<'a, str>,
        path: Option<Cow<'a, str>>,
    },
    Session {
        agent: Option<Cow<'a, str>>,
        session_id: Cow<'a, str>,
        step: Option<u64>,
    },
    FileSpan {
        path: Cow<'a, str>,
        line_start: Option<u32>,
        line_end: Option<u32>,
    },
    Uri {
        scheme: Cow<'a, str>,
        value: Cow<'a, str>,
    },
}

#[derive(Serialize, Deserialize)]
struct WireMemoryItem<'a> {
    id: [u8; 16],
    created_at_ms: u64,
    namespace: Cow<'a, str>,
    kind: MemoryKind,
    summary: Cow<'a, str>,
    body: Cow<'a, str>,
    tags: Vec<Cow<'a, str>>,
    references: Vec<WireRefTarget<'a>>,
    source: WireCaptureSource<'a>,
    content_hash: u64,
    simhash: u64,
}

#[derive(Serialize, Deserialize)]
struct WireEdgeAssertion<'a> {
    id: [u8; 16],
    from: [u8; 16],
    to: [u8; 16],
    kind: EdgeKind,
    created_at_ms: u64,
    session_id: Option<Cow<'a, str>>,
    rationale: Option<Cow<'a, str>>,
}

#[derive(Serialize, Deserialize)]
struct WireScopeRule<'a> {
    id: [u8; 16],
    created_at_ms: u64,
    child: Cow<'a, str>,
    parent: Cow<'a, str>,
    action: ScopeRuleAction,
    session_id: Option<Cow<'a, str>>,
    rationale: Option<Cow<'a, str>>,
}

impl<'a> From<&'a RefTarget> for WireRefTarget<'a> {
    fn from(target: &'a RefTarget) -> Self {
        match target {
            RefTarget::Memory { id } => Self::Memory { id: id.to_bytes() },
            RefTarget::GitObject {
                repo,
                kind,
                oid,
                path,
            } => Self::GitObject {
                repo: repo.as_deref().map(Cow::Borrowed),
                kind: *kind,
                oid: Cow::Borrowed(oid.as_str()),
                path: path.as_deref().map(Cow::Borrowed),
            },
            RefTarget::Session {
                agent,
                session_id,
                step,
            } => Self::Session {
                agent: agent.as_deref().map(Cow::Borrowed),
                session_id: Cow::Borrowed(session_id.as_str()),
                step: *step,
            },
            RefTarget::FileSpan {
                path,
                line_start,
                line_end,
            } => Self::FileSpan {
                path: Cow::Borrowed(path.as_str()),
                line_start: *line_start,
                line_end: *line_end,
            },
            RefTarget::Uri { scheme, value } => Self::Uri {
                scheme: Cow::Borrowed(scheme.as_str()),
                value: Cow::Borrowed(value.as_str()),
            },
        }
    }
}

impl From<WireRefTarget<'_>> for RefTarget {
    fn from(wire: WireRefTarget<'_>) -> Self {
        match wire {
            WireRefTarget::Memory { id } => Self::Memory {
                id: MemoryId::from_bytes(id),
            },
            WireRefTarget::GitObject {
                repo,
                kind,
                oid,
                path,
            } => Self::GitObject {
                repo: repo.map(Cow::into_owned),
                kind,
                oid: oid.into_owned(),
                path: path.map(Cow::into_owned),
            },
            WireRefTarget::Session {
                agent,
                session_id,
                step,
            } => Self::Session {
                agent: agent.map(Cow::into_owned),
                session_id: session_id.into_owned(),
                step,
            },
            WireRefTarget::FileSpan {
                path,
                line_start,
                line_end,
            } => Self::FileSpan {
                path: path.into_owned(),
                line_start,
                line_end,
            },
            WireRefTarget::Uri { scheme, value } => Self::Uri {
                scheme: scheme.into_owned(),
                value: value.into_owned(),
            },
        }
    }
}

/// Encodes a `MemoryItem` using `postcard` without Serde tag/skip attributes.
pub fn encode_item(item: &MemoryItem) -> Result<Vec<u8>, StoreError> {
    let wire = WireMemoryItem {
        id: item.id.to_bytes(),
        created_at_ms: item.created_at_ms,
        namespace: Cow::Borrowed(item.namespace.as_str()),
        kind: item.kind,
        summary: Cow::Borrowed(item.summary.as_str()),
        body: Cow::Borrowed(item.body.as_str()),
        tags: item
            .tags
            .iter()
            .map(|t| Cow::Borrowed(t.as_str()))
            .collect(),
        references: item.references.iter().map(WireRefTarget::from).collect(),
        source: WireCaptureSource {
            agent: item.source.agent.as_deref().map(Cow::Borrowed),
            session_id: item.source.session_id.as_deref().map(Cow::Borrowed),
            mode: item.source.mode,
        },
        content_hash: item.content_hash,
        simhash: item.simhash,
    };
    Ok(postcard::to_stdvec(&wire)?)
}

/// Decodes a `MemoryItem` from `postcard` bytes stored in `SurrealKV`.
pub fn decode_item(bytes: &[u8]) -> Result<MemoryItem, StoreError> {
    let wire: WireMemoryItem<'_> = postcard::from_bytes(bytes)?;
    Ok(MemoryItem {
        id: MemoryId::from_bytes(wire.id),
        created_at_ms: wire.created_at_ms,
        namespace: Namespace::parse(wire.namespace.as_ref())?,
        kind: wire.kind,
        summary: wire.summary.into_owned(),
        body: wire.body.into_owned(),
        tags: wire.tags.into_iter().map(Cow::into_owned).collect(),
        references: wire.references.into_iter().map(RefTarget::from).collect(),
        source: CaptureSource {
            agent: wire.source.agent.map(Cow::into_owned),
            session_id: wire.source.session_id.map(Cow::into_owned),
            mode: wire.source.mode,
        },
        content_hash: wire.content_hash,
        simhash: wire.simhash,
    })
}

/// Encodes an `EdgeAssertion` using `postcard`.
pub fn encode_edge(edge: &EdgeAssertion) -> Result<Vec<u8>, StoreError> {
    let wire = WireEdgeAssertion {
        id: edge.id.to_bytes(),
        from: edge.from.to_bytes(),
        to: edge.to.to_bytes(),
        kind: edge.kind,
        created_at_ms: edge.created_at_ms,
        session_id: edge.session_id.as_deref().map(Cow::Borrowed),
        rationale: edge.rationale.as_deref().map(Cow::Borrowed),
    };
    Ok(postcard::to_stdvec(&wire)?)
}

/// Decodes an `EdgeAssertion` from `postcard` bytes stored in `SurrealKV`.
pub fn decode_edge(bytes: &[u8]) -> Result<EdgeAssertion, StoreError> {
    let wire: WireEdgeAssertion<'_> = postcard::from_bytes(bytes)?;
    Ok(EdgeAssertion {
        id: MemoryId::from_bytes(wire.id),
        from: MemoryId::from_bytes(wire.from),
        to: MemoryId::from_bytes(wire.to),
        kind: wire.kind,
        created_at_ms: wire.created_at_ms,
        session_id: wire.session_id.map(Cow::into_owned),
        rationale: wire.rationale.map(Cow::into_owned),
    })
}

/// Encodes an immutable `ScopeRule` using `postcard`.
pub fn encode_scope_rule(rule: &ScopeRule) -> Result<Vec<u8>, StoreError> {
    let wire = WireScopeRule {
        id: rule.id.to_bytes(),
        created_at_ms: rule.created_at_ms,
        child: Cow::Borrowed(rule.child.as_str()),
        parent: Cow::Borrowed(rule.parent.as_str()),
        action: rule.action,
        session_id: rule.session_id.as_deref().map(Cow::Borrowed),
        rationale: rule.rationale.as_deref().map(Cow::Borrowed),
    };
    Ok(postcard::to_stdvec(&wire)?)
}

/// Decodes a `ScopeRule` from `postcard` bytes stored in `SurrealKV`.
pub fn decode_scope_rule(bytes: &[u8]) -> Result<ScopeRule, StoreError> {
    let wire: WireScopeRule<'_> = postcard::from_bytes(bytes)?;
    Ok(ScopeRule {
        id: MemoryId::from_bytes(wire.id),
        created_at_ms: wire.created_at_ms,
        child: Namespace::parse(wire.child.as_ref())?,
        parent: Namespace::parse(wire.parent.as_ref())?,
        action: wire.action,
        session_id: wire.session_id.map(Cow::into_owned),
        rationale: wire.rationale.map(Cow::into_owned),
    })
}
