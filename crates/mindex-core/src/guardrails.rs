use crate::epistemic::{EdgeAssertion, EdgeKind};
use crate::error::CoreError;
use crate::types::{
    CaptureMode, CaptureSource, MemoryId, MemoryItem, MemoryKind, Namespace, RefTarget,
};
use regex::Regex;
use std::sync::LazyLock;
use xxhash_rust::xxh3::xxh3_64;

pub const MAX_SUMMARY_BYTES: usize = 280;
pub const SOFT_BODY_BYTES: usize = 2048;
pub const MAX_BODY_BYTES: usize = 8192;
pub const MAX_TAGS: usize = 16;
pub const MAX_TAG_BYTES: usize = 48;
pub const MAX_REFERENCES: usize = 32;

/// Input draft used to construct and validate a readonly `MemoryItem` plus optional initial edges.
#[derive(Debug, Clone)]
pub struct MemoryDraft {
    pub summary: Option<String>,
    pub body: Option<String>,
    pub namespace: String,
    pub kind: MemoryKind,
    pub tags: Vec<String>,
    pub references: Vec<RefTarget>,
    pub source: CaptureSource,
    pub relations: Vec<RelationDraft>,
}

/// Initial outbound edge declared at memory creation time.
#[derive(Debug, Clone)]
pub struct RelationDraft {
    pub target_id: MemoryId,
    pub kind: EdgeKind,
    pub rationale: Option<String>,
}

static SECRET_RULES: LazyLock<Vec<(&'static str, Regex)>> = LazyLock::new(|| {
    let patterns: &[(&'static str, &str)] = &[
        ("pem_private_key", r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----"),
        (
            "sk_api_key",
            r"\bsk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_-]{20,}\b",
        ),
        (
            "github_pat",
            r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b",
        ),
        ("github_fine_pat", r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"),
        ("aws_access_key", r"\bAKIA[0-9A-Z]{16}\b"),
        ("slack_token", r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
        (
            "bearer_jwt",
            r"(?i)\bbearer\s+eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b",
        ),
    ];
    patterns
        .iter()
        .filter_map(|(name, pat)| Regex::new(pat).ok().map(|re| (*name, re)))
        .collect()
});

/// Scans text for common credentials/secrets before persisting memories.
pub fn scan_secrets(text: &str) -> Result<(), CoreError> {
    for (rule, re) in SECRET_RULES.iter() {
        if re.is_match(text) {
            return Err(CoreError::SecretDetected { rule });
        }
    }
    Ok(())
}

/// Estimates token count conservatively using `ceil(bytes / 3.8)`.
#[must_use]
pub const fn estimate_tokens(bytes: usize) -> usize {
    (bytes * 10).div_ceil(38)
}

/// Validates and builds a canonical readonly `MemoryItem` and its initial `EdgeAssertion`s.
pub fn validate_and_build(
    draft: MemoryDraft,
) -> Result<(MemoryItem, Vec<EdgeAssertion>), CoreError> {
    let id = MemoryId::new();
    let created_at_ms = id.timestamp_ms();
    let namespace = Namespace::parse(&draft.namespace)?;

    let body = draft.body.unwrap_or_default().trim().to_owned();
    if body.len() > MAX_BODY_BYTES {
        return Err(CoreError::BodyTooLong {
            len: body.len(),
            max: MAX_BODY_BYTES,
        });
    }

    let raw_summary = draft.summary.unwrap_or_default().trim().to_owned();
    let summary = if raw_summary.is_empty() {
        if body.is_empty() {
            return Err(CoreError::EmptyContent);
        }
        derive_summary_from_body(&body)
    } else {
        if raw_summary.len() > MAX_SUMMARY_BYTES {
            return Err(CoreError::SummaryTooLong {
                len: raw_summary.len(),
                max: MAX_SUMMARY_BYTES,
            });
        }
        raw_summary
    };

    scan_secrets(&summary)?;
    scan_secrets(&body)?;

    if draft.tags.len() > MAX_TAGS {
        return Err(CoreError::TooManyTags {
            count: draft.tags.len(),
            max: MAX_TAGS,
        });
    }
    let mut tags = Vec::with_capacity(draft.tags.len());
    for raw_tag in draft.tags {
        let norm = raw_tag.trim().to_ascii_lowercase();
        if norm.is_empty() || norm.len() > MAX_TAG_BYTES || norm.contains('\0') {
            return Err(CoreError::InvalidTag {
                len: norm.len(),
                tag: raw_tag,
                max: MAX_TAG_BYTES,
            });
        }
        if !tags.contains(&norm) {
            tags.push(norm);
        }
    }

    if draft.references.len() > MAX_REFERENCES {
        return Err(CoreError::TooManyReferences {
            count: draft.references.len(),
            max: MAX_REFERENCES,
        });
    }
    let mut references = Vec::with_capacity(draft.references.len() + 1);
    for r in draft.references {
        let norm = r.normalize()?;
        if !references.contains(&norm) {
            references.push(norm);
        }
    }

    // Automatically link originating session reference if session_id is present and not yet listed.
    if let Some(sid) = draft
        .source
        .session_id
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        let has_session_ref = references
            .iter()
            .any(|r| matches!(r, RefTarget::Session { session_id, .. } if session_id == sid));
        if !has_session_ref && references.len() < MAX_REFERENCES {
            references.push(RefTarget::Session {
                agent: draft
                    .source
                    .agent
                    .as_ref()
                    .map(|a| a.trim().to_ascii_lowercase()),
                session_id: sid.to_owned(),
                step: None,
            });
        }
    }

    let content_hash = compute_content_hash(&namespace, draft.kind, &summary, &body);
    let simhash = compute_simhash(&format!("{summary} {body}"));

    let mut edges = Vec::with_capacity(draft.relations.len());
    for rel in draft.relations {
        if rel.target_id == id {
            return Err(CoreError::SelfRelation(id));
        }
        if let Some(ref rat) = rel.rationale {
            scan_secrets(rat)?;
        }
        let edge_id = MemoryId::new();
        edges.push(EdgeAssertion {
            id: edge_id,
            from: id,
            to: rel.target_id,
            kind: rel.kind,
            created_at_ms,
            session_id: draft.source.session_id.clone(),
            rationale: rel.rationale,
        });
    }

    let item = MemoryItem {
        id,
        created_at_ms,
        namespace,
        kind: draft.kind,
        summary,
        body,
        tags,
        references,
        source: CaptureSource {
            agent: draft.source.agent,
            session_id: draft.source.session_id,
            mode: draft.source.mode,
        },
        content_hash,
        simhash,
    };

    Ok((item, edges))
}

/// Computes an exact normalized content hash for `capture_mode = auto` duplicate suppression.
#[must_use]
pub fn compute_content_hash(
    namespace: &Namespace,
    kind: MemoryKind,
    summary: &str,
    body: &str,
) -> u64 {
    let norm_sum = collapse_ws_lower(summary);
    let norm_body = collapse_ws_lower(body);
    let payload = format!(
        "{}|{}|{}|{}",
        namespace.as_str(),
        kind.as_str(),
        norm_sum,
        norm_body
    );
    xxh3_64(payload.as_bytes())
}

/// Computes a 64-bit token SimHash for fast near-duplicate detection within a namespace.
#[must_use]
pub fn compute_simhash(text: &str) -> u64 {
    let mut acc = [0_i32; 64];
    let mut token_count = 0_usize;
    for tok in text
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|t| t.len() >= 2)
    {
        token_count += 1;
        let h = xxh3_64(tok.to_ascii_lowercase().as_bytes());
        for (bit, slot) in acc.iter_mut().enumerate() {
            if (h >> bit) & 1 == 1 {
                *slot += 1;
            } else {
                *slot -= 1;
            }
        }
    }
    if token_count == 0 {
        return xxh3_64(text.as_bytes());
    }
    let mut fingerprint = 0_u64;
    for (bit, slot) in acc.iter().enumerate() {
        if *slot > 0 {
            fingerprint |= 1_u64 << bit;
        }
    }
    fingerprint
}

#[must_use]
pub const fn hamming_distance(a: u64, b: u64) -> u32 {
    (a ^ b).count_ones()
}

/// Helper for creating an `EdgeAssertion` via `memory_link`.
pub fn build_edge_assertion(
    from: MemoryId,
    to: MemoryId,
    kind: EdgeKind,
    session_id: Option<String>,
    rationale: Option<String>,
) -> Result<EdgeAssertion, CoreError> {
    if from == to {
        return Err(CoreError::SelfRelation(from));
    }
    if let Some(ref rat) = rationale {
        scan_secrets(rat)?;
    }
    let edge_id = MemoryId::new();
    Ok(EdgeAssertion {
        created_at_ms: edge_id.timestamp_ms(),
        id: edge_id,
        from,
        to,
        kind,
        session_id,
        rationale,
    })
}

/// Ensures `CaptureMode::Explicit` is respected clearly.
#[must_use]
pub const fn is_explicit_capture(mode: CaptureMode) -> bool {
    matches!(mode, CaptureMode::Explicit)
}

fn derive_summary_from_body(body: &str) -> String {
    let first_line = body
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or(body.trim());
    clip_utf8_with_ellipsis(first_line, MAX_SUMMARY_BYTES)
}

fn clip_utf8_with_ellipsis(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let target = max_bytes.saturating_sub(3);
    let mut end = target.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", text[..end].trim_end())
}

fn collapse_ws_lower(input: &str) -> String {
    input
        .split_whitespace()
        .map(str::to_ascii_lowercase)
        .collect::<Vec<_>>()
        .join(" ")
}
