use crate::epistemic::{EdgeAssertion, EdgeKind};
use crate::error::CoreError;
use crate::types::{
    CaptureMode, CaptureSource, MemoryId, MemoryItem, MemoryKind, Namespace, RefTarget, ScopeRule,
    ScopeRuleAction,
};
use regex::RegexSet;
use std::sync::LazyLock;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

pub const MAX_SUMMARY_BYTES: usize = 280;
pub const SOFT_BODY_BYTES: usize = 2048;
pub const MAX_BODY_BYTES: usize = 8192;
pub const MAX_TAGS: usize = 16;
pub const MAX_TAG_BYTES: usize = 48;
pub const MAX_REFERENCES: usize = 32;
pub const MAX_RATIONALE_BYTES: usize = 2048;
pub const MAX_SESSION_ID_BYTES: usize = 128;
pub const MAX_AGENT_BYTES: usize = 128;

/// Canonical lexical field boosts shared between `HotDeltaBuffer` and Tantivy FTS.
pub const BOOST_SUMMARY: f32 = 2.5;
pub const BOOST_TAGS: f32 = 2.0;
pub const BOOST_REFS: f32 = 1.5;
pub const BOOST_BODY: f32 = 1.0;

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

const SECRET_PATTERNS: &[(&str, &str)] = &[
    ("pem_private_key", r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----"),
    (
        "sk_api_key",
        r"\bsk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_-]{20,}\b",
    ),
    ("stripe_key", r"\b[sr]k_(?:live|test)_[A-Za-z0-9]{16,}\b"),
    (
        "github_pat",
        r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b",
    ),
    ("github_fine_pat", r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"),
    ("gitlab_pat", r"\bglpat-[A-Za-z0-9_-]{20,}\b"),
    ("aws_access_key", r"\bAKIA[0-9A-Z]{16}\b"),
    ("slack_token", r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
    (
        "bearer_jwt",
        r"(?i)\bbearer\s+eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b",
    ),
];

static SECRET_SCANNER: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new(SECRET_PATTERNS.iter().map(|(_, pat)| *pat)).unwrap_or_else(|_| RegexSet::empty())
});

/// Scans text for common credentials/secrets in a single `RegexSet` pass before persisting memories.
pub fn scan_secrets(text: &str) -> Result<(), CoreError> {
    if let Some(idx) = SECRET_SCANNER.matches(text).iter().next()
        && let Some(&(rule, _)) = SECRET_PATTERNS.get(idx)
    {
        return Err(CoreError::SecretDetected { rule });
    }
    Ok(())
}

fn collect_secret_matches(text: &str, out: &mut Vec<&'static str>) {
    for idx in SECRET_SCANNER.matches(text) {
        if let Some(&(rule, _)) = SECRET_PATTERNS.get(idx)
            && !out.contains(&rule)
        {
            out.push(rule);
        }
    }
}

/// Scans an existing `MemoryItem` across summary, body, tags, source metadata, and reference text fields,
/// returning all matched secret rule names.
#[must_use]
pub fn scrub_item(item: &MemoryItem) -> Vec<&'static str> {
    let mut matched = Vec::new();
    collect_secret_matches(&item.summary, &mut matched);
    collect_secret_matches(&item.body, &mut matched);
    for tag in &item.tags {
        collect_secret_matches(tag, &mut matched);
    }
    if let Some(ref sid) = item.source.session_id {
        collect_secret_matches(sid, &mut matched);
    }
    if let Some(ref agent) = item.source.agent {
        collect_secret_matches(agent, &mut matched);
    }
    for r in &item.references {
        let Ok(()) = r.visit_text_fields(|s| -> Result<(), !> {
            collect_secret_matches(s, &mut matched);
            Ok(())
        });
    }
    matched
}

/// Scans an existing `EdgeAssertion` rationale and session metadata for leaked secrets.
#[must_use]
pub fn scrub_edge(edge: &EdgeAssertion) -> Vec<&'static str> {
    let mut matched = Vec::new();
    if let Some(ref rat) = edge.rationale {
        collect_secret_matches(rat, &mut matched);
    }
    if let Some(ref sid) = edge.session_id {
        collect_secret_matches(sid, &mut matched);
    }
    matched
}

/// Audits an existing persisted `ScopeRule` for secret patterns (used by `scrub`).
#[must_use]
pub fn scrub_scope_rule(rule: &ScopeRule) -> Vec<&'static str> {
    let mut matched = Vec::new();
    if let Some(ref rat) = rule.rationale {
        collect_secret_matches(rat, &mut matched);
    }
    if let Some(ref sid) = rule.session_id {
        collect_secret_matches(sid, &mut matched);
    }
    matched
}

fn validate_metadata_field(
    field: &'static str,
    val: Option<&str>,
    max: usize,
    reject_nul: bool,
) -> Result<(), CoreError> {
    let Some(raw) = val else {
        return Ok(());
    };
    let trimmed = raw.trim();
    if trimmed.len() > max {
        return Err(CoreError::MetadataTooLong {
            field,
            len: trimmed.len(),
            max,
        });
    }
    if reject_nul && trimmed.contains('\0') {
        return Err(CoreError::InvalidReference(format!(
            "{field} cannot contain NUL bytes"
        )));
    }
    Ok(())
}

fn validate_rationale_len(rationale: Option<&str>) -> Result<(), CoreError> {
    if let Some(rat) = rationale
        && rat.len() > MAX_RATIONALE_BYTES
    {
        return Err(CoreError::RationaleTooLong {
            len: rat.len(),
            max: MAX_RATIONALE_BYTES,
        });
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

    validate_metadata_field(
        "session_id",
        draft.source.session_id.as_deref(),
        MAX_SESSION_ID_BYTES,
        true,
    )?;
    validate_metadata_field(
        "agent",
        draft.source.agent.as_deref(),
        MAX_AGENT_BYTES,
        true,
    )?;
    if let Some(ref sid) = draft.source.session_id {
        scan_secrets(sid)?;
    }
    if let Some(ref agent) = draft.source.agent {
        scan_secrets(agent)?;
    }

    if draft.tags.len() > MAX_TAGS {
        return Err(CoreError::TooManyTags {
            count: draft.tags.len(),
            max: MAX_TAGS,
        });
    }
    let mut tags = Vec::with_capacity(draft.tags.len());
    for raw_tag in draft.tags {
        scan_secrets(&raw_tag)?;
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
        r.visit_text_fields(scan_secrets)?;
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
            let auto_ref = RefTarget::Session {
                agent: draft.source.agent.clone(),
                session_id: sid.to_owned(),
                step: None,
            }
            .normalize()?;
            references.push(auto_ref);
        }
    }

    let content_hash = compute_content_hash(&namespace, draft.kind, &summary, &body);
    let simhash = compute_simhash_parts(&[&summary, &body]);

    let mut edges = Vec::with_capacity(draft.relations.len());
    for rel in draft.relations {
        if rel.target_id == id {
            return Err(CoreError::SelfRelation(id));
        }
        validate_rationale_len(rel.rationale.as_deref())?;
        if let Some(ref rat) = rel.rationale {
            scan_secrets(rat)?;
        }
        let edge_id = MemoryId::new();
        edges.push(EdgeAssertion {
            id: edge_id,
            from: id,
            to: rel.target_id,
            kind: rel.kind,
            created_at_ms: edge_id.timestamp_ms(),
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

/// Validates the canonical structural invariants and bounds of an already-materialized `MemoryItem`
/// without scanning for secrets (used by both [`validate_item_record`] and store scrubbing).
pub fn validate_item_structure(item: &MemoryItem) -> Result<(), CoreError> {
    let parsed_ns = Namespace::parse(item.namespace.as_str())?;
    if parsed_ns.as_str() != item.namespace.as_str() {
        return Err(CoreError::InvalidNamespace(
            item.namespace.as_str().to_owned(),
        ));
    }
    if item.summary.trim().is_empty() && item.body.trim().is_empty() {
        return Err(CoreError::EmptyContent);
    }
    if item.summary.len() > MAX_SUMMARY_BYTES {
        return Err(CoreError::SummaryTooLong {
            len: item.summary.len(),
            max: MAX_SUMMARY_BYTES,
        });
    }
    if item.body.len() > MAX_BODY_BYTES {
        return Err(CoreError::BodyTooLong {
            len: item.body.len(),
            max: MAX_BODY_BYTES,
        });
    }
    if item.tags.len() > MAX_TAGS {
        return Err(CoreError::TooManyTags {
            count: item.tags.len(),
            max: MAX_TAGS,
        });
    }
    for tag in &item.tags {
        let norm = tag.trim().to_ascii_lowercase();
        if norm.is_empty() || norm.len() > MAX_TAG_BYTES || norm.contains('\0') {
            return Err(CoreError::InvalidTag {
                len: norm.len(),
                tag: tag.clone(),
                max: MAX_TAG_BYTES,
            });
        }
    }
    if item.references.len() > MAX_REFERENCES {
        return Err(CoreError::TooManyReferences {
            count: item.references.len(),
            max: MAX_REFERENCES,
        });
    }
    for r in &item.references {
        let _ = r.clone().normalize()?;
    }
    validate_metadata_field(
        "session_id",
        item.source.session_id.as_deref(),
        MAX_SESSION_ID_BYTES,
        true,
    )?;
    validate_metadata_field("agent", item.source.agent.as_deref(), MAX_AGENT_BYTES, true)?;
    Ok(())
}

/// Validates structural invariants and bounds of an already-materialized `EdgeAssertion`
/// without scanning for secrets (used by both [`validate_edge_record`] and store scrubbing).
pub fn validate_edge_structure(edge: &EdgeAssertion) -> Result<(), CoreError> {
    if edge.from == edge.to {
        return Err(CoreError::SelfRelation(edge.from));
    }
    validate_rationale_len(edge.rationale.as_deref())?;
    validate_metadata_field(
        "session_id",
        edge.session_id.as_deref(),
        MAX_SESSION_ID_BYTES,
        true,
    )?;
    Ok(())
}

/// Validates an already-materialized `MemoryItem` record (e.g., during JSONL import).
pub fn validate_item_record(item: &MemoryItem) -> Result<(), CoreError> {
    validate_item_structure(item)?;
    for tag in &item.tags {
        scan_secrets(tag)?;
    }
    for r in &item.references {
        r.visit_text_fields(scan_secrets)?;
    }
    if let Some(ref sid) = item.source.session_id {
        scan_secrets(sid)?;
    }
    if let Some(ref agent) = item.source.agent {
        scan_secrets(agent)?;
    }
    scan_secrets(&item.summary)?;
    scan_secrets(&item.body)?;
    Ok(())
}

/// Validates an already-materialized `EdgeAssertion` record (e.g., during JSONL import).
pub fn validate_edge_record(edge: &EdgeAssertion) -> Result<(), CoreError> {
    validate_edge_structure(edge)?;
    if let Some(ref rat) = edge.rationale {
        scan_secrets(rat)?;
    }
    if let Some(ref sid) = edge.session_id {
        scan_secrets(sid)?;
    }
    Ok(())
}

/// Validates structural invariants and bounds of an already-materialized `ScopeRule`
/// without scanning for secrets.
pub fn validate_scope_rule_structure(rule: &ScopeRule) -> Result<(), CoreError> {
    let parsed_child = Namespace::parse(rule.child.as_str())?;
    if parsed_child.as_str() != rule.child.as_str() {
        return Err(CoreError::InvalidNamespace(rule.child.as_str().to_owned()));
    }
    let parsed_parent = Namespace::parse(rule.parent.as_str())?;
    if parsed_parent.as_str() != rule.parent.as_str() {
        return Err(CoreError::InvalidNamespace(rule.parent.as_str().to_owned()));
    }
    if rule.child == rule.parent {
        return Err(CoreError::InvalidScopeRule(format!(
            "namespace '{}' cannot inherit from itself",
            rule.child
        )));
    }
    validate_rationale_len(rule.rationale.as_deref())?;
    validate_metadata_field(
        "session_id",
        rule.session_id.as_deref(),
        MAX_SESSION_ID_BYTES,
        true,
    )?;
    Ok(())
}

/// Validates an already-materialized `ScopeRule` record (e.g., during JSONL import).
pub fn validate_scope_rule_record(rule: &ScopeRule) -> Result<(), CoreError> {
    validate_scope_rule_structure(rule)?;
    if let Some(ref rat) = rule.rationale {
        scan_secrets(rat)?;
    }
    if let Some(ref sid) = rule.session_id {
        scan_secrets(sid)?;
    }
    Ok(())
}

/// Computes an exact normalized content hash for `capture_mode = auto` duplicate suppression.
#[must_use]
pub fn compute_content_hash(
    namespace: &Namespace,
    kind: MemoryKind,
    summary: &str,
    body: &str,
) -> u64 {
    let mut hasher = Xxh3::new();
    let ns_bytes = namespace.as_str().as_bytes();
    hasher.update(&(ns_bytes.len() as u64).to_le_bytes());
    hasher.update(ns_bytes);
    hasher.update(&[kind.to_byte()]);
    update_collapsed_ws_lower(&mut hasher, summary);
    update_collapsed_ws_lower(&mut hasher, body);
    hasher.digest()
}

/// Computes a namespace-independent normalized content hash (`kind + summary + body`)
/// used for advisory ancestor/inherited exact-duplicate checks.
#[must_use]
pub fn compute_scope_free_content_hash(kind: MemoryKind, summary: &str, body: &str) -> u64 {
    let mut hasher = Xxh3::new();
    hasher.update(&[kind.to_byte()]);
    update_collapsed_ws_lower(&mut hasher, summary);
    update_collapsed_ws_lower(&mut hasher, body);
    hasher.digest()
}

fn update_collapsed_ws_lower(hasher: &mut Xxh3, input: &str) {
    let mut collapsed_len = 0_usize;
    for (words, word) in input.split_whitespace().enumerate() {
        if words > 0 {
            collapsed_len += 1;
        }
        collapsed_len += word.len();
    }
    hasher.update(&(collapsed_len as u64).to_le_bytes());

    let mut buf = [0_u8; 256];
    for (idx, word) in input.split_whitespace().enumerate() {
        if idx > 0 {
            hasher.update(b" ");
        }
        for chunk in word.as_bytes().chunks(buf.len()) {
            let dst = &mut buf[..chunk.len()];
            dst.copy_from_slice(chunk);
            dst.make_ascii_lowercase();
            hasher.update(dst);
        }
    }
}

/// Computes a 64-bit token SimHash for fast near-duplicate detection within a namespace.
#[must_use]
pub fn compute_simhash(text: &str) -> u64 {
    compute_simhash_parts(&[text])
}

/// Computes a 64-bit token SimHash across multiple slices without intermediate concatenation.
#[must_use]
pub fn compute_simhash_parts(parts: &[&str]) -> u64 {
    let mut acc = [0_i32; 64];
    let mut token_count = 0_usize;
    let mut stack_buf = [0_u8; 128];
    let mut heap_buf = Vec::new();

    for part in parts {
        for tok in part
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .filter(|t| t.len() >= 2)
        {
            token_count += 1;
            let bytes = tok.as_bytes();
            let lowered: &[u8] = if bytes.len() <= stack_buf.len() {
                let dst = &mut stack_buf[..bytes.len()];
                dst.copy_from_slice(bytes);
                dst.make_ascii_lowercase();
                dst
            } else {
                heap_buf.clear();
                heap_buf.extend_from_slice(bytes);
                heap_buf.make_ascii_lowercase();
                &heap_buf
            };
            let h = xxh3_64(lowered);
            for (bit, slot) in acc.iter_mut().enumerate() {
                if (h >> bit) & 1 == 1 {
                    *slot += 1;
                } else {
                    *slot -= 1;
                }
            }
        }
    }

    if token_count == 0 {
        let mut h = Xxh3::new();
        for (idx, part) in parts.iter().enumerate() {
            if idx > 0 {
                h.update(b" ");
            }
            h.update(part.as_bytes());
        }
        return h.digest();
    }
    let mut fingerprint = 0_u64;
    for (bit, slot) in acc.iter().enumerate() {
        if *slot > 0 {
            fingerprint |= 1_u64 << bit;
        }
    }
    fingerprint
}

/// Tokenizes text identically across `mindex-store` (`HotDeltaBuffer` + Tantivy `code_ident`) and queries.
#[must_use]
pub fn tokenize_code_ident(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();

    for ch in text.chars() {
        if ch.is_alphanumeric() || ch == '_' {
            current.push(ch);
        } else if !current.is_empty() {
            push_ident_tokens(&current, &mut out);
            current.clear();
        }
    }
    if !current.is_empty() {
        push_ident_tokens(&current, &mut out);
    }
    out
}

fn push_ident_tokens(ident: &str, out: &mut Vec<String>) {
    let full = ident.to_ascii_lowercase();
    if !full.is_empty() && full.len() <= 80 {
        out.push(full.clone());
    }

    let mut sub_tokens = Vec::new();
    for part in ident.split('_').filter(|p| !p.is_empty()) {
        let mut buf = String::new();
        let mut prev_lower = false;
        for ch in part.chars() {
            if ch.is_uppercase() && prev_lower && !buf.is_empty() {
                sub_tokens.push(buf.to_ascii_lowercase());
                buf.clear();
            }
            buf.push(ch);
            prev_lower = ch.is_lowercase() || ch.is_ascii_digit();
        }
        if !buf.is_empty() {
            sub_tokens.push(buf.to_ascii_lowercase());
        }
    }
    if sub_tokens.len() > 1 {
        for sub in sub_tokens {
            if sub.len() <= 80 && sub != full {
                out.push(sub);
            }
        }
    }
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
    validate_rationale_len(rationale.as_deref())?;
    validate_metadata_field(
        "session_id",
        session_id.as_deref(),
        MAX_SESSION_ID_BYTES,
        true,
    )?;
    if let Some(ref rat) = rationale {
        scan_secrets(rat)?;
    }
    if let Some(ref sid) = session_id {
        scan_secrets(sid)?;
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

/// Helper for constructing and validating an immutable append-only `ScopeRule`.
pub fn build_scope_rule(
    child: Namespace,
    parent: Namespace,
    action: ScopeRuleAction,
    session_id: Option<String>,
    rationale: Option<String>,
) -> Result<ScopeRule, CoreError> {
    let id = MemoryId::new();
    let rule = ScopeRule {
        created_at_ms: id.timestamp_ms(),
        id,
        child,
        parent,
        action,
        session_id,
        rationale,
    };
    validate_scope_rule_record(&rule)?;
    Ok(rule)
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
    let end = text.floor_char_boundary(target.min(text.len()));
    format!("{}...", text[..end].trim_end())
}

#[cfg(test)]
mod tests {
    use super::{SECRET_PATTERNS, SECRET_SCANNER};

    #[test]
    fn secret_regex_set_compiles_all_rules() {
        assert_eq!(SECRET_SCANNER.len(), SECRET_PATTERNS.len());
    }
}
