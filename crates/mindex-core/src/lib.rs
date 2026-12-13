//! Core domain types, epistemic systematic, validation, and normalization for `mindex`.

pub mod epistemic;
pub mod error;
pub mod guardrails;
pub mod types;

pub use epistemic::{
    CompactEdge, EdgeAssertion, EdgeKind, EffectiveState, EpistemicAccumulator,
    fold_effective_state,
};
pub use error::CoreError;
pub use guardrails::{
    BOOST_BODY, BOOST_REFS, BOOST_SUMMARY, BOOST_TAGS, MAX_AGENT_BYTES, MAX_BODY_BYTES,
    MAX_RATIONALE_BYTES, MAX_REFERENCES, MAX_SESSION_ID_BYTES, MAX_SUMMARY_BYTES, MAX_TAG_BYTES,
    MAX_TAGS, MemoryDraft, RelationDraft, SOFT_BODY_BYTES, build_edge_assertion, build_scope_rule,
    compute_content_hash, compute_scope_free_content_hash, compute_simhash, compute_simhash_parts,
    estimate_tokens, hamming_distance, scan_secrets, scrub_edge, scrub_item, scrub_scope_rule,
    tokenize_code_ident, validate_and_build, validate_edge_record, validate_edge_structure,
    validate_item_record, validate_item_structure, validate_scope_rule_record,
    validate_scope_rule_structure,
};
pub use types::{
    CaptureMode, CaptureSource, GitObjKind, MemoryCard, MemoryId, MemoryItem, MemoryKind,
    Namespace, RefTarget, ScopeFilter, ScopeLayer, ScopeRule, ScopeRuleAction,
    normalize_posix_path,
};
