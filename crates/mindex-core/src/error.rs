use crate::types::MemoryId;
use thiserror::Error;

/// Domain validation and invariant errors for `mindex-core`.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error("invalid memory id '{0}': expected 26-char ULID")]
    InvalidId(String),

    #[error("invalid namespace '{0}': must be non-empty lowercase segments separated by '/'")]
    InvalidNamespace(String),

    #[error("memory content is empty: provide a summary and/or body")]
    EmptyContent,

    #[error("summary length {len} bytes exceeds hard limit of {max} bytes")]
    SummaryTooLong { len: usize, max: usize },

    #[error(
        "body length {len} bytes exceeds hard limit of {max} bytes; split into atomic memories or attach a FileSpan/GitObject reference"
    )]
    BodyTooLong { len: usize, max: usize },

    #[error("too many tags ({count}), maximum allowed is {max}")]
    TooManyTags { count: usize, max: usize },

    #[error("tag '{tag}' is invalid or exceeds {max} bytes (got {len})")]
    InvalidTag { tag: String, len: usize, max: usize },

    #[error("too many references ({count}), maximum allowed is {max}")]
    TooManyReferences { count: usize, max: usize },

    #[error("invalid reference: {0}")]
    InvalidReference(String),

    #[error("secret detected ({rule}); store non-secret references instead of raw credentials")]
    SecretDetected { rule: &'static str },

    #[error("self-referential relation is not allowed on memory {0}")]
    SelfRelation(MemoryId),

    #[error("edge rationale length {len} bytes exceeds hard limit of {max} bytes")]
    RationaleTooLong { len: usize, max: usize },

    #[error("metadata field '{field}' length {len} bytes exceeds hard limit of {max} bytes")]
    MetadataTooLong {
        field: &'static str,
        len: usize,
        max: usize,
    },

    #[error("invalid scope rule: {0}")]
    InvalidScopeRule(String),
}
