use mindex_core::CoreError;
use mindex_store::StoreError;
use thiserror::Error;

/// Errors raised by `mindex-query` parsing, planning, or execution.
#[derive(Debug, Error)]
pub enum QueryError {
    #[error(transparent)]
    Core(#[from] CoreError),

    #[error(transparent)]
    Store(#[from] StoreError),

    #[error(
        "invalid date expression '{0}'; expected RFC-3339, YYYY-MM-DD, epoch ms, or -Nd/-Nh/-Nm"
    )]
    InvalidDate(String),

    #[error("invalid pagination cursor '{0}'")]
    InvalidCursor(String),
}
