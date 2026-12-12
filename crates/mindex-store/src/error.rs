use mindex_core::{CoreError, MemoryId};
use thiserror::Error;

/// Errors returned by the `mindex-store` persistence and indexing layer.
#[derive(Debug, Error)]
pub enum StoreError {
    #[error(transparent)]
    Core(#[from] CoreError),

    #[error("storage engine error: {0}")]
    Kv(#[from] surrealkv::Error),

    #[error("storage backend error: {0}")]
    Backend(String),

    #[error("full-text index error: {0}")]
    Tantivy(#[from] tantivy::TantivyError),

    #[error("full-text directory error: {0}")]
    TantivyDir(#[from] tantivy::directory::error::OpenDirectoryError),

    #[error("query parser error: {0}")]
    QueryParse(#[from] tantivy::query::QueryParserError),

    #[error("filesystem error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Codec(#[from] postcard::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("referenced memory not found: {0}")]
    MemoryNotFound(MemoryId),

    #[error("corrupt index key under prefix {0}")]
    CorruptKey(&'static str),

    #[error("corrupt JSONL line {line}: {message}")]
    InvalidImportLine { line: usize, message: String },

    #[error("FTS micro-batch failed: {0}")]
    FtsBatchFailed(String),

    #[error("background indexer channel closed")]
    IndexerClosed,

    #[error("background task join error: {0}")]
    TaskJoin(#[from] tokio::task::JoinError),
}
