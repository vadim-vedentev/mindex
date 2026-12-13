//! Hybrid local storage engine (`SurrealKV` + `Tantivy` + lock-free hot cache) for `mindex`.

pub mod backend;
pub mod codec;
pub mod engine;
pub mod error;
pub mod fts;
pub mod hot_cache;
pub mod keys;

pub use backend::{
    BoxFuture, Durability, KvBackend, KvIterator, KvReadTx, KvWriteTx, SurrealKvBackend,
};
pub use engine::{
    MemoryStore, RememberOutcome, ScrubFinding, ScrubReport, StoreConfig, StoreStats,
};
pub use error::StoreError;
pub use hot_cache::{ActiveScopeLink, CompactNodeMeta, NamespaceInfo, RefMatchMode};
