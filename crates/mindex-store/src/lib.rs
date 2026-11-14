//! Hybrid local storage engine (`SurrealKV` + `Tantivy` + lock-free hot cache) for `mindex`.

pub mod codec;
pub mod engine;
pub mod error;
pub mod fts;
pub mod hot_cache;
pub mod keys;

pub use engine::{MemoryStore, RememberOutcome, StoreConfig, StoreStats};
pub use error::StoreError;
pub use hot_cache::{CompactNodeMeta, NamespaceInfo};
pub use surrealkv::Durability;
