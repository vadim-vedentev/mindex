use crate::error::StoreError;
use std::borrow::Cow;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use surrealkv::{LSMIterator, Mode, Transaction, Tree, TreeBuilder};

/// Backend-agnostic WAL durability mode for write transactions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Durability {
    #[default]
    Eventual,
    Immediate,
}

impl From<Durability> for surrealkv::Durability {
    fn from(value: Durability) -> Self {
        match value {
            Durability::Eventual => Self::Eventual,
            Durability::Immediate => Self::Immediate,
        }
    }
}

/// Heap-allocated future alias for object-safe/backend-abstract async operations.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Synchronous ordered cursor over a point-in-time MVCC snapshot.
pub trait KvIterator {
    fn valid(&self) -> bool;
    fn seek_first(&mut self) -> Result<bool, StoreError>;
    fn seek_last(&mut self) -> Result<bool, StoreError>;
    fn next(&mut self) -> Result<bool, StoreError>;
    fn prev(&mut self) -> Result<bool, StoreError>;
    fn key(&self) -> &[u8];
    fn value_ref(&self) -> Result<Cow<'_, [u8]>, StoreError>;
}

/// Read-only MVCC snapshot interface for lock-free point lookups and ordered scans.
pub trait KvReadTx {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError>;
    fn range(&self, start: &[u8], end: &[u8]) -> Result<Box<dyn KvIterator + '_>, StoreError>;
    fn scan_from(&self, start: &[u8]) -> Result<Box<dyn KvIterator + '_>, StoreError>;
}

/// Write transaction interface for atomic multi-key mutations.
pub trait KvWriteTx: Send {
    fn set(&mut self, key: &[u8], value: &[u8]) -> Result<(), StoreError>;
    fn delete(&mut self, key: &[u8]) -> Result<(), StoreError>;
    fn commit(self) -> BoxFuture<'static, Result<(), StoreError>>;
}

/// Pluggable KV engine seam decoupling `MemoryStore` from `SurrealKV`.
pub trait KvBackend: Send + Sync + 'static {
    type ReadTx<'a>: KvReadTx + 'a
    where
        Self: 'a;
    type WriteTx: KvWriteTx;

    fn begin_read(&self) -> Result<Self::ReadTx<'_>, StoreError>;
    fn begin_write(&self, durability: Durability) -> Result<Self::WriteTx, StoreError>;
    fn flush_wal(&self, sync: bool) -> Result<(), StoreError>;
    fn close(&self) -> BoxFuture<'_, Result<(), StoreError>>;
}

/// Default production KV backend powered by `SurrealKV` (LSM + optional VLog).
#[derive(Clone)]
pub struct SurrealKvBackend {
    tree: Arc<Tree>,
}

impl SurrealKvBackend {
    pub async fn open(kv_dir: &Path) -> Result<Self, StoreError> {
        let tree = TreeBuilder::new()
            .with_path(kv_dir.to_path_buf())
            .with_enable_vlog(true)
            .with_vlog_value_threshold(1024)
            .build_async()
            .await?;
        Ok(Self {
            tree: Arc::new(tree),
        })
    }
}

struct SurrealKvIterator<I>(I);

impl<I: LSMIterator> KvIterator for SurrealKvIterator<I> {
    fn valid(&self) -> bool {
        self.0.valid()
    }

    fn seek_first(&mut self) -> Result<bool, StoreError> {
        Ok(self.0.seek_first()?)
    }

    fn seek_last(&mut self) -> Result<bool, StoreError> {
        Ok(self.0.seek_last()?)
    }

    fn next(&mut self) -> Result<bool, StoreError> {
        Ok(self.0.next()?)
    }

    fn prev(&mut self) -> Result<bool, StoreError> {
        Ok(self.0.prev()?)
    }

    fn key(&self) -> &[u8] {
        self.0.key().user_key()
    }

    fn value_ref(&self) -> Result<Cow<'_, [u8]>, StoreError> {
        Ok(self.0.value_ref()?)
    }
}

pub struct SurrealKvReadTx {
    tx: Transaction,
}

impl KvReadTx for SurrealKvReadTx {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(self.tx.get(key)?)
    }

    fn range(&self, start: &[u8], end: &[u8]) -> Result<Box<dyn KvIterator + '_>, StoreError> {
        let iter = self.tx.range(start, end)?;
        Ok(Box::new(SurrealKvIterator(iter)))
    }

    fn scan_from(&self, start: &[u8]) -> Result<Box<dyn KvIterator + '_>, StoreError> {
        let iter = self.tx.scan(start.to_vec()..)?;
        Ok(Box::new(SurrealKvIterator(iter)))
    }
}

pub struct SurrealKvWriteTx {
    tx: Transaction,
}

impl KvWriteTx for SurrealKvWriteTx {
    fn set(&mut self, key: &[u8], value: &[u8]) -> Result<(), StoreError> {
        Ok(self.tx.set(key, value)?)
    }

    fn delete(&mut self, key: &[u8]) -> Result<(), StoreError> {
        Ok(self.tx.delete(key)?)
    }

    fn commit(mut self) -> BoxFuture<'static, Result<(), StoreError>> {
        Box::pin(async move { Ok(self.tx.commit().await?) })
    }
}

impl KvBackend for SurrealKvBackend {
    type ReadTx<'a> = SurrealKvReadTx;
    type WriteTx = SurrealKvWriteTx;

    fn begin_read(&self) -> Result<Self::ReadTx<'_>, StoreError> {
        Ok(SurrealKvReadTx {
            tx: self.tree.begin_with_mode(Mode::ReadOnly)?,
        })
    }

    fn begin_write(&self, durability: Durability) -> Result<Self::WriteTx, StoreError> {
        let mut tx = self.tree.begin_with_mode(Mode::WriteOnly)?;
        tx.set_durability(durability.into());
        Ok(SurrealKvWriteTx { tx })
    }

    fn flush_wal(&self, sync: bool) -> Result<(), StoreError> {
        Ok(self.tree.flush_wal(sync)?)
    }

    fn close(&self) -> BoxFuture<'_, Result<(), StoreError>> {
        Box::pin(async move { Ok(self.tree.close().await?) })
    }
}
