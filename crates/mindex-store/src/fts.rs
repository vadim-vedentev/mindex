use crate::backend::BoxFuture;
use crate::error::StoreError;
use crate::hot_cache::HotDeltaBuffer;
use mindex_core::{
    BOOST_BODY, BOOST_REFS, BOOST_SUMMARY, BOOST_TAGS, MemoryId, MemoryItem, MemoryKind, Namespace,
    ScopeFilter, tokenize_code_ident,
};
use std::collections::HashSet;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tantivy::TantivyError;
use tantivy::collector::TopDocs;
use tantivy::columnar::Column;
use tantivy::directory::MmapDirectory;
use tantivy::query::{BooleanQuery, BoostQuery, Occur, Query, RangeQuery, TermQuery};
use tantivy::schema::{
    FAST, Field, IndexRecordOption, STRING, Schema, TextFieldIndexing, TextOptions,
};
use tantivy::tokenizer::{Token, TokenStream, Tokenizer, TokenizerManager};
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument, Term};
use tokio::sync::{mpsc, oneshot};

const INDEX_WRITER_HEAP_BYTES: usize = 32 * 1024 * 1024;
const MICRO_BATCH_MAX: usize = 256;
const MICRO_BATCH_TIMEOUT_MS: u64 = 50;
const RETRY_BASE_BACKOFF_MS: u64 = 200;
const RETRY_MAX_BACKOFF_MS: u64 = 5_000;

/// Async hook invoked after Tantivy `commit()` + `reader.reload()` to prune committed `0x0C` outbox keys.
pub type CommitHook =
    Arc<dyn Fn(Vec<MemoryId>) -> BoxFuture<'static, Result<(), StoreError>> + Send + Sync>;

#[derive(Clone, Default)]
struct CodeIdentTokenizer;

struct VecTokenStream {
    tokens: Vec<Token>,
    cursor: usize,
}

impl TokenStream for VecTokenStream {
    fn advance(&mut self) -> bool {
        if self.cursor < self.tokens.len() {
            self.cursor += 1;
            true
        } else {
            false
        }
    }

    fn token(&self) -> &Token {
        &self.tokens[self.cursor - 1]
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.tokens[self.cursor - 1]
    }
}

impl Tokenizer for CodeIdentTokenizer {
    type TokenStream<'a> = VecTokenStream;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        let tokens = tokenize_code_ident(text)
            .into_iter()
            .enumerate()
            .map(|(pos, text_tok)| Token {
                offset_from: 0,
                offset_to: text.len(),
                position: pos,
                text: text_tok,
                position_length: 1,
            })
            .collect();
        VecTokenStream { tokens, cursor: 0 }
    }
}

#[derive(Clone, Default)]
struct NsPrefixTokenizer;

impl Tokenizer for NsPrefixTokenizer {
    type TokenStream<'a> = VecTokenStream;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        let mut tokens = Vec::new();
        let trimmed = text.trim().trim_matches('/');
        if !trimmed.is_empty() {
            let mut acc = String::with_capacity(trimmed.len());
            for (idx, seg) in trimmed.split('/').enumerate() {
                if idx > 0 {
                    acc.push('/');
                }
                acc.push_str(seg);
                tokens.push(Token {
                    offset_from: 0,
                    offset_to: trimmed.len(),
                    position: idx,
                    text: acc.clone(),
                    position_length: 1,
                });
            }
        }
        VecTokenStream { tokens, cursor: 0 }
    }
}

#[derive(Clone, Copy)]
struct Fields {
    id: Field,
    id_hi: Field,
    id_lo: Field,
    created_at_ms: Field,
    namespace_prefix: Field,
    namespace_exact: Field,
    kind: Field,
    tag_exact: Field,
    tags: Field,
    summary: Field,
    body: Field,
    refs_text: Field,
}

struct PendingEntry {
    item: Arc<MemoryItem>,
    idempotent: bool,
    epoch: u64,
}

enum BatchMsg {
    Index(PendingEntry),
    Flush(oneshot::Sender<Result<(), StoreError>>),
    Rebuild {
        rx: mpsc::Receiver<Vec<Arc<MemoryItem>>>,
        epoch_rx: oneshot::Receiver<u64>,
        done: oneshot::Sender<Result<usize, StoreError>>,
    },
    Shutdown(oneshot::Sender<()>),
}

/// Channels coordinating a streaming rebuild: item chunks, post-snapshot epoch stamp, and result.
pub type RebuildChannel = (
    mpsc::Sender<Vec<Arc<MemoryItem>>>,
    oneshot::Sender<u64>,
    oneshot::Receiver<Result<usize, StoreError>>,
);

/// Asynchronous Tantivy full-text index paired with wait-free `IndexReader` searchers.
pub struct FtsIndex {
    reader: IndexReader,
    fields: Fields,
    tx: mpsc::Sender<BatchMsg>,
    needs_rebuild: bool,
    rebuild_epoch: Arc<AtomicU64>,
}

impl FtsIndex {
    /// Opens or creates the Tantivy index inside `spawn_blocking` and starts the async micro-batcher.
    pub async fn open(
        fts_dir: PathBuf,
        hot_delta: Arc<HotDeltaBuffer>,
        commit_hook: CommitHook,
    ) -> Result<Self, StoreError> {
        let (index, reader, writer, fields, needs_rebuild) =
            tokio::task::spawn_blocking(move || -> Result<_, StoreError> {
                std::fs::create_dir_all(&fts_dir)?;

                let (schema, fields) = build_schema();
                let tokenizers = build_tokenizers();

                let (index, needs_rebuild) = open_or_recreate_index(&fts_dir, schema, tokenizers)?;

                let reader = index
                    .reader_builder()
                    .reload_policy(ReloadPolicy::Manual)
                    .try_into()?;

                let writer = index.writer_with_num_threads(2, INDEX_WRITER_HEAP_BYTES)?;
                Ok((index, reader, writer, fields, needs_rebuild))
            })
            .await??;

        let (tx, rx) = mpsc::channel(4096);
        let reader_clone = reader.clone();
        tokio::spawn(run_batcher_loop(
            rx,
            index,
            writer,
            reader_clone,
            fields,
            hot_delta,
            commit_hook,
        ));

        Ok(Self {
            reader,
            fields,
            tx,
            needs_rebuild,
            rebuild_epoch: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Returns `true` if opening recreated an incompatible on-disk schema directory requiring rebuild.
    #[must_use]
    pub const fn needs_rebuild(&self) -> bool {
        self.needs_rebuild
    }

    /// Returns the number of live committed documents currently visible to Tantivy readers.
    #[must_use]
    pub fn num_docs(&self) -> u64 {
        self.reader.searcher().num_docs()
    }

    /// Captures the current rebuild epoch before a KV write commits.
    #[must_use]
    pub fn current_epoch(&self) -> u64 {
        self.rebuild_epoch.load(Ordering::Acquire)
    }

    /// Advances the rebuild epoch immediately after pinning a KV rebuild snapshot.
    #[must_use]
    pub fn bump_epoch(&self) -> u64 {
        self.rebuild_epoch.fetch_add(1, Ordering::AcqRel) + 1
    }

    pub async fn enqueue(
        &self,
        item: Arc<MemoryItem>,
        idempotent: bool,
        epoch: u64,
    ) -> Result<(), StoreError> {
        self.tx
            .send(BatchMsg::Index(PendingEntry {
                item,
                idempotent,
                epoch,
            }))
            .await
            .map_err(|_| StoreError::IndexerClosed)
    }

    pub async fn flush(&self) -> Result<(), StoreError> {
        let (done_tx, done_rx) = oneshot::channel();
        self.tx
            .send(BatchMsg::Flush(done_tx))
            .await
            .map_err(|_| StoreError::IndexerClosed)?;
        done_rx.await.map_err(|_| StoreError::IndexerClosed)?
    }

    /// Starts a streaming rebuild asynchronously waiting for channel capacity if needed.
    pub async fn start_rebuild_async(&self) -> Result<RebuildChannel, StoreError> {
        let (chunk_tx, chunk_rx) = mpsc::channel(16);
        let (epoch_tx, epoch_rx) = oneshot::channel();
        let (done_tx, done_rx) = oneshot::channel();
        self.tx
            .send(BatchMsg::Rebuild {
                rx: chunk_rx,
                epoch_rx,
                done: done_tx,
            })
            .await
            .map_err(|_| StoreError::IndexerClosed)?;
        Ok((chunk_tx, epoch_tx, done_rx))
    }

    pub async fn shutdown(&self) {
        let (done_tx, done_rx) = oneshot::channel();
        if self.tx.send(BatchMsg::Shutdown(done_tx)).await.is_ok() {
            let _ = done_rx.await;
        }
    }

    /// Executes a non-blocking lexical search over immutable committed Tantivy segments.
    #[allow(clippy::too_many_arguments)]
    pub fn search(
        &self,
        query: &str,
        namespace: Option<&Namespace>,
        include_sub_ns: bool,
        kinds: Option<&[MemoryKind]>,
        tags: Option<&[String]>,
        date_from: Option<u64>,
        date_to: Option<u64>,
        limit: usize,
    ) -> Result<Vec<(MemoryId, f32)>, StoreError> {
        let scope = match namespace {
            Some(ns) => ScopeFilter::single(ns.clone(), include_sub_ns, false),
            None => ScopeFilter::unscoped(),
        };
        self.search_scoped(query, &scope, kinds, tags, date_from, date_to, limit)
    }

    /// Executes a non-blocking lexical search filtered by a layered [`ScopeFilter`].
    #[allow(clippy::too_many_arguments)]
    pub fn search_scoped(
        &self,
        query: &str,
        scope: &ScopeFilter,
        kinds: Option<&[MemoryKind]>,
        tags: Option<&[String]>,
        date_from: Option<u64>,
        date_to: Option<u64>,
        limit: usize,
    ) -> Result<Vec<(MemoryId, f32)>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let q_tokens = tokenize_code_ident(query);
        if q_tokens.is_empty() {
            return Ok(Vec::new());
        }

        let mut unique_tokens = Vec::with_capacity(q_tokens.len());
        let mut seen = HashSet::with_capacity(q_tokens.len());
        for tok in q_tokens {
            if seen.insert(tok.clone()) {
                unique_tokens.push(tok);
            }
        }

        let field_boosts = [
            (self.fields.summary, BOOST_SUMMARY),
            (self.fields.tags, BOOST_TAGS),
            (self.fields.refs_text, BOOST_REFS),
            (self.fields.body, BOOST_BODY),
        ];

        let mut lexical_clauses: Vec<(Occur, Box<dyn Query>)> =
            Vec::with_capacity(unique_tokens.len() * field_boosts.len());
        for tok in &unique_tokens {
            for &(field, boost) in &field_boosts {
                let term = Term::from_field_text(field, tok);
                let term_q = TermQuery::new(term, IndexRecordOption::WithFreqs);
                lexical_clauses.push((
                    Occur::Should,
                    Box::new(BoostQuery::new(Box::new(term_q), boost)),
                ));
            }
        }

        let mut clauses: Vec<(Occur, Box<dyn Query>)> =
            vec![(Occur::Must, Box::new(BooleanQuery::new(lexical_clauses)))];

        if !scope.is_unscoped() {
            let mut scope_seen: HashSet<(bool, String)> = HashSet::new();
            let mut scope_clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
            for layer in &scope.layers {
                let key = (layer.include_children, layer.namespace.as_str().to_owned());
                if scope_seen.insert(key) {
                    let field = if layer.include_children {
                        self.fields.namespace_prefix
                    } else {
                        self.fields.namespace_exact
                    };
                    let term = Term::from_field_text(field, layer.namespace.as_str());
                    scope_clauses.push((
                        Occur::Should,
                        Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
                    ));
                }
                if layer.include_ancestors {
                    for anc in layer.namespace.ancestors() {
                        let anc_key = (false, anc.as_str().to_owned());
                        if scope_seen.insert(anc_key) {
                            let term =
                                Term::from_field_text(self.fields.namespace_exact, anc.as_str());
                            scope_clauses.push((
                                Occur::Should,
                                Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
                            ));
                        }
                    }
                }
            }
            if scope_clauses.len() == 1 {
                if let Some((_, q)) = scope_clauses.pop() {
                    clauses.push((Occur::Must, q));
                }
            } else if !scope_clauses.is_empty() {
                clauses.push((Occur::Must, Box::new(BooleanQuery::new(scope_clauses))));
            }
        }

        if let Some(ks) = kinds
            && !ks.is_empty()
        {
            let kind_clauses: Vec<(Occur, Box<dyn Query>)> = ks
                .iter()
                .map(|k| {
                    let term = Term::from_field_text(self.fields.kind, k.as_str());
                    (
                        Occur::Should,
                        Box::new(TermQuery::new(term, IndexRecordOption::Basic)) as Box<dyn Query>,
                    )
                })
                .collect();
            clauses.push((Occur::Must, Box::new(BooleanQuery::new(kind_clauses))));
        }

        if let Some(req_tags) = tags {
            for tag in req_tags {
                let norm = tag.trim().to_ascii_lowercase();
                if !norm.is_empty() {
                    let term = Term::from_field_text(self.fields.tag_exact, &norm);
                    clauses.push((
                        Occur::Must,
                        Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
                    ));
                }
            }
        }

        if date_from.is_some() || date_to.is_some() {
            let lo = date_from.unwrap_or(0);
            let hi = date_to.unwrap_or(u64::MAX);
            clauses.push((
                Occur::Must,
                Box::new(RangeQuery::new(
                    Bound::Included(Term::from_field_u64(self.fields.created_at_ms, lo)),
                    Bound::Included(Term::from_field_u64(self.fields.created_at_ms, hi)),
                )),
            ));
        }

        let final_query = BooleanQuery::new(clauses);
        let searcher = self.reader.searcher();
        let top_docs =
            searcher.search(&final_query, &TopDocs::with_limit(limit).order_by_score())?;

        // Reconstruct 128-bit ULIDs directly from columnar fast fields (zero doc-store decompression).
        let mut seg_cols: Vec<Option<(Column<u64>, Column<u64>)>> =
            vec![None; searcher.segment_readers().len()];
        let mut results = Vec::with_capacity(top_docs.len());
        for (score, addr) in top_docs {
            let ord = addr.segment_ord as usize;
            if let Some(slot) = seg_cols.get_mut(ord) {
                if slot.is_none() {
                    let sr = searcher.segment_reader(addr.segment_ord);
                    let hi = sr.fast_fields().u64("id_hi")?;
                    let lo = sr.fast_fields().u64("id_lo")?;
                    *slot = Some((hi, lo));
                }
                if let Some((ref hi_col, ref lo_col)) = *slot
                    && let (Some(hi), Some(lo)) =
                        (hi_col.first(addr.doc_id), lo_col.first(addr.doc_id))
                {
                    let raw = (u128::from(hi) << 64) | u128::from(lo);
                    results.push((MemoryId::from_bytes(raw.to_be_bytes()), score));
                }
            }
        }
        Ok(results)
    }
}

fn build_schema() -> (Schema, Fields) {
    let mut schema_builder = Schema::builder();
    let code_text = TextOptions::default().set_indexing_options(
        TextFieldIndexing::default()
            .set_tokenizer("code_ident")
            .set_index_option(IndexRecordOption::WithFreqs),
    );
    let ns_prefix_opts = TextOptions::default().set_indexing_options(
        TextFieldIndexing::default()
            .set_tokenizer("ns_prefix")
            .set_index_option(IndexRecordOption::Basic),
    );

    let fields = Fields {
        id: schema_builder.add_text_field("id", STRING),
        id_hi: schema_builder.add_u64_field("id_hi", FAST),
        id_lo: schema_builder.add_u64_field("id_lo", FAST),
        created_at_ms: schema_builder.add_u64_field("created_at_ms", FAST),
        namespace_prefix: schema_builder.add_text_field("namespace_prefix", ns_prefix_opts),
        namespace_exact: schema_builder.add_text_field("namespace_exact", STRING),
        kind: schema_builder.add_text_field("kind", STRING),
        tag_exact: schema_builder.add_text_field("tag_exact", STRING),
        tags: schema_builder.add_text_field("tags", code_text.clone()),
        summary: schema_builder.add_text_field("summary", code_text.clone()),
        body: schema_builder.add_text_field("body", code_text.clone()),
        refs_text: schema_builder.add_text_field("refs_text", code_text),
    };
    (schema_builder.build(), fields)
}

fn build_tokenizers() -> TokenizerManager {
    let tokenizers = TokenizerManager::default();
    tokenizers.register("code_ident", CodeIdentTokenizer);
    tokenizers.register("ns_prefix", NsPrefixTokenizer);
    tokenizers
}

fn open_or_recreate_index(
    fts_dir: &std::path::Path,
    schema: Schema,
    tokenizers: TokenizerManager,
) -> Result<(Index, bool), StoreError> {
    let dir = MmapDirectory::open(fts_dir)?;
    match Index::builder()
        .schema(schema.clone())
        .tokenizers(tokenizers.clone())
        .open_or_create(dir)
    {
        Ok(idx) => Ok((idx, false)),
        Err(TantivyError::SchemaError(_)) => {
            tracing::warn!(
                dir = %fts_dir.display(),
                "FTS schema mismatch detected; recreating index directory for full rebuild"
            );
            std::fs::remove_dir_all(fts_dir)?;
            std::fs::create_dir_all(fts_dir)?;
            let fresh_dir = MmapDirectory::open(fts_dir)?;
            let idx = Index::builder()
                .schema(schema)
                .tokenizers(tokenizers)
                .open_or_create(fresh_dir)?;
            Ok((idx, true))
        }
        Err(e) => Err(StoreError::from(e)),
    }
}

fn to_tantivy_doc(fields: Fields, item: &MemoryItem) -> TantivyDocument {
    let mut doc = TantivyDocument::new();
    let raw_id = u128::from_be_bytes(item.id.to_bytes());
    doc.add_text(fields.id, item.id.to_string());
    doc.add_u64(fields.id_hi, (raw_id >> 64) as u64);
    doc.add_u64(fields.id_lo, raw_id as u64);
    doc.add_u64(fields.created_at_ms, item.created_at_ms);
    doc.add_text(fields.namespace_prefix, item.namespace.as_str());
    doc.add_text(fields.namespace_exact, item.namespace.as_str());
    doc.add_text(fields.kind, item.kind.as_str());
    if !item.tags.is_empty() {
        for tag in &item.tags {
            doc.add_text(fields.tag_exact, tag);
        }
        doc.add_text(fields.tags, item.tags.join(" "));
    }
    doc.add_text(fields.summary, &item.summary);
    if !item.body.is_empty() {
        doc.add_text(fields.body, &item.body);
    }
    if !item.references.is_empty() {
        let refs_joined = item
            .references
            .iter()
            .map(mindex_core::RefTarget::search_tokens)
            .collect::<Vec<_>>()
            .join(" ");
        doc.add_text(fields.refs_text, refs_joined);
    }
    doc
}

struct BatcherState {
    index: Index,
    writer: Option<IndexWriter>,
    reader: IndexReader,
    fields: Fields,
    hot_delta: Arc<HotDeltaBuffer>,
    commit_hook: CommitHook,
    pending: Vec<PendingEntry>,
    batch_deadline: Option<tokio::time::Instant>,
    last_rebuild_epoch: u64,
    consecutive_failures: u32,
    flush_waiters: Vec<oneshot::Sender<Result<(), StoreError>>>,
    shutdown_waiter: Option<oneshot::Sender<()>>,
}

enum MsgOutcome {
    Continue(bool),
    Break,
}

impl BatcherState {
    async fn handle_msg(&mut self, msg: Option<BatchMsg>) -> MsgOutcome {
        match msg {
            Some(BatchMsg::Index(entry)) => {
                if self.batch_deadline.is_none() {
                    self.batch_deadline = Some(
                        tokio::time::Instant::now()
                            + std::time::Duration::from_millis(MICRO_BATCH_TIMEOUT_MS),
                    );
                }
                self.pending.push(entry);
                MsgOutcome::Continue(self.pending.len() >= MICRO_BATCH_MAX)
            }
            Some(BatchMsg::Flush(tx)) => {
                self.flush_waiters.push(tx);
                MsgOutcome::Continue(true)
            }
            Some(BatchMsg::Rebuild { rx, epoch_rx, done }) => {
                let ok = self.handle_rebuild(rx, epoch_rx, done).await;
                if ok {
                    MsgOutcome::Continue(
                        !self.flush_waiters.is_empty() || self.pending.len() >= MICRO_BATCH_MAX,
                    )
                } else {
                    MsgOutcome::Break
                }
            }
            Some(BatchMsg::Shutdown(tx)) => {
                self.shutdown_waiter = Some(tx);
                MsgOutcome::Continue(true)
            }
            None => MsgOutcome::Break,
        }
    }

    async fn handle_rebuild(
        &mut self,
        chunk_rx: mpsc::Receiver<Vec<Arc<MemoryItem>>>,
        epoch_rx: oneshot::Receiver<u64>,
        done: oneshot::Sender<Result<usize, StoreError>>,
    ) -> bool {
        let writer = match self.writer.take() {
            Some(w) => w,
            None => match self
                .index
                .writer_with_num_threads(2, INDEX_WRITER_HEAP_BYTES)
            {
                Ok(w) => w,
                Err(e) => {
                    let _ = done.send(Err(StoreError::from(e)));
                    return false;
                }
            },
        };

        let (w_res, res) = exec_rebuild(
            &self.index,
            writer,
            self.reader.clone(),
            self.fields,
            chunk_rx,
        )
        .await;

        let valid = match w_res {
            Ok(w) => {
                self.writer = Some(w);
                true
            }
            Err(e) => {
                tracing::error!(error = %e, "failed to recover IndexWriter after rebuild");
                false
            }
        };

        if let Ok(rebuilt_epoch) = epoch_rx.await {
            self.last_rebuild_epoch = self.last_rebuild_epoch.max(rebuilt_epoch);
        }

        match res {
            Ok((count, rebuilt_ids)) => {
                let rebuilt_set: HashSet<MemoryId> = rebuilt_ids.iter().copied().collect();
                self.hot_delta.evict_ids(&rebuilt_ids);
                self.pending
                    .retain(|entry| !rebuilt_set.contains(&entry.item.id));
                if self.pending.is_empty() {
                    self.batch_deadline = None;
                }
                if !rebuilt_ids.is_empty()
                    && let Err(e) = (self.commit_hook)(rebuilt_ids).await
                {
                    tracing::warn!(error = %e, "failed to prune 0x0C fts_pending after rebuild");
                }
                let _ = done.send(Ok(count));
            }
            Err(e) => {
                let _ = done.send(Err(e));
            }
        }
        valid
    }

    async fn flush_pending(&mut self) -> bool {
        self.batch_deadline = None;
        if !self.pending.is_empty() {
            let mut batch = std::mem::take(&mut self.pending);
            for entry in &mut batch {
                if entry.epoch < self.last_rebuild_epoch {
                    entry.idempotent = true;
                }
            }
            let writer = match self.writer.take() {
                Some(w) => w,
                None => match self
                    .index
                    .writer_with_num_threads(2, INDEX_WRITER_HEAP_BYTES)
                {
                    Ok(w) => w,
                    Err(e) => {
                        let msg = e.to_string();
                        self.pending = batch;
                        for waiter in self.flush_waiters.drain(..) {
                            let _ = waiter.send(Err(StoreError::FtsBatchFailed(msg.clone())));
                        }
                        return false;
                    }
                },
            };

            let (w_res, returned_batch, commit_res) = exec_commit_batch(
                &self.index,
                writer,
                self.reader.clone(),
                self.fields,
                batch,
                &self.hot_delta,
                &self.commit_hook,
            )
            .await;

            let err_msg = commit_res.as_ref().err().map(ToString::to_string);
            if let Some(ref e) = err_msg {
                tracing::error!(error = %e, "tantivy micro-batch commit failed; retaining batch for retry");
                self.consecutive_failures = self.consecutive_failures.saturating_add(1);
                if let Some(mut retry_batch) = returned_batch {
                    for entry in &mut retry_batch {
                        entry.idempotent = true;
                    }
                    retry_batch.extend(std::mem::take(&mut self.pending));
                    self.pending = retry_batch;
                    let shift = self.consecutive_failures.saturating_sub(1).min(4);
                    let backoff_ms = (RETRY_BASE_BACKOFF_MS.saturating_mul(1_u64 << shift))
                        .min(RETRY_MAX_BACKOFF_MS);
                    self.batch_deadline = Some(
                        tokio::time::Instant::now() + std::time::Duration::from_millis(backoff_ms),
                    );
                }
            } else {
                self.consecutive_failures = 0;
            }
            for waiter in self.flush_waiters.drain(..) {
                let msg_res = match &err_msg {
                    None => Ok(()),
                    Some(e) => Err(StoreError::FtsBatchFailed(e.clone())),
                };
                let _ = waiter.send(msg_res);
            }
            match w_res {
                Ok(valid) => {
                    self.writer = Some(valid);
                    true
                }
                Err(e) => {
                    tracing::error!(error = %e, "failed to recover IndexWriter after commit");
                    false
                }
            }
        } else {
            for waiter in self.flush_waiters.drain(..) {
                let _ = waiter.send(Ok(()));
            }
            true
        }
    }
}

async fn run_batcher_loop(
    mut rx: mpsc::Receiver<BatchMsg>,
    index: Index,
    writer: IndexWriter,
    reader: IndexReader,
    fields: Fields,
    hot_delta: Arc<HotDeltaBuffer>,
    commit_hook: CommitHook,
) {
    let mut state = BatcherState {
        index,
        writer: Some(writer),
        reader,
        fields,
        hot_delta,
        commit_hook,
        pending: Vec::with_capacity(MICRO_BATCH_MAX),
        batch_deadline: None,
        last_rebuild_epoch: 0,
        consecutive_failures: 0,
        flush_waiters: Vec::new(),
        shutdown_waiter: None,
    };

    loop {
        let should_flush = if state.pending.is_empty()
            && state.flush_waiters.is_empty()
            && state.shutdown_waiter.is_none()
        {
            match state.handle_msg(rx.recv().await).await {
                MsgOutcome::Continue(flush) => flush,
                MsgOutcome::Break => break,
            }
        } else if !state.flush_waiters.is_empty() || state.shutdown_waiter.is_some() {
            true
        } else {
            let deadline = state.batch_deadline.unwrap_or_else(|| {
                tokio::time::Instant::now()
                    + std::time::Duration::from_millis(MICRO_BATCH_TIMEOUT_MS)
            });
            let timer = tokio::time::sleep_until(deadline);
            tokio::pin!(timer);
            tokio::select! {
                msg = rx.recv() => match msg {
                    None => true,
                    some_msg => match state.handle_msg(some_msg).await {
                        MsgOutcome::Continue(flush) => flush,
                        MsgOutcome::Break => break,
                    }
                },
                () = &mut timer => true,
            }
        };

        if should_flush {
            if !state.flush_pending().await {
                break;
            }
            if let Some(tx) = state.shutdown_waiter.take() {
                let _ = tx.send(());
                break;
            }
        }
    }

    if !state.pending.is_empty() || !state.flush_waiters.is_empty() {
        let _ = state.flush_pending().await;
    }
    if let Some(tx) = state.shutdown_waiter.take() {
        let _ = tx.send(());
    }
}

async fn exec_commit_batch(
    index: &Index,
    mut writer: IndexWriter,
    reader: IndexReader,
    fields: Fields,
    batch: Vec<PendingEntry>,
    hot_delta: &Arc<HotDeltaBuffer>,
    commit_hook: &CommitHook,
) -> (
    Result<IndexWriter, StoreError>,
    Option<Vec<PendingEntry>>,
    Result<(), StoreError>,
) {
    let committed_ids: Vec<MemoryId> = batch.iter().map(|e| e.item.id).collect();
    let max_id = committed_ids.iter().copied().max();
    let count = batch.len();

    let res = tokio::task::spawn_blocking(move || {
        let inner =
            |entries: &[PendingEntry], writer: &mut IndexWriter| -> Result<(), StoreError> {
                for entry in entries {
                    if entry.idempotent {
                        let term = Term::from_field_text(fields.id, &entry.item.id.to_string());
                        writer.delete_term(term);
                    }
                    writer.add_document(to_tantivy_doc(fields, &entry.item))?;
                }
                let mut prep = writer.prepare_commit()?;
                if let Some(id) = max_id {
                    prep.set_payload(&format!("batch:{count}:max={id}"));
                }
                prep.commit()?;
                reader.reload()?;
                Ok(())
            };
        let status = inner(&batch, &mut writer);
        (writer, batch, status)
    })
    .await;

    match res {
        Ok((w, _batch, Ok(()))) => {
            hot_delta.evict_ids(&committed_ids);
            if !committed_ids.is_empty()
                && let Err(e) = commit_hook(committed_ids).await
            {
                tracing::warn!(error = %e, "failed to prune 0x0C fts_pending outbox entries");
            }
            (Ok(w), None, Ok(()))
        }
        Ok((w, batch, Err(e))) => (Ok(w), Some(batch), Err(e)),
        Err(join_err) => {
            let recreated = index
                .writer_with_num_threads(2, INDEX_WRITER_HEAP_BYTES)
                .map_err(StoreError::from);
            (recreated, None, Err(StoreError::TaskJoin(join_err)))
        }
    }
}

async fn exec_rebuild(
    index: &Index,
    mut writer: IndexWriter,
    reader: IndexReader,
    fields: Fields,
    mut chunk_rx: mpsc::Receiver<Vec<Arc<MemoryItem>>>,
) -> (
    Result<IndexWriter, StoreError>,
    Result<(usize, Vec<MemoryId>), StoreError>,
) {
    let res = tokio::task::spawn_blocking(move || {
        let mut inner = || -> Result<(usize, Vec<MemoryId>), StoreError> {
            writer.delete_all_documents()?;
            let mut count = 0_usize;
            let mut max_id: Option<MemoryId> = None;
            let mut rebuilt_ids = Vec::new();
            while let Some(chunk) = chunk_rx.blocking_recv() {
                for item in chunk {
                    rebuilt_ids.push(item.id);
                    max_id = Some(max_id.map_or(item.id, |prev| prev.max(item.id)));
                    writer.add_document(to_tantivy_doc(fields, &item))?;
                    count += 1;
                }
            }
            let mut prep = writer.prepare_commit()?;
            if let Some(id) = max_id {
                prep.set_payload(&format!("rebuild:{count}:max={id}"));
            } else {
                prep.set_payload("rebuild:0");
            }
            prep.commit()?;
            reader.reload()?;
            Ok((count, rebuilt_ids))
        };
        let status = inner();
        (writer, status)
    })
    .await;

    match res {
        Ok((w, ok_or_err)) => (Ok(w), ok_or_err),
        Err(join_err) => {
            let recreated = index
                .writer_with_num_threads(2, INDEX_WRITER_HEAP_BYTES)
                .map_err(StoreError::from);
            (recreated, Err(StoreError::TaskJoin(join_err)))
        }
    }
}
