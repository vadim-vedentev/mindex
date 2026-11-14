use crate::error::StoreError;
use crate::hot_cache::{HotDeltaBuffer, tokenize_code_ident};
use mindex_core::{MemoryId, MemoryItem, MemoryKind, Namespace};
use std::ops::Bound;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use tantivy::collector::TopDocs;
use tantivy::directory::MmapDirectory;
use tantivy::query::{BooleanQuery, Occur, Query, QueryParser, RangeQuery, TermQuery};
use tantivy::schema::{
    FAST, Field, IndexRecordOption, STORED, STRING, Schema, TextFieldIndexing, TextOptions, Value,
};
use tantivy::tokenizer::{Token, TokenStream, Tokenizer, TokenizerManager};
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument, Term};
use tokio::sync::{mpsc, oneshot};

const INDEX_WRITER_HEAP_BYTES: usize = 32 * 1024 * 1024;
const MICRO_BATCH_MAX: usize = 256;
const MICRO_BATCH_TIMEOUT_MS: u64 = 50;

#[derive(Clone, Default)]
struct CodeIdentTokenizer {
    tokens: Vec<String>,
}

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
        self.tokens = tokenize_code_ident(text);
        let tokens = self
            .tokens
            .iter()
            .enumerate()
            .map(|(pos, t)| Token {
                offset_from: 0,
                offset_to: text.len(),
                position: pos,
                text: t.clone(),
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
    created_at_ms: Field,
    namespace_prefix: Field,
    namespace_exact: Field,
    kind: Field,
    tags: Field,
    summary: Field,
    body: Field,
    refs_text: Field,
}

enum BatchMsg {
    Index {
        generation: u64,
        item: Arc<MemoryItem>,
    },
    Flush(oneshot::Sender<Result<(), StoreError>>),
    Rebuild {
        items: Vec<Arc<MemoryItem>>,
        done: oneshot::Sender<Result<usize, StoreError>>,
    },
    Shutdown(oneshot::Sender<()>),
}

/// Asynchronous Tantivy full-text index paired with wait-free `IndexReader` searchers.
pub struct FtsIndex {
    index: Index,
    reader: IndexReader,
    fields: Fields,
    tx: mpsc::Sender<BatchMsg>,
}

impl FtsIndex {
    pub fn open(
        fts_dir: &Path,
        hot_delta: Arc<HotDeltaBuffer>,
        watermark_callback: Arc<dyn Fn(MemoryId) + Send + Sync>,
    ) -> Result<Self, StoreError> {
        std::fs::create_dir_all(fts_dir)?;

        let mut schema_builder = Schema::builder();
        let code_text = TextOptions::default().set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer("code_ident")
                .set_index_option(IndexRecordOption::WithFreqsAndPositions),
        );
        let ns_prefix_opts = TextOptions::default().set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer("ns_prefix")
                .set_index_option(IndexRecordOption::Basic),
        );

        let fields = Fields {
            id: schema_builder.add_text_field("id", STRING | STORED),
            created_at_ms: schema_builder.add_u64_field("created_at_ms", FAST),
            namespace_prefix: schema_builder.add_text_field("namespace_prefix", ns_prefix_opts),
            namespace_exact: schema_builder.add_text_field("namespace_exact", STRING),
            kind: schema_builder.add_text_field("kind", STRING | FAST),
            tags: schema_builder.add_text_field("tags", code_text.clone()),
            summary: schema_builder.add_text_field("summary", code_text.clone()),
            body: schema_builder.add_text_field("body", code_text.clone()),
            refs_text: schema_builder.add_text_field("refs_text", code_text),
        };
        let schema = schema_builder.build();

        let tokenizers = TokenizerManager::default();
        tokenizers.register("code_ident", CodeIdentTokenizer::default());
        tokenizers.register("ns_prefix", NsPrefixTokenizer);

        let dir = MmapDirectory::open(fts_dir)?;
        let index = Index::builder()
            .schema(schema)
            .tokenizers(tokenizers)
            .open_or_create(dir)?;

        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;

        let writer = index.writer_with_num_threads(2, INDEX_WRITER_HEAP_BYTES)?;
        let (tx, rx) = mpsc::channel(4096);

        let reader_clone = reader.clone();
        let index_clone = index.clone();
        tokio::spawn(run_batcher_loop(
            rx,
            index_clone,
            writer,
            reader_clone,
            fields,
            hot_delta,
            watermark_callback,
        ));

        Ok(Self {
            index,
            reader,
            fields,
            tx,
        })
    }

    pub async fn enqueue(&self, generation: u64, item: Arc<MemoryItem>) -> Result<(), StoreError> {
        self.tx
            .send(BatchMsg::Index { generation, item })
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

    pub async fn rebuild(&self, items: Vec<Arc<MemoryItem>>) -> Result<usize, StoreError> {
        let (done_tx, done_rx) = oneshot::channel();
        self.tx
            .send(BatchMsg::Rebuild {
                items,
                done: done_tx,
            })
            .await
            .map_err(|_| StoreError::IndexerClosed)?;
        done_rx.await.map_err(|_| StoreError::IndexerClosed)?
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

        let mut parser = QueryParser::for_index(
            &self.index,
            vec![
                self.fields.summary,
                self.fields.tags,
                self.fields.body,
                self.fields.refs_text,
            ],
        );
        parser.set_field_boost(self.fields.summary, 2.5);
        parser.set_field_boost(self.fields.tags, 2.0);
        parser.set_field_boost(self.fields.refs_text, 1.5);
        parser.set_field_boost(self.fields.body, 1.0);

        let safe_query = q_tokens.join(" ");
        let (parsed, _errors) = parser.parse_query_lenient(&safe_query);

        let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![(Occur::Must, parsed)];

        if let Some(ns) = namespace {
            let field = if include_sub_ns {
                self.fields.namespace_prefix
            } else {
                self.fields.namespace_exact
            };
            let term = Term::from_field_text(field, ns.as_str());
            clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
            ));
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

        let mut results = Vec::with_capacity(top_docs.len());
        for (score, addr) in top_docs {
            let doc: TantivyDocument = searcher.doc(addr)?;
            if let Some(id_str) = doc.get_first(self.fields.id).and_then(|v| v.as_str())
                && let Ok(id) = MemoryId::from_str(id_str)
            {
                results.push((id, score));
            }
        }
        Ok(results)
    }
}

fn to_tantivy_doc(fields: Fields, item: &MemoryItem) -> TantivyDocument {
    let mut doc = TantivyDocument::new();
    doc.add_text(fields.id, item.id.to_string());
    doc.add_u64(fields.created_at_ms, item.created_at_ms);
    doc.add_text(fields.namespace_prefix, item.namespace.as_str());
    doc.add_text(fields.namespace_exact, item.namespace.as_str());
    doc.add_text(fields.kind, item.kind.as_str());
    if !item.tags.is_empty() {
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

async fn run_batcher_loop(
    mut rx: mpsc::Receiver<BatchMsg>,
    index: Index,
    mut writer: IndexWriter,
    reader: IndexReader,
    fields: Fields,
    hot_delta: Arc<HotDeltaBuffer>,
    watermark_callback: Arc<dyn Fn(MemoryId) + Send + Sync>,
) {
    let mut pending: Vec<(u64, Arc<MemoryItem>)> = Vec::with_capacity(MICRO_BATCH_MAX);
    let mut flush_waiters: Vec<oneshot::Sender<Result<(), StoreError>>> = Vec::new();
    let mut shutdown_waiter: Option<oneshot::Sender<()>> = None;

    loop {
        let should_flush = if pending.is_empty()
            && flush_waiters.is_empty()
            && shutdown_waiter.is_none()
        {
            match rx.recv().await {
                Some(BatchMsg::Index { generation, item }) => {
                    pending.push((generation, item));
                    pending.len() >= MICRO_BATCH_MAX
                }
                Some(BatchMsg::Flush(tx)) => {
                    flush_waiters.push(tx);
                    true
                }
                Some(BatchMsg::Rebuild { items, done }) => {
                    let (w, res) = exec_rebuild(
                        &index,
                        writer,
                        reader.clone(),
                        fields,
                        items,
                        &hot_delta,
                        &watermark_callback,
                    )
                    .await;
                    let _ = done.send(res);
                    match w {
                        Ok(valid) => writer = valid,
                        Err(e) => {
                            tracing::error!(error = %e, "failed to recover IndexWriter after rebuild");
                            break;
                        }
                    }
                    false
                }
                Some(BatchMsg::Shutdown(tx)) => {
                    shutdown_waiter = Some(tx);
                    true
                }
                None => break,
            }
        } else {
            let timer =
                tokio::time::sleep(std::time::Duration::from_millis(MICRO_BATCH_TIMEOUT_MS));
            tokio::pin!(timer);
            tokio::select! {
                msg = rx.recv() => match msg {
                    Some(BatchMsg::Index { generation, item }) => {
                        pending.push((generation, item));
                        pending.len() >= MICRO_BATCH_MAX
                    }
                    Some(BatchMsg::Flush(tx)) => {
                        flush_waiters.push(tx);
                        true
                    }
                    Some(BatchMsg::Rebuild { items, done }) => {
                        let (w, res) = exec_rebuild(
                            &index,
                            writer,
                            reader.clone(),
                            fields,
                            items,
                            &hot_delta,
                            &watermark_callback,
                        ).await;
                        let _ = done.send(res);
                        match w {
                            Ok(valid) => writer = valid,
                            Err(e) => {
                                tracing::error!(error = %e, "failed to recover IndexWriter after rebuild");
                                break;
                            }
                        }
                        false
                    }
                    Some(BatchMsg::Shutdown(tx)) => {
                        shutdown_waiter = Some(tx);
                        true
                    }
                    None => true,
                },
                () = &mut timer => true,
            }
        };

        if should_flush {
            if !pending.is_empty() {
                let batch = std::mem::take(&mut pending);
                let (w, res) = exec_commit_batch(
                    &index,
                    writer,
                    reader.clone(),
                    fields,
                    batch,
                    &hot_delta,
                    &watermark_callback,
                )
                .await;
                let err_msg = res.as_ref().err().map(ToString::to_string);
                if let Some(ref e) = err_msg {
                    tracing::error!(error = %e, "tantivy micro-batch commit failed");
                }
                for waiter in flush_waiters.drain(..) {
                    let msg_res = match &err_msg {
                        None => Ok(()),
                        Some(e) => Err(StoreError::Io(std::io::Error::other(e.clone()))),
                    };
                    let _ = waiter.send(msg_res);
                }
                match w {
                    Ok(valid) => writer = valid,
                    Err(e) => {
                        tracing::error!(error = %e, "failed to recover IndexWriter after commit");
                        break;
                    }
                }
            } else {
                for waiter in flush_waiters.drain(..) {
                    let _ = waiter.send(Ok(()));
                }
            }

            if let Some(tx) = shutdown_waiter.take() {
                let _ = tx.send(());
                break;
            }
        }
    }
}

async fn exec_commit_batch(
    index: &Index,
    mut writer: IndexWriter,
    reader: IndexReader,
    fields: Fields,
    batch: Vec<(u64, Arc<MemoryItem>)>,
    hot_delta: &Arc<HotDeltaBuffer>,
    watermark_callback: &Arc<dyn Fn(MemoryId) + Send + Sync>,
) -> (Result<IndexWriter, StoreError>, Result<(), StoreError>) {
    let max_gen = batch.iter().map(|(g, _)| *g).max().unwrap_or(0);
    let max_id = batch.iter().map(|(_, item)| item.id).max();
    let res = tokio::task::spawn_blocking(move || {
        let inner = || -> Result<(), StoreError> {
            for (_, item) in batch {
                writer.add_document(to_tantivy_doc(fields, &item))?;
            }
            writer.commit()?;
            reader.reload()?;
            Ok(())
        };
        let status = inner();
        (writer, status)
    })
    .await;

    match res {
        Ok((w, Ok(()))) => {
            hot_delta.evict_up_to(max_gen);
            if let Some(id) = max_id {
                watermark_callback(id);
            }
            (Ok(w), Ok(()))
        }
        Ok((w, Err(e))) => (Ok(w), Err(e)),
        Err(join_err) => {
            let err_str = join_err.to_string();
            let recreated = index
                .writer_with_num_threads(2, INDEX_WRITER_HEAP_BYTES)
                .map_err(StoreError::from);
            (
                recreated,
                Err(StoreError::Io(std::io::Error::other(err_str))),
            )
        }
    }
}

async fn exec_rebuild(
    index: &Index,
    mut writer: IndexWriter,
    reader: IndexReader,
    fields: Fields,
    items: Vec<Arc<MemoryItem>>,
    hot_delta: &Arc<HotDeltaBuffer>,
    watermark_callback: &Arc<dyn Fn(MemoryId) + Send + Sync>,
) -> (Result<IndexWriter, StoreError>, Result<usize, StoreError>) {
    let count = items.len();
    let max_id = items.iter().map(|item| item.id).max();
    let res = tokio::task::spawn_blocking(move || {
        let inner = || -> Result<usize, StoreError> {
            writer.delete_all_documents()?;
            for item in items {
                writer.add_document(to_tantivy_doc(fields, &item))?;
            }
            writer.commit()?;
            reader.reload()?;
            Ok(count)
        };
        let status = inner();
        (writer, status)
    })
    .await;

    match res {
        Ok((w, Ok(n))) => {
            hot_delta.evict_up_to(u64::MAX);
            if let Some(id) = max_id {
                watermark_callback(id);
            }
            (Ok(w), Ok(n))
        }
        Ok((w, Err(e))) => (Ok(w), Err(e)),
        Err(join_err) => {
            let err_str = join_err.to_string();
            let recreated = index
                .writer_with_num_threads(2, INDEX_WRITER_HEAP_BYTES)
                .map_err(StoreError::from);
            (
                recreated,
                Err(StoreError::Io(std::io::Error::other(err_str))),
            )
        }
    }
}
