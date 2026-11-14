use crate::codec::{decode_edge, decode_item, encode_edge, encode_item};
use crate::error::StoreError;
use crate::fts::FtsIndex;
use crate::hot_cache::{CompactNodeMeta, HotDeltaBuffer, HotGraphCache, NamespaceInfo};
use crate::keys::{
    META_TANTIVY_WATERMARK, PREFIX_EDGE, PREFIX_EDGE_IN, PREFIX_EDGE_OUT, PREFIX_MEM, PREFIX_REF,
    date_bounds, date_key, date_value, decode_ulid_suffix, dedup_key, edge_in_key, edge_key,
    edge_out_key, mem_key, ns_children_prefix, ns_exact_prefix, ns_key, prefix_upper_bound,
    ref_key, ref_prefix, tag_key, tag_prefix,
};
use futures::future::try_join_all;
use mindex_core::{
    CaptureMode, CompactEdge, EdgeAssertion, EdgeKind, EffectiveState, MemoryDraft, MemoryId,
    MemoryItem, MemoryKind, Namespace, RefTarget, build_edge_assertion, validate_and_build,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use surrealkv::{Durability, LSMIterator, Mode, Tree, TreeBuilder};

/// Configuration for opening a local `MemoryStore`.
#[derive(Debug, Clone)]
pub struct StoreConfig {
    pub data_dir: PathBuf,
    pub durability: Durability,
    pub auto_dedup_hamming: u32,
}

impl StoreConfig {
    #[must_use]
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            durability: Durability::Eventual,
            auto_dedup_hamming: 3,
        }
    }

    #[must_use]
    pub fn with_immediate_durability(mut self, immediate: bool) -> Self {
        self.durability = if immediate {
            Durability::Immediate
        } else {
            Durability::Eventual
        };
        self
    }
}

/// Receipt returned from storing a memory item.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RememberOutcome {
    pub item: MemoryItem,
    pub effective_state: EffectiveState,
    pub deduplicated_of: Option<MemoryId>,
    pub edges_created: Vec<MemoryId>,
}

/// Summary metrics for `memory_maintain` diagnostics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreStats {
    pub data_dir: String,
    pub total_memories: usize,
    pub pending_fts_docs: usize,
    pub namespaces: usize,
}

/// Export/import JSONL line record.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "record_type", rename_all = "snake_case")]
enum JsonlRecord {
    Memory(MemoryItem),
    Edge(EdgeAssertion),
}

/// Hybrid `SurrealKV` + `Tantivy` + lock-free RAM associative memory engine.
pub struct MemoryStore {
    config: StoreConfig,
    tree: Arc<Tree>,
    fts: Arc<FtsIndex>,
    hot_graph: Arc<HotGraphCache>,
    hot_delta: Arc<HotDeltaBuffer>,
}

impl MemoryStore {
    /// Opens or initializes the hybrid local storage engine and hydrates RAM graph state.
    pub async fn open(config: StoreConfig) -> Result<Self, StoreError> {
        std::fs::create_dir_all(&config.data_dir)?;
        let kv_dir = config.data_dir.join("kv");
        let fts_dir = config.data_dir.join("fts");

        let tree = Arc::new(
            TreeBuilder::new()
                .with_path(kv_dir)
                .with_enable_vlog(true)
                .with_vlog_value_threshold(1024)
                .build_async()
                .await?,
        );

        let hot_graph = Arc::new(HotGraphCache::new());
        let hot_delta = Arc::new(HotDeltaBuffer::new());

        let tree_for_wm = Arc::clone(&tree);
        let watermark_cb: Arc<dyn Fn(MemoryId) + Send + Sync> = Arc::new(move |id| {
            let tree = Arc::clone(&tree_for_wm);
            tokio::spawn(async move {
                if let Ok(mut tx) = tree.begin_with_mode(Mode::WriteOnly)
                    && tx.set(META_TANTIVY_WATERMARK, &id.to_bytes()).is_ok()
                {
                    let _ = tx.commit().await;
                }
            });
        });

        let fts = Arc::new(FtsIndex::open(
            &fts_dir,
            Arc::clone(&hot_delta),
            watermark_cb,
        )?);

        let store = Self {
            config,
            tree,
            fts,
            hot_graph,
            hot_delta,
        };
        store.recover_and_hydrate().await?;
        Ok(store)
    }

    async fn recover_and_hydrate(&self) -> Result<(), StoreError> {
        let tx = self.tree.begin_with_mode(Mode::ReadOnly)?;

        let watermark: Option<MemoryId> = tx
            .get(META_TANTIVY_WATERMARK)?
            .and_then(|bytes| bytes.try_into().ok().map(MemoryId::from_bytes));

        let mut replay_items: Vec<Arc<MemoryItem>> = Vec::new();
        {
            let mut iter = tx.range(&[PREFIX_MEM], &[PREFIX_MEM + 1])?;
            iter.seek_first()?;
            while iter.valid() {
                let raw = iter.value_ref()?;
                let item = decode_item(&raw)?;
                self.hot_graph.insert_item(&item);
                if watermark.is_none_or(|wm| item.id > wm) {
                    replay_items.push(Arc::new(item));
                }
                iter.next()?;
            }
        }
        {
            let mut iter = tx.range(&[PREFIX_EDGE], &[PREFIX_EDGE + 1])?;
            iter.seek_first()?;
            while iter.valid() {
                let raw = iter.value_ref()?;
                let edge = decode_edge(&raw)?;
                let _ = self.hot_graph.insert_edge(&edge);
                iter.next()?;
            }
        }
        drop(tx);

        if !replay_items.is_empty() {
            for item in replay_items {
                let generation = self.hot_delta.insert(Arc::clone(&item));
                self.fts.enqueue(generation, item).await?;
            }
            self.fts.flush().await?;
        }
        Ok(())
    }

    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.config.data_dir
    }

    /// Stores a single memory item using non-blocking parallel `WriteOnly` commits.
    pub async fn remember(&self, draft: MemoryDraft) -> Result<RememberOutcome, StoreError> {
        let auto_mode = matches!(draft.source.mode, CaptureMode::Auto);
        let (item, edges) = validate_and_build(draft)?;

        if auto_mode
            && let Some(existing_id) = self.hot_graph.find_auto_duplicate(
                &item.namespace,
                item.content_hash,
                item.simhash,
                self.config.auto_dedup_hamming,
            )
            && let Some((existing_item, state)) = self.get(existing_id)?
        {
            return Ok(RememberOutcome {
                item: existing_item,
                effective_state: state,
                deduplicated_of: Some(existing_id),
                edges_created: Vec::new(),
            });
        }

        for edge in &edges {
            if !self.hot_graph.contains(edge.to) {
                return Err(StoreError::MemoryNotFound(edge.to));
            }
        }

        let mut tx = self.begin_write_tx()?;
        write_item_to_tx(&mut tx, &item)?;

        let mut edges_created = Vec::with_capacity(edges.len());
        for edge in &edges {
            write_edge_to_tx(&mut tx, edge)?;
            edges_created.push(edge.id);
        }

        tx.commit().await?;

        self.hot_graph.insert_item(&item);
        for edge in &edges {
            let _ = self.hot_graph.insert_edge(edge);
        }

        let item_arc = Arc::new(item);
        let generation = self.hot_delta.insert(Arc::clone(&item_arc));
        self.fts.enqueue(generation, Arc::clone(&item_arc)).await?;

        let state = self.hot_graph.effective_state(item_arc.id, None);
        Ok(RememberOutcome {
            item: (*item_arc).clone(),
            effective_state: state,
            deduplicated_of: None,
            edges_created,
        })
    }

    /// Stores a batch of memory items concurrently through `SurrealKV`'s commit ring.
    pub async fn remember_batch(
        &self,
        drafts: Vec<MemoryDraft>,
    ) -> Result<Vec<RememberOutcome>, StoreError> {
        let futs = drafts.into_iter().map(|d| self.remember(d));
        try_join_all(futs).await
    }

    /// Appends a new immutable graph assertion linking `from` -> `to`.
    pub async fn link(
        &self,
        from: MemoryId,
        to: MemoryId,
        kind: EdgeKind,
        session_id: Option<String>,
        rationale: Option<String>,
    ) -> Result<(EdgeAssertion, EffectiveState), StoreError> {
        if !self.hot_graph.contains(from) {
            return Err(StoreError::MemoryNotFound(from));
        }
        if !self.hot_graph.contains(to) {
            return Err(StoreError::MemoryNotFound(to));
        }
        let edge = build_edge_assertion(from, to, kind, session_id, rationale)?;

        let mut tx = self.begin_write_tx()?;
        write_edge_to_tx(&mut tx, &edge)?;
        tx.commit().await?;

        let target_state = self.hot_graph.insert_edge(&edge);
        Ok((edge, target_state))
    }

    /// Lock-free MVCC point read by `MemoryId`.
    pub fn get(&self, id: MemoryId) -> Result<Option<(MemoryItem, EffectiveState)>, StoreError> {
        let tx = self.tree.begin_with_mode(Mode::ReadOnly)?;
        let Some(raw) = tx.get(mem_key(id))? else {
            return Ok(None);
        };
        let item = decode_item(&raw)?;
        let state = self.hot_graph.effective_state(id, None);
        Ok(Some((item, state)))
    }

    /// Batch MVCC read pinning a single snapshot.
    pub fn get_many(
        &self,
        ids: &[MemoryId],
    ) -> Result<Vec<(MemoryItem, EffectiveState)>, StoreError> {
        let tx = self.tree.begin_with_mode(Mode::ReadOnly)?;
        let mut out = Vec::with_capacity(ids.len());
        for &id in ids {
            if let Some(raw) = tx.get(mem_key(id))? {
                let item = decode_item(&raw)?;
                let state = self.hot_graph.effective_state(id, None);
                out.push((item, state));
            }
        }
        Ok(out)
    }

    /// Reads full `EdgeAssertion` records (including rationales & sessions) touching `id`.
    pub fn get_edge_details(&self, id: MemoryId) -> Result<Vec<EdgeAssertion>, StoreError> {
        let tx = self.tree.begin_with_mode(Mode::ReadOnly)?;
        let mut edge_ids = HashSet::new();
        for prefix_byte in [PREFIX_EDGE_OUT, PREFIX_EDGE_IN] {
            let mut prefix = Vec::with_capacity(17);
            prefix.push(prefix_byte);
            prefix.extend_from_slice(&id.to_bytes());
            let end = prefix_upper_bound(&prefix).unwrap_or_else(|| vec![prefix_byte + 1]);
            let mut iter = tx.range(prefix, end)?;
            iter.seek_first()?;
            while iter.valid() {
                let eid = decode_ulid_suffix(iter.key().user_key(), 34, "edge_adj")?;
                edge_ids.insert(eid);
                iter.next()?;
            }
        }
        let mut details: Vec<EdgeAssertion> = Vec::with_capacity(edge_ids.len());
        for eid in edge_ids {
            if let Some(raw) = tx.get(edge_key(eid))? {
                details.push(decode_edge(&raw)?);
            }
        }
        details.sort_by_key(|e| (e.created_at_ms, e.id));
        Ok(details)
    }

    #[must_use]
    pub fn hot_graph(&self) -> &HotGraphCache {
        &self.hot_graph
    }

    #[must_use]
    pub fn node_meta(&self, id: MemoryId) -> Option<Arc<CompactNodeMeta>> {
        self.hot_graph.node_meta(id)
    }

    #[must_use]
    pub fn edges_out(&self, id: MemoryId) -> Arc<[CompactEdge]> {
        self.hot_graph.edges_out(id)
    }

    #[must_use]
    pub fn edges_in(&self, id: MemoryId) -> Arc<[CompactEdge]> {
        self.hot_graph.edges_in(id)
    }

    #[must_use]
    pub fn effective_state(&self, id: MemoryId, as_of_ms: Option<u64>) -> EffectiveState {
        self.hot_graph.effective_state(id, as_of_ms)
    }

    #[must_use]
    pub fn shared_reference_peers(
        &self,
        id: MemoryId,
        cap_per_ref: usize,
    ) -> Vec<(MemoryId, RefTarget)> {
        self.hot_graph.shared_reference_peers(id, cap_per_ref)
    }

    /// Scans reference index entries newest-first via MVCC snapshot.
    pub fn scan_by_reference(
        &self,
        ref_kind: Option<u8>,
        value_query: &str,
        limit: usize,
    ) -> Result<Vec<MemoryId>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let needle = value_query.trim().to_ascii_lowercase();
        let tx = self.tree.begin_with_mode(Mode::ReadOnly)?;
        let mut ids = Vec::new();
        let mut seen = HashSet::new();

        if let Some(kind) = ref_kind {
            let prefix = ref_prefix(Some(kind), &needle);
            self.collect_ulid_suffix_prefix(&tx, &prefix, 19, "ref", limit, &mut seen, &mut ids)?;
        } else {
            // Try direct GitObject prefixes (`commit:`, `branch:`, `diff:`, `tag:`) and plain prefixes.
            let candidate_prefixes = [
                ref_prefix(Some(RefTarget::KIND_GIT_OBJECT), &needle),
                ref_prefix(
                    Some(RefTarget::KIND_GIT_OBJECT),
                    &format!("commit:{needle}"),
                ),
                ref_prefix(
                    Some(RefTarget::KIND_GIT_OBJECT),
                    &format!("branch:{needle}"),
                ),
                ref_prefix(Some(RefTarget::KIND_GIT_OBJECT), &format!("diff:{needle}")),
                ref_prefix(Some(RefTarget::KIND_SESSION), value_query.trim()),
                ref_prefix(Some(RefTarget::KIND_FILE_SPAN), value_query.trim()),
                ref_prefix(Some(RefTarget::KIND_URI), &needle),
                ref_prefix(Some(RefTarget::KIND_MEMORY), value_query.trim()),
            ];
            for prefix in candidate_prefixes {
                if ids.len() >= limit {
                    break;
                }
                self.collect_ulid_suffix_prefix(
                    &tx, &prefix, 19, "ref", limit, &mut seen, &mut ids,
                )?;
            }

            // Fallback substring check over canonical ref keys when partial filename/OID supplied.
            if ids.len() < limit && !needle.is_empty() {
                let prefix = ref_prefix(None, "");
                let end = vec![PREFIX_REF + 1];
                let mut iter = tx.range(prefix, end)?;
                iter.seek_last()?;
                while iter.valid() && ids.len() < limit {
                    let key = iter.key().user_key();
                    if key.len() >= 19 {
                        let canon_bytes = &key[2..key.len() - 17];
                        if let Ok(canon) = std::str::from_utf8(canon_bytes)
                            && canon.to_ascii_lowercase().contains(&needle)
                        {
                            let id = decode_ulid_suffix(key, 19, "ref")?;
                            if seen.insert(id) {
                                ids.push(id);
                            }
                        }
                    }
                    iter.prev()?;
                }
            }
        }
        Ok(ids)
    }

    /// Scans `0x06ns:` newest-first for exact namespace and optional hierarchical children.
    pub fn scan_by_namespace(
        &self,
        ns: &Namespace,
        include_children: bool,
        date_from: Option<u64>,
        date_to: Option<u64>,
        limit: usize,
    ) -> Result<Vec<MemoryId>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let tx = self.tree.begin_with_mode(Mode::ReadOnly)?;
        let mut results = Vec::new();
        let mut seen = HashSet::new();

        let mut prefixes = vec![ns_exact_prefix(ns)];
        if include_children {
            prefixes.push(ns_children_prefix(ns));
        }

        let scan_cap = limit.saturating_mul(8).max(200);
        for prefix in prefixes {
            let end =
                prefix_upper_bound(&prefix).unwrap_or_else(|| vec![crate::keys::PREFIX_NS + 1]);
            let mut iter = tx.range(prefix, end)?;
            iter.seek_last()?;
            while iter.valid() && results.len() < scan_cap {
                let key = iter.key().user_key();
                if key.len() >= 26 {
                    let ts_start = key.len() - 24;
                    let ts_bytes: [u8; 8] = key[ts_start..ts_start + 8]
                        .try_into()
                        .map_err(|_| StoreError::CorruptKey("ns_ts"))?;
                    let ts_ms = u64::from_be_bytes(ts_bytes);
                    let in_range =
                        date_from.is_none_or(|f| ts_ms >= f) && date_to.is_none_or(|t| ts_ms <= t);
                    if in_range {
                        let id = decode_ulid_suffix(key, 26, "ns")?;
                        if seen.insert(id) {
                            results.push(id);
                        }
                    }
                }
                iter.prev()?;
            }
        }
        results.sort_by(|a, b| b.cmp(a));
        results.truncate(limit);
        Ok(results)
    }

    /// Scans `0x07date:` newest-first inside `[date_from, date_to]`.
    pub fn scan_by_date(
        &self,
        date_from: Option<u64>,
        date_to: Option<u64>,
        limit: usize,
    ) -> Result<Vec<MemoryId>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let tx = self.tree.begin_with_mode(Mode::ReadOnly)?;
        let (start, end) = date_bounds(date_from, date_to);
        let mut iter = tx.range(start, end)?;
        iter.seek_last()?;
        let mut ids = Vec::new();
        while iter.valid() && ids.len() < limit {
            let id = decode_ulid_suffix(iter.key().user_key(), 25, "date")?;
            ids.push(id);
            iter.prev()?;
        }
        Ok(ids)
    }

    /// Scans `0x08tag:` newest-first.
    pub fn scan_by_tag(&self, tag: &str, limit: usize) -> Result<Vec<MemoryId>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let norm = tag.trim().to_ascii_lowercase();
        let prefix = tag_prefix(&norm);
        let tx = self.tree.begin_with_mode(Mode::ReadOnly)?;
        let mut ids = Vec::new();
        let mut seen = HashSet::new();
        self.collect_ulid_suffix_prefix(&tx, &prefix, 18, "tag", limit, &mut seen, &mut ids)?;
        Ok(ids)
    }

    /// Searches committed Tantivy segments PLUS the lock-free `HotDeltaBuffer`.
    #[allow(clippy::too_many_arguments)]
    pub fn search_lexical(
        &self,
        query: &str,
        namespace: Option<&Namespace>,
        include_sub_ns: bool,
        kinds: Option<&[MemoryKind]>,
        date_from: Option<u64>,
        date_to: Option<u64>,
        limit: usize,
    ) -> Result<Vec<(MemoryId, f32)>, StoreError> {
        let mut merged: HashMap<MemoryId, f32> = HashMap::new();
        for (id, score) in self.fts.search(
            query,
            namespace,
            include_sub_ns,
            kinds,
            date_from,
            date_to,
            limit,
        )? {
            merged
                .entry(id)
                .and_modify(|s| *s = s.max(score))
                .or_insert(score);
        }
        for (id, score) in
            self.hot_delta
                .search(query, namespace, include_sub_ns, kinds, date_from, date_to)
        {
            merged
                .entry(id)
                .and_modify(|s| *s = s.max(score))
                .or_insert(score);
        }
        let mut list: Vec<(MemoryId, f32)> = merged.into_iter().collect();
        list.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
        list.truncate(limit);
        Ok(list)
    }

    #[must_use]
    pub fn namespace_stats(&self, prefix: Option<&Namespace>) -> Vec<NamespaceInfo> {
        self.hot_graph.namespace_stats(prefix)
    }

    #[must_use]
    pub fn stats(&self) -> StoreStats {
        StoreStats {
            data_dir: self.config.data_dir.display().to_string(),
            total_memories: self.hot_graph.node_count(),
            pending_fts_docs: self.hot_delta.pending_len(),
            namespaces: self.hot_graph.namespace_stats(None).len(),
        }
    }

    pub async fn flush(&self) -> Result<(), StoreError> {
        self.fts.flush().await?;
        self.tree.flush_wal(true)?;
        Ok(())
    }

    pub async fn rebuild_fts(&self) -> Result<usize, StoreError> {
        let items = {
            let tx = self.tree.begin_with_mode(Mode::ReadOnly)?;
            let mut list = Vec::new();
            let mut iter = tx.range(&[PREFIX_MEM], &[PREFIX_MEM + 1])?;
            iter.seek_first()?;
            while iter.valid() {
                let raw = iter.value_ref()?;
                let item = decode_item(&raw)?;
                list.push(Arc::new(item));
                iter.next()?;
            }
            list
        };
        self.fts.rebuild(items).await
    }

    pub fn export_jsonl(&self, path: &Path) -> Result<usize, StoreError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = File::create(path)?;
        let mut writer = BufWriter::new(file);
        let tx = self.tree.begin_with_mode(Mode::ReadOnly)?;
        let mut count = 0_usize;

        let mut mem_iter = tx.range(&[PREFIX_MEM], &[PREFIX_MEM + 1])?;
        mem_iter.seek_first()?;
        while mem_iter.valid() {
            let item = decode_item(&mem_iter.value_ref()?)?;
            serde_json::to_writer(&mut writer, &JsonlRecord::Memory(item))?;
            writer.write_all(b"\n")?;
            count += 1;
            mem_iter.next()?;
        }

        let mut edge_iter = tx.range(&[PREFIX_EDGE], &[PREFIX_EDGE + 1])?;
        edge_iter.seek_first()?;
        while edge_iter.valid() {
            let edge = decode_edge(&edge_iter.value_ref()?)?;
            serde_json::to_writer(&mut writer, &JsonlRecord::Edge(edge))?;
            writer.write_all(b"\n")?;
            count += 1;
            edge_iter.next()?;
        }

        writer.flush()?;
        Ok(count)
    }

    pub async fn import_jsonl(&self, path: &Path) -> Result<(usize, usize), StoreError> {
        let file = File::open(path)?;
        let reader = BufReader::new(file);
        let mut memories = Vec::new();
        let mut edges = Vec::new();

        for line in reader.lines() {
            let line = line?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            match serde_json::from_str::<JsonlRecord>(trimmed)? {
                JsonlRecord::Memory(m) => memories.push(m),
                JsonlRecord::Edge(e) => edges.push(e),
            }
        }

        let mut imported_mem = 0_usize;
        for item in memories {
            if self.hot_graph.contains(item.id) {
                continue;
            }
            let mut tx = self.begin_write_tx()?;
            write_item_to_tx(&mut tx, &item)?;
            tx.commit().await?;

            self.hot_graph.insert_item(&item);
            let arc = Arc::new(item);
            let gen_id = self.hot_delta.insert(Arc::clone(&arc));
            self.fts.enqueue(gen_id, arc).await?;
            imported_mem += 1;
        }

        let mut imported_edges = 0_usize;
        for edge in edges {
            if !self.hot_graph.contains(edge.from) || !self.hot_graph.contains(edge.to) {
                continue;
            }
            let mut tx = self.begin_write_tx()?;
            write_edge_to_tx(&mut tx, &edge)?;
            tx.commit().await?;
            let _ = self.hot_graph.insert_edge(&edge);
            imported_edges += 1;
        }

        self.fts.flush().await?;
        Ok((imported_mem, imported_edges))
    }

    fn begin_write_tx(&self) -> Result<surrealkv::Transaction, StoreError> {
        let mut tx = self.tree.begin_with_mode(Mode::WriteOnly)?;
        tx.set_durability(self.config.durability);
        Ok(tx)
    }

    pub async fn close(&self) -> Result<(), StoreError> {
        self.fts.flush().await?;
        self.fts.shutdown().await;
        self.tree.close().await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_ulid_suffix_prefix(
        &self,
        tx: &surrealkv::Transaction,
        prefix: &[u8],
        min_len: usize,
        label: &'static str,
        target_total: usize,
        seen: &mut HashSet<MemoryId>,
        out: &mut Vec<MemoryId>,
    ) -> Result<(), StoreError> {
        if out.len() >= target_total {
            return Ok(());
        }
        let end = prefix_upper_bound(prefix);
        match end {
            Some(upper) => {
                let mut iter = tx.range(prefix, upper.as_slice())?;
                iter.seek_last()?;
                while iter.valid() && out.len() < target_total {
                    let id = decode_ulid_suffix(iter.key().user_key(), min_len, label)?;
                    if seen.insert(id) {
                        out.push(id);
                    }
                    iter.prev()?;
                }
            }
            None => {
                let mut iter = tx.scan(prefix.to_vec()..)?;
                iter.seek_last()?;
                while iter.valid() && out.len() < target_total {
                    let id = decode_ulid_suffix(iter.key().user_key(), min_len, label)?;
                    if seen.insert(id) {
                        out.push(id);
                    }
                    iter.prev()?;
                }
            }
        }
        Ok(())
    }
}

fn write_item_to_tx(tx: &mut surrealkv::Transaction, item: &MemoryItem) -> Result<(), StoreError> {
    let item_bytes = encode_item(item)?;
    tx.set(mem_key(item.id), item_bytes)?;
    tx.set(
        ns_key(&item.namespace, item.created_at_ms, item.id),
        &[item.kind.to_byte()],
    )?;
    tx.set(
        date_key(item.created_at_ms, item.id),
        &date_value(&item.namespace, item.kind),
    )?;
    for tag in &item.tags {
        tx.set(tag_key(tag, item.id), &[] as &[u8])?;
    }
    for target in &item.references {
        tx.set(ref_key(target, item.id), &[1_u8])?;
    }
    let mut dedup_val = [0_u8; 16];
    dedup_val[..8].copy_from_slice(&item.simhash.to_be_bytes());
    dedup_val[8..].copy_from_slice(&item.created_at_ms.to_be_bytes());
    tx.set(
        dedup_key(&item.namespace, item.content_hash, item.id),
        &dedup_val,
    )?;
    Ok(())
}

fn write_edge_to_tx(
    tx: &mut surrealkv::Transaction,
    edge: &EdgeAssertion,
) -> Result<(), StoreError> {
    let edge_bytes = encode_edge(edge)?;
    tx.set(edge_key(edge.id), edge_bytes)?;
    tx.set(
        edge_out_key(edge.from, edge.kind, edge.id),
        &edge.to.to_bytes(),
    )?;
    tx.set(
        edge_in_key(edge.to, edge.kind, edge.id),
        &edge.from.to_bytes(),
    )?;
    Ok(())
}
