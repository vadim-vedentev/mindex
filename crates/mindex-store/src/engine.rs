use crate::backend::{Durability, KvBackend, KvIterator, KvReadTx, KvWriteTx, SurrealKvBackend};
use crate::codec::{
    decode_edge, decode_item, decode_scope_rule, encode_edge, encode_item, encode_scope_rule,
};
use crate::error::StoreError;
use crate::fts::{CommitHook, FtsIndex};
use crate::hot_cache::{
    ActiveScopeLink, CompactNodeMeta, HotDeltaBuffer, HotGraphCache, NamespaceInfo, RefMatchMode,
};
use crate::keys::{
    META_SCHEMA_VERSION, META_TANTIVY_WATERMARK, PREFIX_EDGE, PREFIX_EDGE_IN, PREFIX_EDGE_OUT,
    PREFIX_FTS_PENDING, PREFIX_MEM, PREFIX_REF, PREFIX_SCOPE_RULE, SCHEMA_VERSION_V2, date_bounds,
    date_key, date_value, decode_ulid_suffix, edge_in_key, edge_key, edge_out_key, fts_pending_key,
    mem_key, ns_date_bounds, ns_key, prefix_upper_bound, ref_key, scope_rule_key, tag_key,
    tag_prefix,
};
use mindex_core::{
    CaptureMode, CompactEdge, CoreError, EdgeAssertion, EdgeKind, EffectiveState, MemoryCard,
    MemoryDraft, MemoryId, MemoryItem, MemoryKind, Namespace, RefTarget, ScopeFilter, ScopeRule,
    ScopeRuleAction, build_edge_assertion, build_scope_rule, compute_scope_free_content_hash,
    hamming_distance, scrub_edge, scrub_item, scrub_scope_rule, validate_and_build,
    validate_edge_record, validate_edge_structure, validate_item_record, validate_item_structure,
    validate_scope_rule_record, validate_scope_rule_structure,
};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Mutex;
use xxhash_rust::xxh3::xxh3_64;

const DEDUP_STRIPES: usize = 64;
const MAX_SUB_NS_KWAY: usize = 64;
const REBUILD_CHUNK_SIZE: usize = 1024;
const IMPORT_BATCH_SIZE: usize = 256;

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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub advisory_warnings: Vec<String>,
}

/// Summary metrics for `memory_maintain` diagnostics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreStats {
    pub data_dir: String,
    pub total_memories: usize,
    pub total_edges: usize,
    pub pending_fts_docs: usize,
    pub namespaces: usize,
    #[serde(default)]
    pub scope_rules: usize,
}

/// Single secret finding detected by [`MemoryStore::scrub`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScrubFinding {
    pub record_type: String,
    pub id: MemoryId,
    pub rules: Vec<String>,
}

/// Summary report returned by [`MemoryStore::scrub`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScrubReport {
    pub scanned_items: usize,
    pub scanned_edges: usize,
    #[serde(default)]
    pub scanned_scope_rules: usize,
    pub findings: Vec<ScrubFinding>,
}

struct ParsedJsonlSnapshot {
    memories: Vec<MemoryItem>,
    edges: Vec<EdgeAssertion>,
    scope_rules: Vec<ScopeRule>,
}

/// Export/import JSONL line record.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "record_type", rename_all = "snake_case")]
enum JsonlRecord {
    Memory(MemoryItem),
    Edge(EdgeAssertion),
    ScopeRule(ScopeRule),
}

/// Hybrid KV + `Tantivy` + lock-free RAM associative memory engine.
pub struct MemoryStore<B: KvBackend = SurrealKvBackend> {
    config: StoreConfig,
    backend: Arc<B>,
    fts: Arc<FtsIndex>,
    hot_graph: Arc<HotGraphCache>,
    hot_delta: Arc<HotDeltaBuffer>,
    dedup_stripes: Arc<[Mutex<()>; DEDUP_STRIPES]>,
}

impl MemoryStore<SurrealKvBackend> {
    /// Opens or initializes the default `SurrealKV`-backed hybrid storage engine.
    pub async fn open(config: StoreConfig) -> Result<Self, StoreError> {
        std::fs::create_dir_all(&config.data_dir)?;
        let kv_dir = config.data_dir.join("kv");
        let backend = SurrealKvBackend::open(&kv_dir).await?;
        Self::open_with_backend(config, backend).await
    }
}

impl<B: KvBackend> MemoryStore<B> {
    /// Opens or initializes the hybrid storage engine using a caller-supplied [`KvBackend`].
    pub async fn open_with_backend(config: StoreConfig, backend: B) -> Result<Self, StoreError> {
        std::fs::create_dir_all(&config.data_dir)?;
        let fts_dir = config.data_dir.join("fts");

        let backend = Arc::new(backend);
        let hot_graph = Arc::new(HotGraphCache::new());
        let hot_delta = Arc::new(HotDeltaBuffer::new());

        let backend_for_hook = Arc::clone(&backend);
        let commit_hook: CommitHook = Arc::new(move |committed_ids: Vec<MemoryId>| {
            let b = Arc::clone(&backend_for_hook);
            Box::pin(async move {
                if committed_ids.is_empty() {
                    return Ok(());
                }
                let mut tx = b.begin_write(Durability::Eventual)?;
                for id in committed_ids {
                    tx.delete(&fts_pending_key(id))?;
                }
                tx.commit().await
            })
        });

        let fts = Arc::new(FtsIndex::open(fts_dir, Arc::clone(&hot_delta), commit_hook).await?);

        let dedup_stripes = Arc::new(std::array::from_fn(|_| Mutex::new(())));

        let store = Self {
            config,
            backend,
            fts,
            hot_graph,
            hot_delta,
            dedup_stripes,
        };
        store.recover_and_hydrate().await?;
        Ok(store)
    }

    async fn recover_and_hydrate(&self) -> Result<(), StoreError> {
        let backend = Arc::clone(&self.backend);
        let hot_graph = Arc::clone(&self.hot_graph);
        let force_full_rebuild = self.fts.needs_rebuild();

        let (replay_items, needs_schema_stamp) = tokio::task::spawn_blocking(move || {
            let tx = backend.begin_read()?;
            let schema_ver = tx.get(META_SCHEMA_VERSION)?;
            let legacy_wm: Option<MemoryId> = if schema_ver.is_none() {
                tx.get(META_TANTIVY_WATERMARK)?
                    .and_then(|bytes| bytes.try_into().ok().map(MemoryId::from_bytes))
            } else {
                None
            };

            let mut replay_map: HashMap<MemoryId, Arc<MemoryItem>> = HashMap::new();
            {
                let mut iter = tx.range(&[PREFIX_MEM], &[PREFIX_MEM + 1])?;
                iter.seek_first()?;
                while iter.valid() {
                    let raw = iter.value_ref()?;
                    let item = decode_item(&raw)?;
                    hot_graph.insert_item(&item);
                    if !force_full_rebuild
                        && schema_ver.is_none()
                        && let Some(wm) = legacy_wm
                        && item.id > wm
                    {
                        replay_map.insert(item.id, Arc::new(item));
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
                    let _ = hot_graph.insert_edge(&edge);
                    iter.next()?;
                }
            }
            {
                let mut iter = tx.range(&[PREFIX_SCOPE_RULE], &[PREFIX_SCOPE_RULE + 1])?;
                iter.seek_first()?;
                while iter.valid() {
                    let raw = iter.value_ref()?;
                    let rule = decode_scope_rule(&raw)?;
                    let _ = hot_graph.insert_scope_rule(rule);
                    iter.next()?;
                }
            }

            if !force_full_rebuild {
                let mut iter = tx.range(&[PREFIX_FTS_PENDING], &[PREFIX_FTS_PENDING + 1])?;
                iter.seek_first()?;
                while iter.valid() {
                    let id = decode_ulid_suffix(iter.key(), 17, "fts_pending")?;
                    if !replay_map.contains_key(&id)
                        && let Some(raw) = tx.get(&mem_key(id))?
                    {
                        let item = decode_item(&raw)?;
                        replay_map.insert(id, Arc::new(item));
                    }
                    iter.next()?;
                }
            }

            let mut replay_items: Vec<Arc<MemoryItem>> = replay_map.into_values().collect();
            replay_items.sort_by_key(|item| item.id);
            Ok::<_, StoreError>((replay_items, schema_ver.is_none()))
        })
        .await??;

        if force_full_rebuild || (self.hot_graph.node_count() > 0 && self.fts.num_docs() == 0) {
            let _ = self.rebuild_fts().await?;
        } else if !replay_items.is_empty() {
            let epoch = self.fts.current_epoch();
            for item in replay_items {
                self.hot_delta.insert(Arc::clone(&item));
                self.fts.enqueue(item, true, epoch).await?;
            }
            self.fts.flush().await?;
        }

        if needs_schema_stamp {
            let mut tx = self.backend.begin_write(Durability::Eventual)?;
            tx.set(META_SCHEMA_VERSION, SCHEMA_VERSION_V2)?;
            tx.commit().await?;
        }
        Ok(())
    }

    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.config.data_dir
    }

    /// Returns the number of live committed documents currently indexed in Tantivy.
    #[must_use]
    pub fn fts_num_docs(&self) -> u64 {
        self.fts.num_docs()
    }

    async fn get_async(
        &self,
        id: MemoryId,
    ) -> Result<Option<(MemoryItem, EffectiveState)>, StoreError> {
        let backend = Arc::clone(&self.backend);
        let hot_graph = Arc::clone(&self.hot_graph);
        tokio::task::spawn_blocking(move || {
            let tx = backend.begin_read()?;
            let Some(raw) = tx.get(&mem_key(id))? else {
                return Ok(None);
            };
            let item = decode_item(&raw)?;
            let state = hot_graph.effective_state(id, None);
            Ok(Some((item, state)))
        })
        .await?
    }

    async fn get_many_async(
        &self,
        ids: Vec<MemoryId>,
    ) -> Result<Vec<(MemoryItem, EffectiveState)>, StoreError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let backend = Arc::clone(&self.backend);
        let hot_graph = Arc::clone(&self.hot_graph);
        tokio::task::spawn_blocking(move || {
            let tx = backend.begin_read()?;
            let mut out = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(raw) = tx.get(&mem_key(id))? {
                    let item = decode_item(&raw)?;
                    let state = hot_graph.effective_state(id, None);
                    out.push((item, state));
                }
            }
            Ok(out)
        })
        .await?
    }

    fn stripe_idx(ns: &Namespace) -> usize {
        (xxh3_64(ns.as_str().as_bytes()) as usize) % DEDUP_STRIPES
    }

    fn collect_advisory_warnings(
        &self,
        item: &MemoryItem,
        auto_mode: bool,
        intra_scope_free: Option<&HashMap<u64, Vec<(MemoryId, Namespace)>>>,
        excluded: Option<&HashSet<MemoryId>>,
    ) -> Vec<String> {
        let mut warnings = Vec::new();
        if !item.namespace.is_canonical_root() {
            warnings.push(format!(
                "non-canonical namespace root '{}' in '{}'; preferred roots: {}",
                item.namespace.root_segment(),
                item.namespace,
                Namespace::CANONICAL_ROOTS.join(", ")
            ));
        }
        if auto_mode {
            let scope_free_hash =
                compute_scope_free_content_hash(item.kind, &item.summary, &item.body);
            let ancestors = item.namespace.ancestors();
            let inherited: Vec<Namespace> = self
                .hot_graph
                .resolve_inherited_scopes(&item.namespace, None)
                .into_iter()
                .map(|(ns, _)| ns)
                .collect();

            let mut inherited_dup = None;
            if let Some(intra_map) = intra_scope_free
                && let Some(cands) = intra_map.get(&scope_free_hash)
            {
                for (cand_id, cand_ns) in cands.iter().rev() {
                    if excluded.is_some_and(|ex| ex.contains(cand_id)) || cand_ns == &item.namespace
                    {
                        continue;
                    }
                    let matches_anc = ancestors.iter().any(|a| cand_ns == a);
                    let matches_inh = inherited.iter().any(|inh| cand_ns.matches_prefix(inh));
                    if matches_anc || matches_inh {
                        inherited_dup = Some((*cand_id, cand_ns.clone()));
                        break;
                    }
                }
            }
            if inherited_dup.is_none() {
                inherited_dup = self.hot_graph.find_inherited_exact_duplicate(
                    &item.namespace,
                    scope_free_hash,
                    &ancestors,
                    &inherited,
                    excluded,
                );
            }
            if let Some((dup_id, dup_ns)) = inherited_dup {
                warnings.push(format!(
                    "identical active memory {dup_id} already exists in ancestor/inherited scope '{dup_ns}'"
                ));
            }
        }
        warnings
    }

    /// Stores a single memory item using non-blocking parallel writes (`Explicit`) or
    /// namespace-striped atomic deduplication (`Auto`).
    pub async fn remember(&self, draft: MemoryDraft) -> Result<RememberOutcome, StoreError> {
        let auto_mode = matches!(draft.source.mode, CaptureMode::Auto);
        let (item, edges) = validate_and_build(draft)?;

        let dedup_guard = if auto_mode {
            Some(
                self.dedup_stripes[Self::stripe_idx(&item.namespace)]
                    .lock()
                    .await,
            )
        } else {
            None
        };

        if auto_mode
            && let Some(existing_id) = self.hot_graph.find_auto_duplicate(
                &item.namespace,
                item.content_hash,
                item.simhash,
                self.config.auto_dedup_hamming,
            )
        {
            drop(dedup_guard);
            if let Some((existing_item, state)) = self.get_async(existing_id).await? {
                return Ok(RememberOutcome {
                    item: existing_item,
                    effective_state: state,
                    deduplicated_of: Some(existing_id),
                    edges_created: Vec::new(),
                    advisory_warnings: Vec::new(),
                });
            }
            return Err(StoreError::MemoryNotFound(existing_id));
        }

        for edge in &edges {
            if !self.hot_graph.contains(edge.to) {
                return Err(StoreError::MemoryNotFound(edge.to));
            }
        }

        let advisory_warnings = self.collect_advisory_warnings(&item, auto_mode, None, None);

        let enqueue_epoch = self.fts.current_epoch();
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
        drop(dedup_guard);

        let item_arc = Arc::new(item);
        self.hot_delta.insert(Arc::clone(&item_arc));
        self.fts
            .enqueue(Arc::clone(&item_arc), false, enqueue_epoch)
            .await?;

        let state = self.hot_graph.effective_state(item_arc.id, None);
        Ok(RememberOutcome {
            item: (*item_arc).clone(),
            effective_state: state,
            deduplicated_of: None,
            edges_created,
            advisory_warnings,
        })
    }

    /// Atomically validates and persists a batch of drafts inside a single KV transaction.
    pub async fn remember_batch(
        &self,
        drafts: Vec<MemoryDraft>,
    ) -> Result<Vec<RememberOutcome>, StoreError> {
        if drafts.is_empty() {
            return Ok(Vec::new());
        }

        struct BuiltDraft {
            auto_mode: bool,
            item: MemoryItem,
            edges: Vec<EdgeAssertion>,
        }

        let mut built = Vec::with_capacity(drafts.len());
        let mut needed_stripes: Vec<usize> = Vec::new();
        for draft in drafts {
            let auto_mode = matches!(draft.source.mode, CaptureMode::Auto);
            let (item, edges) = validate_and_build(draft)?;
            if auto_mode {
                needed_stripes.push(Self::stripe_idx(&item.namespace));
            }
            built.push(BuiltDraft {
                auto_mode,
                item,
                edges,
            });
        }

        needed_stripes.sort_unstable();
        needed_stripes.dedup();
        let mut guards = Vec::with_capacity(needed_stripes.len());
        for idx in needed_stripes {
            guards.push(self.dedup_stripes[idx].lock().await);
        }

        enum Slot {
            Persist {
                item: Arc<MemoryItem>,
                edges: Vec<EdgeAssertion>,
                advisory_warnings: Vec<String>,
            },
            Dedup {
                target_id: MemoryId,
            },
        }

        let mut slots = Vec::with_capacity(built.len());
        let mut accepted_ids = HashSet::new();
        let mut intra_items: HashMap<MemoryId, Arc<MemoryItem>> = HashMap::new();
        let mut intra_exact: HashMap<(u64, u64), MemoryId> = HashMap::new();
        let mut intra_scope_free: HashMap<u64, Vec<(MemoryId, Namespace)>> = HashMap::new();
        let mut intra_simhash: HashMap<Namespace, Vec<(MemoryId, u64)>> = HashMap::new();
        let mut intra_inactive: HashSet<MemoryId> = HashSet::new();
        let mut persist_count = 0_usize;

        for entry in built {
            if entry.auto_mode {
                let ns_hash = xxh3_64(entry.item.namespace.as_str().as_bytes());
                let mut dedup_hit = None;

                if let Some(&intra_id) = intra_exact.get(&(ns_hash, entry.item.content_hash))
                    && !intra_inactive.contains(&intra_id)
                {
                    dedup_hit = Some(intra_id);
                } else if self.config.auto_dedup_hamming > 0
                    && let Some(recent) = intra_simhash.get(&entry.item.namespace)
                {
                    for &(cand_id, cand_simhash) in recent.iter().rev() {
                        if !intra_inactive.contains(&cand_id)
                            && hamming_distance(entry.item.simhash, cand_simhash)
                                <= self.config.auto_dedup_hamming
                        {
                            dedup_hit = Some(cand_id);
                            break;
                        }
                    }
                }

                if dedup_hit.is_none() {
                    dedup_hit = self.hot_graph.find_auto_duplicate_excluding(
                        &entry.item.namespace,
                        entry.item.content_hash,
                        entry.item.simhash,
                        self.config.auto_dedup_hamming,
                        Some(&intra_inactive),
                    );
                }

                if let Some(target_id) = dedup_hit {
                    slots.push(Slot::Dedup { target_id });
                    continue;
                }
            }

            for edge in &entry.edges {
                if !self.hot_graph.contains(edge.to) && !accepted_ids.contains(&edge.to) {
                    return Err(StoreError::MemoryNotFound(edge.to));
                }
            }

            for edge in &entry.edges {
                if matches!(
                    edge.kind,
                    EdgeKind::Supersedes | EdgeKind::Retracts | EdgeKind::Resolves
                ) {
                    intra_inactive.insert(edge.to);
                }
            }

            let advisory_warnings = self.collect_advisory_warnings(
                &entry.item,
                entry.auto_mode,
                Some(&intra_scope_free),
                Some(&intra_inactive),
            );

            let id = entry.item.id;
            let ns_hash = xxh3_64(entry.item.namespace.as_str().as_bytes());
            let scope_free_hash = compute_scope_free_content_hash(
                entry.item.kind,
                &entry.item.summary,
                &entry.item.body,
            );
            let item_arc = Arc::new(entry.item);
            accepted_ids.insert(id);
            intra_exact.insert((ns_hash, item_arc.content_hash), id);
            intra_scope_free
                .entry(scope_free_hash)
                .or_default()
                .push((id, item_arc.namespace.clone()));
            intra_simhash
                .entry(item_arc.namespace.clone())
                .or_default()
                .push((id, item_arc.simhash));
            intra_items.insert(id, Arc::clone(&item_arc));
            persist_count += 1;
            slots.push(Slot::Persist {
                item: item_arc,
                edges: entry.edges,
                advisory_warnings,
            });
        }

        let mut persisted_arcs = Vec::with_capacity(persist_count);
        let enqueue_epoch = self.fts.current_epoch();
        if persist_count > 0 {
            let mut tx = self.begin_write_tx()?;
            for slot in &slots {
                if let Slot::Persist { item, edges, .. } = slot {
                    write_item_to_tx(&mut tx, item)?;
                    for edge in edges {
                        write_edge_to_tx(&mut tx, edge)?;
                    }
                }
            }
            tx.commit().await?;

            for slot in &slots {
                if let Slot::Persist { item, .. } = slot {
                    self.hot_graph.insert_item(item);
                    persisted_arcs.push(Arc::clone(item));
                }
            }
            for slot in &slots {
                if let Slot::Persist { edges, .. } = slot {
                    for edge in edges {
                        let _ = self.hot_graph.insert_edge(edge);
                    }
                }
            }
        }
        drop(guards);

        for item_arc in persisted_arcs {
            self.hot_delta.insert(Arc::clone(&item_arc));
            self.fts.enqueue(item_arc, false, enqueue_epoch).await?;
        }

        // Batch-fetch any external dedup targets on a blocking worker (outside stripe locks).
        let mut ext_dedup_ids = Vec::new();
        let mut ext_seen = HashSet::new();
        for slot in &slots {
            if let Slot::Dedup { target_id } = slot
                && !intra_items.contains_key(target_id)
                && ext_seen.insert(*target_id)
            {
                ext_dedup_ids.push(*target_id);
            }
        }
        let ext_map: HashMap<MemoryId, (MemoryItem, EffectiveState)> = self
            .get_many_async(ext_dedup_ids)
            .await?
            .into_iter()
            .map(|(it, st)| (it.id, (it, st)))
            .collect();

        let mut outcomes = Vec::with_capacity(slots.len());
        for slot in slots {
            match slot {
                Slot::Persist {
                    item,
                    edges,
                    advisory_warnings,
                } => {
                    let state = self.hot_graph.effective_state(item.id, None);
                    let edges_created = edges.into_iter().map(|e| e.id).collect();
                    outcomes.push(RememberOutcome {
                        item: (*item).clone(),
                        effective_state: state,
                        deduplicated_of: None,
                        edges_created,
                        advisory_warnings,
                    });
                }
                Slot::Dedup { target_id } => {
                    let (item, state) = if let Some(item) = intra_items.get(&target_id) {
                        (
                            (**item).clone(),
                            self.hot_graph.effective_state(target_id, None),
                        )
                    } else if let Some(found) = ext_map.get(&target_id) {
                        found.clone()
                    } else {
                        return Err(StoreError::MemoryNotFound(target_id));
                    };
                    outcomes.push(RememberOutcome {
                        item,
                        effective_state: state,
                        deduplicated_of: Some(target_id),
                        edges_created: Vec::new(),
                        advisory_warnings: Vec::new(),
                    });
                }
            }
        }
        Ok(outcomes)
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

    /// Appends an immutable `0x0B` scope-inheritance assertion (`Inherit` or `Uninherit`).
    pub async fn set_scope_rule(
        &self,
        child: Namespace,
        parent: Namespace,
        action: ScopeRuleAction,
        session_id: Option<String>,
        rationale: Option<String>,
    ) -> Result<ScopeRule, StoreError> {
        let rule = build_scope_rule(child, parent, action, session_id, rationale)?;
        if rule.action == ScopeRuleAction::Inherit
            && self
                .hot_graph
                .would_create_scope_cycle(&rule.child, &rule.parent)
        {
            return Err(StoreError::Core(CoreError::InvalidScopeRule(format!(
                "adding '{} -> {}' would create an inheritance cycle",
                rule.child, rule.parent
            ))));
        }

        let mut tx = self.begin_write_tx()?;
        write_scope_rule_to_tx(&mut tx, &rule)?;
        tx.commit().await?;

        let _ = self.hot_graph.insert_scope_rule(rule.clone());
        Ok(rule)
    }

    /// Lists active folded scope-inheritance links optionally filtered by `child` prefix at `as_of_ms`.
    #[must_use]
    pub fn active_scope_links(
        &self,
        prefix: Option<&Namespace>,
        as_of_ms: Option<u64>,
    ) -> Vec<ActiveScopeLink> {
        self.hot_graph.active_scope_links(prefix, as_of_ms)
    }

    /// Lists full append-only `ScopeRule` assertion history optionally filtered by `child` prefix.
    #[must_use]
    pub fn scope_rules_history(&self, prefix: Option<&Namespace>) -> Vec<ScopeRule> {
        self.hot_graph.scope_rules_history(prefix)
    }

    /// Resolves effective persisted inherited scopes reachable from `root` at `as_of_ms`.
    #[must_use]
    pub fn resolve_inherited_scopes(
        &self,
        root: &Namespace,
        as_of_ms: Option<u64>,
    ) -> Vec<(Namespace, u8)> {
        self.hot_graph.resolve_inherited_scopes(root, as_of_ms)
    }

    /// Collects live incoming `EdgeKind::Scopes` applicability qualifiers for `id` at `as_of_ms`.
    #[must_use]
    pub fn scope_qualifiers(&self, id: MemoryId, as_of_ms: Option<u64>) -> Vec<String> {
        self.hot_graph.scope_qualifiers(id, as_of_ms)
    }

    /// Lock-free MVCC point read by `MemoryId`.
    pub fn get(&self, id: MemoryId) -> Result<Option<(MemoryItem, EffectiveState)>, StoreError> {
        let tx = self.backend.begin_read()?;
        let Some(raw) = tx.get(&mem_key(id))? else {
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
        let tx = self.backend.begin_read()?;
        let mut out = Vec::with_capacity(ids.len());
        for &id in ids {
            if let Some(raw) = tx.get(&mem_key(id))? {
                let item = decode_item(&raw)?;
                let state = self.hot_graph.effective_state(id, None);
                out.push((item, state));
            }
        }
        Ok(out)
    }

    /// Builds compact [`MemoryCard`] projections directly from RAM without reading disk/VLog.
    #[must_use]
    pub fn card(&self, id: MemoryId, as_of_ms: Option<u64>) -> Option<MemoryCard> {
        self.hot_graph.card(id, as_of_ms)
    }

    /// Batch-constructs compact [`MemoryCard`] projections directly from RAM.
    #[must_use]
    pub fn cards_many(&self, ids: &[MemoryId], as_of_ms: Option<u64>) -> Vec<MemoryCard> {
        ids.iter()
            .filter_map(|&id| self.hot_graph.card(id, as_of_ms))
            .collect()
    }

    /// Reads full `EdgeAssertion` records (including rationales & sessions) touching `id`.
    pub fn get_edge_details(&self, id: MemoryId) -> Result<Vec<EdgeAssertion>, StoreError> {
        let mut map = self.get_edge_details_many(&[id])?;
        Ok(map.remove(&id).unwrap_or_default())
    }

    /// Reads full `EdgeAssertion` records for multiple items within a single MVCC snapshot.
    pub fn get_edge_details_many(
        &self,
        ids: &[MemoryId],
    ) -> Result<HashMap<MemoryId, Vec<EdgeAssertion>>, StoreError> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let tx = self.backend.begin_read()?;
        let mut edge_cache: HashMap<MemoryId, EdgeAssertion> = HashMap::new();
        let mut out = HashMap::with_capacity(ids.len());

        for &id in ids {
            let mut edge_ids = HashSet::new();
            for prefix_byte in [PREFIX_EDGE_OUT, PREFIX_EDGE_IN] {
                let mut prefix = Vec::with_capacity(17);
                prefix.push(prefix_byte);
                prefix.extend_from_slice(&id.to_bytes());
                let end = prefix_upper_bound(&prefix).unwrap_or_else(|| vec![prefix_byte + 1]);
                let mut iter = tx.range(&prefix, &end)?;
                iter.seek_first()?;
                while iter.valid() {
                    let eid = decode_ulid_suffix(iter.key(), 34, "edge_adj")?;
                    edge_ids.insert(eid);
                    iter.next()?;
                }
            }

            let mut details = Vec::with_capacity(edge_ids.len());
            for eid in edge_ids {
                if let Some(cached) = edge_cache.get(&eid) {
                    details.push(cached.clone());
                } else if let Some(raw) = tx.get(&edge_key(eid))? {
                    let edge = decode_edge(&raw)?;
                    edge_cache.insert(eid, edge.clone());
                    details.push(edge);
                }
            }
            details.sort_by_key(|e| (e.created_at_ms, e.id));
            out.insert(id, details);
        }
        Ok(out)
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
    pub fn edges_out(&self, id: MemoryId) -> Vec<CompactEdge> {
        self.hot_graph.edges_out(id)
    }

    #[must_use]
    pub fn edges_in(&self, id: MemoryId) -> Vec<CompactEdge> {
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

    #[must_use]
    pub fn shared_reference_peers_scoped(
        &self,
        id: MemoryId,
        cap_per_ref: usize,
        scope: Option<&ScopeFilter>,
    ) -> Vec<(MemoryId, RefTarget)> {
        self.hot_graph
            .shared_reference_peers_scoped(id, cap_per_ref, scope)
    }

    /// Scans reference index entries newest-first using substring containment semantics.
    pub fn scan_by_reference(
        &self,
        ref_kind: Option<u8>,
        value_query: &str,
        limit: usize,
    ) -> Result<Vec<MemoryId>, StoreError> {
        self.scan_by_reference_with_mode(ref_kind, value_query, RefMatchMode::Contains, limit)
    }

    /// Scans reference index entries newest-first using RAM `BTreeMap` lookup (`Exact`/`Prefix`/`Contains`)
    /// plus targeted KV prefix scans whenever a hot ref bucket was truncated past 128 peers.
    pub fn scan_by_reference_with_mode(
        &self,
        ref_kind: Option<u8>,
        value_query: &str,
        mode: RefMatchMode,
        limit: usize,
    ) -> Result<Vec<MemoryId>, StoreError> {
        self.scan_by_reference_scoped(ref_kind, value_query, mode, limit, None)
    }

    /// Scans reference index entries newest-first while applying an optional [`ScopeFilter`]
    /// BEFORE truncating to `limit`, preventing cross-namespace cap starvation on shared keys
    /// such as `branch:main` or `Cargo.toml`.
    pub fn scan_by_reference_scoped(
        &self,
        ref_kind: Option<u8>,
        value_query: &str,
        mode: RefMatchMode,
        limit: usize,
        scope: Option<&ScopeFilter>,
    ) -> Result<Vec<MemoryId>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let active_scope = scope.filter(|s| !s.is_unscoped());
        let needle = value_query.trim().to_ascii_lowercase();
        let ram_cap = if active_scope.is_some() {
            usize::MAX
        } else {
            limit
        };
        let matched = self
            .hot_graph
            .matching_ref_keys_with_mode(ref_kind, &needle, mode, ram_cap);
        if matched.is_empty() {
            return Ok(Vec::new());
        }

        let in_scope = |id: MemoryId| -> bool {
            active_scope.is_none_or(|s| {
                self.hot_graph
                    .node_meta(id)
                    .is_some_and(|m| s.matches(&m.namespace))
            })
        };

        let mut seen = HashSet::new();
        let mut ids = Vec::new();
        let mut truncated_keys = Vec::new();

        for (kind, canon, ram_peers, needs_disk) in matched {
            if needs_disk {
                truncated_keys.push((kind, canon, ram_peers.first().copied()));
            } else {
                for id in ram_peers {
                    if in_scope(id) && seen.insert(id) {
                        ids.push(id);
                    }
                }
            }
        }

        if !truncated_keys.is_empty() {
            truncated_keys.sort_by_key(|a| std::cmp::Reverse(a.2));
            let tx = self.backend.begin_read()?;
            for (kind, canon, _) in truncated_keys {
                let mut prefix = Vec::with_capacity(2 + canon.len() + 1);
                prefix.push(PREFIX_REF);
                prefix.push(kind);
                prefix.extend_from_slice(canon.as_bytes());
                prefix.push(0x00);
                let mut bucket_ids = Vec::new();
                collect_ulid_suffix_prefix_filtered(
                    &tx,
                    &prefix,
                    19,
                    "ref",
                    limit,
                    &mut seen,
                    &mut bucket_ids,
                    &in_scope,
                )?;
                ids.extend(bucket_ids);

                // Backward-compatible fallback for pre-upgrade GitObject disk keys written
                // without `@repo` suffix when a repo-qualified bucket overflows 128 RAM peers.
                if kind == RefTarget::KIND_GIT_OBJECT
                    && let Some((legacy_base, _)) = canon.split_once('@')
                {
                    let mut legacy_prefix = Vec::with_capacity(2 + legacy_base.len() + 1);
                    legacy_prefix.push(PREFIX_REF);
                    legacy_prefix.push(kind);
                    legacy_prefix.extend_from_slice(legacy_base.as_bytes());
                    legacy_prefix.push(0x00);
                    let mut legacy_ids = Vec::new();
                    let matches_canon = |id: MemoryId| -> bool {
                        in_scope(id)
                            && self.hot_graph.node_meta(id).is_some_and(|m| {
                                m.references
                                    .iter()
                                    .any(|r| r.canonical_index_key() == (kind, canon.clone()))
                            })
                    };
                    collect_ulid_suffix_prefix_filtered(
                        &tx,
                        &legacy_prefix,
                        19,
                        "ref",
                        limit,
                        &mut seen,
                        &mut legacy_ids,
                        &matches_canon,
                    )?;
                    ids.extend(legacy_ids);
                }
            }
        }

        ids.sort_by(|a, b| b.cmp(a));
        ids.truncate(limit);
        Ok(ids)
    }

    /// Scans memories anchored to a git branch (`branch:{name}` or repo-qualified `branch:{name}@*`),
    /// preventing substring collisions (`main` vs `maintenance`) and filtering by `scope` before truncation.
    pub fn scan_git_branch_scoped(
        &self,
        branch: &str,
        limit: usize,
        scope: Option<&ScopeFilter>,
    ) -> Result<Vec<MemoryId>, StoreError> {
        let norm = branch.trim().to_ascii_lowercase();
        if limit == 0 || norm.is_empty() {
            return Ok(Vec::new());
        }
        let exact_key = format!("branch:{norm}");
        let repo_prefix = format!("branch:{norm}@");

        let mut seen = HashSet::new();
        let mut ids = Vec::new();
        for id in self.scan_by_reference_scoped(
            Some(RefTarget::KIND_GIT_OBJECT),
            &exact_key,
            RefMatchMode::Exact,
            limit,
            scope,
        )? {
            if seen.insert(id) {
                ids.push(id);
            }
        }
        for id in self.scan_by_reference_scoped(
            Some(RefTarget::KIND_GIT_OBJECT),
            &repo_prefix,
            RefMatchMode::Prefix,
            limit,
            scope,
        )? {
            if seen.insert(id) {
                ids.push(id);
            }
        }
        ids.sort_by(|a, b| b.cmp(a));
        ids.truncate(limit);
        Ok(ids)
    }

    /// Scans `0x06ns:` newest-first across all namespaces matched by a layered [`ScopeFilter`]
    /// using bounded k-way merge (or `0x07date:` fallback above `MAX_SUB_NS_KWAY`).
    pub fn scan_by_scope(
        &self,
        scope: &ScopeFilter,
        date_from: Option<u64>,
        date_to: Option<u64>,
        limit: usize,
    ) -> Result<Vec<MemoryId>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        if date_from.is_some()
            && date_to.is_some()
            && date_from.unwrap_or(0) > date_to.unwrap_or(u64::MAX)
        {
            return Ok(Vec::new());
        }
        if scope.is_unscoped() {
            return self.scan_by_date(date_from, date_to, limit);
        }

        let matching = self.hot_graph.matching_namespaces_for_scope(scope);
        if matching.is_empty() {
            return Ok(Vec::new());
        }
        self.scan_namespace_set(&matching, Some(scope), date_from, date_to, limit)
    }

    /// Scans `0x06ns:` newest-first using bounded k-way merge across sub-namespaces (or `0x07date:` fallback).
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
        if date_from.is_some()
            && date_to.is_some()
            && date_from.unwrap_or(0) > date_to.unwrap_or(u64::MAX)
        {
            return Ok(Vec::new());
        }

        if !include_children {
            let tx = self.backend.begin_read()?;
            let (start, end) = ns_date_bounds(ns, date_from, date_to);
            let mut iter = tx.range(&start, &end)?;
            iter.seek_last()?;
            let mut results = Vec::with_capacity(limit);
            while iter.valid() && results.len() < limit {
                results.push(decode_ulid_suffix(iter.key(), 26, "ns")?);
                iter.prev()?;
            }
            return Ok(results);
        }

        let scope = ScopeFilter::single(ns.clone(), true, false);
        self.scan_by_scope(&scope, date_from, date_to, limit)
    }

    fn scan_namespace_set(
        &self,
        matching: &[Namespace],
        scope: Option<&ScopeFilter>,
        date_from: Option<u64>,
        date_to: Option<u64>,
        limit: usize,
    ) -> Result<Vec<MemoryId>, StoreError> {
        let tx = self.backend.begin_read()?;

        if matching.len() > MAX_SUB_NS_KWAY {
            let ns_hashes: HashSet<u64> = matching
                .iter()
                .map(|sub| xxh3_64(sub.as_str().as_bytes()))
                .collect();
            let ns_set: HashSet<&Namespace> = matching.iter().collect();
            let (start, end) = date_bounds(date_from, date_to);
            let mut iter = tx.range(&start, &end)?;
            iter.seek_last()?;
            let mut out = Vec::with_capacity(limit);
            while iter.valid() && out.len() < limit {
                let raw_val = iter.value_ref()?;
                if raw_val.len() >= 8 {
                    let h_bytes: [u8; 8] = raw_val[..8]
                        .try_into()
                        .map_err(|_| StoreError::CorruptKey("date_ns_hash"))?;
                    let h = u64::from_be_bytes(h_bytes);
                    if ns_hashes.contains(&h) {
                        let id = decode_ulid_suffix(iter.key(), 25, "date")?;
                        if self.hot_graph.node_meta(id).is_some_and(|m| {
                            scope.map_or_else(
                                || ns_set.contains(&m.namespace),
                                |s| s.matches(&m.namespace),
                            )
                        }) {
                            out.push(id);
                        }
                    }
                }
                iter.prev()?;
            }
            return Ok(out);
        }

        #[derive(Eq, PartialEq)]
        struct CursorHead {
            ts_ms: u64,
            id: MemoryId,
            cursor_idx: usize,
        }

        impl Ord for CursorHead {
            fn cmp(&self, other: &Self) -> Ordering {
                self.ts_ms
                    .cmp(&other.ts_ms)
                    .then_with(|| self.id.cmp(&other.id))
            }
        }

        impl PartialOrd for CursorHead {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        let mut cursors: Vec<Box<dyn KvIterator + '_>> = Vec::with_capacity(matching.len());
        let mut heap = BinaryHeap::with_capacity(matching.len());

        for sub_ns in matching {
            let (start, end) = ns_date_bounds(sub_ns, date_from, date_to);
            let mut iter = tx.range(&start, &end)?;
            iter.seek_last()?;
            if iter.valid()
                && let Some((ts_ms, id)) = decode_ns_key_ts_id(iter.key())?
            {
                let cursor_idx = cursors.len();
                cursors.push(iter);
                heap.push(CursorHead {
                    ts_ms,
                    id,
                    cursor_idx,
                });
            }
        }

        let mut results = Vec::with_capacity(limit);
        let mut seen = HashSet::with_capacity(limit);
        while let Some(head) = heap.pop() {
            if seen.insert(head.id) {
                results.push(head.id);
                if results.len() >= limit {
                    break;
                }
            }
            let iter = &mut cursors[head.cursor_idx];
            iter.prev()?;
            if iter.valid()
                && let Some((ts_ms, id)) = decode_ns_key_ts_id(iter.key())?
            {
                heap.push(CursorHead {
                    ts_ms,
                    id,
                    cursor_idx: head.cursor_idx,
                });
            }
        }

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
        if date_from.is_some()
            && date_to.is_some()
            && date_from.unwrap_or(0) > date_to.unwrap_or(u64::MAX)
        {
            return Ok(Vec::new());
        }
        let tx = self.backend.begin_read()?;
        let (start, end) = date_bounds(date_from, date_to);
        let mut iter = tx.range(&start, &end)?;
        iter.seek_last()?;
        let mut ids = Vec::new();
        while iter.valid() && ids.len() < limit {
            let id = decode_ulid_suffix(iter.key(), 25, "date")?;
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
        let tx = self.backend.begin_read()?;
        let mut ids = Vec::new();
        let mut seen = HashSet::new();
        collect_ulid_suffix_prefix(&tx, &prefix, 18, "tag", limit, &mut seen, &mut ids)?;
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
        tags: Option<&[String]>,
        date_from: Option<u64>,
        date_to: Option<u64>,
        limit: usize,
    ) -> Result<Vec<(MemoryId, f32)>, StoreError> {
        let scope = match namespace {
            Some(ns) => ScopeFilter::single(ns.clone(), include_sub_ns, false),
            None => ScopeFilter::unscoped(),
        };
        self.search_lexical_scoped(query, &scope, kinds, tags, date_from, date_to, limit)
    }

    /// Searches committed Tantivy segments PLUS `HotDeltaBuffer` filtered by a layered [`ScopeFilter`].
    #[allow(clippy::too_many_arguments)]
    pub fn search_lexical_scoped(
        &self,
        query: &str,
        scope: &ScopeFilter,
        kinds: Option<&[MemoryKind]>,
        tags: Option<&[String]>,
        date_from: Option<u64>,
        date_to: Option<u64>,
        limit: usize,
    ) -> Result<Vec<(MemoryId, f32)>, StoreError> {
        let mut merged: HashMap<MemoryId, f32> = HashMap::new();
        for (id, score) in self
            .fts
            .search_scoped(query, scope, kinds, tags, date_from, date_to, limit)?
        {
            merged
                .entry(id)
                .and_modify(|s| *s = s.max(score))
                .or_insert(score);
        }
        for (id, score) in self
            .hot_delta
            .search_scoped(query, scope, kinds, tags, date_from, date_to)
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
    pub fn namespace_stats_with_rollups(
        &self,
        prefix: Option<&Namespace>,
    ) -> (Vec<NamespaceInfo>, Vec<NamespaceInfo>) {
        self.hot_graph.namespace_stats_with_rollups(prefix)
    }

    #[must_use]
    pub fn stats(&self) -> StoreStats {
        StoreStats {
            data_dir: self.config.data_dir.display().to_string(),
            total_memories: self.hot_graph.node_count(),
            total_edges: self.hot_graph.edge_count(),
            pending_fts_docs: self.hot_delta.pending_len(),
            namespaces: self.hot_graph.namespace_stats(None).len(),
            scope_rules: self.hot_graph.active_scope_links(None, None).len(),
        }
    }

    /// Scans all persisted memories, edges, and scope rules on a single snapshot to report leaked secrets,
    /// structural payload violations, self-relations, and dangling edge endpoints.
    pub fn scrub(&self) -> Result<ScrubReport, StoreError> {
        self.scrub_scoped(None)
    }

    /// Runs [`Self::scrub`] optionally restricted to records matching `namespace` prefix.
    /// When scoped, the full memory ID set is still collected first so valid cross-namespace edges
    /// are not falsely flagged as dangling.
    pub fn scrub_scoped(&self, namespace: Option<&Namespace>) -> Result<ScrubReport, StoreError> {
        let tx = self.backend.begin_read()?;
        let mut report = ScrubReport::default();
        let mut seen_items = HashSet::new();
        let mut scoped_items = HashSet::new();

        {
            let mut iter = tx.range(&[PREFIX_MEM], &[PREFIX_MEM + 1])?;
            iter.seek_first()?;
            while iter.valid() {
                let raw = iter.value_ref()?;
                let item = decode_item(&raw)?;
                seen_items.insert(item.id);
                let in_scope = namespace.is_none_or(|p| item.namespace.matches_prefix(p));
                if in_scope {
                    scoped_items.insert(item.id);
                    report.scanned_items += 1;
                    let mut rules: Vec<String> =
                        scrub_item(&item).into_iter().map(str::to_owned).collect();
                    if let Err(err) = validate_item_structure(&item) {
                        rules.push(format!("invalid_payload:{err}"));
                    }
                    if !rules.is_empty() {
                        report.findings.push(ScrubFinding {
                            record_type: "memory".to_owned(),
                            id: item.id,
                            rules,
                        });
                    }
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
                let in_scope = namespace.is_none()
                    || scoped_items.contains(&edge.from)
                    || scoped_items.contains(&edge.to);
                if in_scope {
                    report.scanned_edges += 1;
                    let mut rules: Vec<String> =
                        scrub_edge(&edge).into_iter().map(str::to_owned).collect();
                    if edge.from == edge.to {
                        rules.push("self_relation".to_owned());
                    }
                    if let Err(err) = validate_edge_structure(&edge)
                        && !matches!(err, CoreError::SelfRelation(_))
                    {
                        rules.push(format!("invalid_payload:{err}"));
                    }
                    if !seen_items.contains(&edge.from) {
                        rules.push("dangling_from".to_owned());
                    }
                    if !seen_items.contains(&edge.to) {
                        rules.push("dangling_to".to_owned());
                    }
                    if !rules.is_empty() {
                        report.findings.push(ScrubFinding {
                            record_type: "edge".to_owned(),
                            id: edge.id,
                            rules,
                        });
                    }
                }
                iter.next()?;
            }
        }
        {
            let mut iter = tx.range(&[PREFIX_SCOPE_RULE], &[PREFIX_SCOPE_RULE + 1])?;
            iter.seek_first()?;
            while iter.valid() {
                let raw = iter.value_ref()?;
                let rule = decode_scope_rule(&raw)?;
                if namespace.is_none_or(|p| rule.child.matches_prefix(p)) {
                    report.scanned_scope_rules += 1;
                    let mut rules: Vec<String> = scrub_scope_rule(&rule)
                        .into_iter()
                        .map(str::to_owned)
                        .collect();
                    if let Err(err) = validate_scope_rule_structure(&rule) {
                        rules.push(format!("invalid_payload:{err}"));
                    }
                    if !rules.is_empty() {
                        report.findings.push(ScrubFinding {
                            record_type: "scope_rule".to_owned(),
                            id: rule.id,
                            rules,
                        });
                    }
                }
                iter.next()?;
            }
        }

        Ok(report)
    }

    pub async fn flush(&self) -> Result<(), StoreError> {
        self.fts.flush().await?;
        let backend = Arc::clone(&self.backend);
        tokio::task::spawn_blocking(move || backend.flush_wal(true)).await??;
        Ok(())
    }

    /// Rebuilds the entire Tantivy full-text index cleanly by streaming KV snapshot chunks.
    pub async fn rebuild_fts(&self) -> Result<usize, StoreError> {
        let (chunk_tx, epoch_tx, done_rx) = self.fts.start_rebuild_async().await?;
        let backend = Arc::clone(&self.backend);
        let fts = Arc::clone(&self.fts);

        let stream_res = tokio::task::spawn_blocking(move || -> Result<(), StoreError> {
            let tx = backend.begin_read()?;
            // Bump epoch immediately AFTER pinning the MVCC snapshot so any concurrent live write
            // that committed into this snapshot carries `epoch < new_epoch` and runs idempotently.
            let new_epoch = fts.bump_epoch();
            let _ = epoch_tx.send(new_epoch);

            let mut iter = tx.range(&[PREFIX_MEM], &[PREFIX_MEM + 1])?;
            iter.seek_first()?;
            let mut chunk = Vec::with_capacity(REBUILD_CHUNK_SIZE);
            while iter.valid() {
                let raw = iter.value_ref()?;
                let item = decode_item(&raw)?;
                chunk.push(Arc::new(item));
                if chunk.len() >= REBUILD_CHUNK_SIZE {
                    let full =
                        std::mem::replace(&mut chunk, Vec::with_capacity(REBUILD_CHUNK_SIZE));
                    if chunk_tx.blocking_send(full).is_err() {
                        return Err(StoreError::IndexerClosed);
                    }
                }
                iter.next()?;
            }
            if !chunk.is_empty() && chunk_tx.blocking_send(chunk).is_err() {
                return Err(StoreError::IndexerClosed);
            }
            Ok(())
        })
        .await;

        match stream_res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(e),
            Err(join_err) => return Err(StoreError::TaskJoin(join_err)),
        }

        done_rx.await.map_err(|_| StoreError::IndexerClosed)?
    }

    pub fn export_jsonl(&self, path: &Path) -> Result<usize, StoreError> {
        self.export_jsonl_scoped(path, None)
    }

    /// Exports immutable memories, edges, and scope rules to JSONL, optionally restricted
    /// to records matching `namespace` prefix (edges are exported only when both endpoints are exported).
    pub fn export_jsonl_scoped(
        &self,
        path: &Path,
        namespace: Option<&Namespace>,
    ) -> Result<usize, StoreError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = File::create(path)?;
        let mut writer = BufWriter::new(file);
        let tx = self.backend.begin_read()?;
        let mut count = 0_usize;
        let mut exported_ids: Option<HashSet<MemoryId>> = namespace.map(|_| HashSet::new());

        let mut mem_iter = tx.range(&[PREFIX_MEM], &[PREFIX_MEM + 1])?;
        mem_iter.seek_first()?;
        while mem_iter.valid() {
            let item = decode_item(&mem_iter.value_ref()?)?;
            if namespace.is_none_or(|p| item.namespace.matches_prefix(p)) {
                if let Some(ref mut set) = exported_ids {
                    set.insert(item.id);
                }
                serde_json::to_writer(&mut writer, &JsonlRecord::Memory(item))?;
                writer.write_all(b"\n")?;
                count += 1;
            }
            mem_iter.next()?;
        }

        let mut edge_iter = tx.range(&[PREFIX_EDGE], &[PREFIX_EDGE + 1])?;
        edge_iter.seek_first()?;
        while edge_iter.valid() {
            let edge = decode_edge(&edge_iter.value_ref()?)?;
            let include_edge = exported_ids
                .as_ref()
                .is_none_or(|set| set.contains(&edge.from) && set.contains(&edge.to));
            if include_edge {
                serde_json::to_writer(&mut writer, &JsonlRecord::Edge(edge))?;
                writer.write_all(b"\n")?;
                count += 1;
            }
            edge_iter.next()?;
        }

        let mut scope_iter = tx.range(&[PREFIX_SCOPE_RULE], &[PREFIX_SCOPE_RULE + 1])?;
        scope_iter.seek_first()?;
        while scope_iter.valid() {
            let rule = decode_scope_rule(&scope_iter.value_ref()?)?;
            if namespace.is_none_or(|p| rule.child.matches_prefix(p)) {
                serde_json::to_writer(&mut writer, &JsonlRecord::ScopeRule(rule))?;
                writer.write_all(b"\n")?;
                count += 1;
            }
            scope_iter.next()?;
        }

        writer.flush()?;
        Ok(count)
    }

    /// Parses and validates a JSONL snapshot in a single pass, deduplicating intra-file IDs
    /// before committing validated batched transactions into KV & FTS.
    pub async fn import_jsonl(&self, path: &Path) -> Result<(usize, usize), StoreError> {
        let import_path = path.to_path_buf();
        let ParsedJsonlSnapshot {
            memories: parsed_memories,
            edges: parsed_edges,
            scope_rules: parsed_scope_rules,
        } = tokio::task::spawn_blocking(move || parse_and_validate_jsonl(&import_path)).await??;

        let mut imported_mem = 0_usize;
        let mut mem_batch = Vec::with_capacity(IMPORT_BATCH_SIZE);
        for item in parsed_memories {
            if self.hot_graph.contains(item.id) {
                continue;
            }
            mem_batch.push(item);
            if mem_batch.len() >= IMPORT_BATCH_SIZE {
                let batch =
                    std::mem::replace(&mut mem_batch, Vec::with_capacity(IMPORT_BATCH_SIZE));
                imported_mem += self.commit_import_items(batch).await?;
            }
        }
        if !mem_batch.is_empty() {
            imported_mem += self.commit_import_items(mem_batch).await?;
        }

        let mut imported_edges = 0_usize;
        let mut skipped_dangling = 0_usize;
        let mut edge_batch = Vec::with_capacity(IMPORT_BATCH_SIZE);
        for edge in parsed_edges {
            if self.hot_graph.contains_edge(edge.from, edge.id) {
                continue;
            }
            if !self.hot_graph.contains(edge.from) || !self.hot_graph.contains(edge.to) {
                skipped_dangling += 1;
                continue;
            }
            edge_batch.push(edge);
            if edge_batch.len() >= IMPORT_BATCH_SIZE {
                let batch =
                    std::mem::replace(&mut edge_batch, Vec::with_capacity(IMPORT_BATCH_SIZE));
                imported_edges += self.commit_import_edges(batch).await?;
            }
        }
        if !edge_batch.is_empty() {
            imported_edges += self.commit_import_edges(edge_batch).await?;
        }
        if skipped_dangling > 0 {
            tracing::warn!(
                skipped_dangling,
                "import_jsonl skipped edges with missing endpoints"
            );
        }

        let mut rule_batch = Vec::new();
        for rule in parsed_scope_rules {
            if self.hot_graph.contains_scope_rule(rule.id) {
                continue;
            }
            rule_batch.push(rule);
            if rule_batch.len() >= IMPORT_BATCH_SIZE {
                let batch = std::mem::take(&mut rule_batch);
                self.commit_import_scope_rules(batch).await?;
            }
        }
        if !rule_batch.is_empty() {
            self.commit_import_scope_rules(rule_batch).await?;
        }

        self.fts.flush().await?;
        Ok((imported_mem, imported_edges))
    }

    async fn commit_import_scope_rules(&self, batch: Vec<ScopeRule>) -> Result<(), StoreError> {
        let mut tx = self.begin_write_tx()?;
        for rule in &batch {
            write_scope_rule_to_tx(&mut tx, rule)?;
        }
        tx.commit().await?;
        for rule in batch {
            let _ = self.hot_graph.insert_scope_rule(rule);
        }
        Ok(())
    }

    async fn commit_import_items(&self, batch: Vec<MemoryItem>) -> Result<usize, StoreError> {
        let enqueue_epoch = self.fts.current_epoch();
        let mut tx = self.begin_write_tx()?;
        for item in &batch {
            write_item_to_tx(&mut tx, item)?;
        }
        tx.commit().await?;

        let count = batch.len();
        for item in batch {
            self.hot_graph.insert_item(&item);
            let arc = Arc::new(item);
            self.hot_delta.insert(Arc::clone(&arc));
            self.fts.enqueue(arc, true, enqueue_epoch).await?;
        }
        Ok(count)
    }

    async fn commit_import_edges(&self, batch: Vec<EdgeAssertion>) -> Result<usize, StoreError> {
        let mut tx = self.begin_write_tx()?;
        for edge in &batch {
            write_edge_to_tx(&mut tx, edge)?;
        }
        tx.commit().await?;

        let count = batch.len();
        for edge in &batch {
            let _ = self.hot_graph.insert_edge(edge);
        }
        Ok(count)
    }

    fn begin_write_tx(&self) -> Result<B::WriteTx, StoreError> {
        self.backend.begin_write(self.config.durability)
    }

    pub async fn close(&self) -> Result<(), StoreError> {
        self.fts.flush().await?;
        self.fts.shutdown().await;
        let backend = Arc::clone(&self.backend);
        tokio::task::spawn_blocking(move || backend.flush_wal(true)).await??;
        self.backend.close().await?;
        Ok(())
    }
}

fn parse_and_validate_jsonl(path: &Path) -> Result<ParsedJsonlSnapshot, StoreError> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut memories = Vec::new();
    let mut edges = Vec::new();
    let mut scope_rules = Vec::new();
    let mut seen_mem_ids = HashSet::new();
    let mut seen_edge_ids = HashSet::new();
    let mut seen_rule_ids = HashSet::new();

    for (idx, line) in reader.lines().enumerate() {
        let line_no = idx + 1;
        let raw = line?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let rec: JsonlRecord =
            serde_json::from_str(trimmed).map_err(|e| StoreError::InvalidImportLine {
                line: line_no,
                message: e.to_string(),
            })?;
        match rec {
            JsonlRecord::Memory(item) => {
                validate_item_record(&item).map_err(|e| StoreError::InvalidImportLine {
                    line: line_no,
                    message: e.to_string(),
                })?;
                if seen_mem_ids.insert(item.id) {
                    memories.push(item);
                }
            }
            JsonlRecord::Edge(edge) => {
                validate_edge_record(&edge).map_err(|e| StoreError::InvalidImportLine {
                    line: line_no,
                    message: e.to_string(),
                })?;
                if seen_edge_ids.insert(edge.id) {
                    edges.push(edge);
                }
            }
            JsonlRecord::ScopeRule(rule) => {
                validate_scope_rule_record(&rule).map_err(|e| StoreError::InvalidImportLine {
                    line: line_no,
                    message: e.to_string(),
                })?;
                if seen_rule_ids.insert(rule.id) {
                    scope_rules.push(rule);
                }
            }
        }
    }
    Ok(ParsedJsonlSnapshot {
        memories,
        edges,
        scope_rules,
    })
}

fn decode_ns_key_ts_id(key: &[u8]) -> Result<Option<(u64, MemoryId)>, StoreError> {
    if key.len() < 26 {
        return Ok(None);
    }
    let ts_start = key.len() - 24;
    let ts_bytes: [u8; 8] = key[ts_start..ts_start + 8]
        .try_into()
        .map_err(|_| StoreError::CorruptKey("ns_ts"))?;
    let ts_ms = u64::from_be_bytes(ts_bytes);
    let id = decode_ulid_suffix(key, 26, "ns")?;
    Ok(Some((ts_ms, id)))
}

fn collect_ulid_suffix_prefix<R: KvReadTx>(
    tx: &R,
    prefix: &[u8],
    min_len: usize,
    label: &'static str,
    target_total: usize,
    seen: &mut HashSet<MemoryId>,
    out: &mut Vec<MemoryId>,
) -> Result<(), StoreError> {
    collect_ulid_suffix_prefix_filtered(
        tx,
        prefix,
        min_len,
        label,
        target_total,
        seen,
        out,
        &|_| true,
    )
}

#[allow(clippy::too_many_arguments)]
fn collect_ulid_suffix_prefix_filtered<R: KvReadTx, F: Fn(MemoryId) -> bool>(
    tx: &R,
    prefix: &[u8],
    min_len: usize,
    label: &'static str,
    target_total: usize,
    seen: &mut HashSet<MemoryId>,
    out: &mut Vec<MemoryId>,
    predicate: &F,
) -> Result<(), StoreError> {
    if out.len() >= target_total {
        return Ok(());
    }
    let end = prefix_upper_bound(prefix);
    let mut iter = match end {
        Some(ref upper) => tx.range(prefix, upper.as_slice())?,
        None => tx.scan_from(prefix)?,
    };
    iter.seek_last()?;
    while iter.valid() && out.len() < target_total {
        let id = decode_ulid_suffix(iter.key(), min_len, label)?;
        if predicate(id) && seen.insert(id) {
            out.push(id);
        }
        iter.prev()?;
    }
    Ok(())
}

fn write_item_to_tx<W: KvWriteTx>(tx: &mut W, item: &MemoryItem) -> Result<(), StoreError> {
    let item_bytes = encode_item(item)?;
    tx.set(&mem_key(item.id), &item_bytes)?;
    tx.set(
        &ns_key(&item.namespace, item.created_at_ms, item.id),
        &[item.kind.to_byte()],
    )?;
    tx.set(
        &date_key(item.created_at_ms, item.id),
        &date_value(&item.namespace, item.kind),
    )?;
    for tag in &item.tags {
        tx.set(&tag_key(tag, item.id), &[])?;
    }
    for target in &item.references {
        tx.set(&ref_key(target, item.id), &[1_u8])?;
    }
    tx.set(&fts_pending_key(item.id), &[])?;
    Ok(())
}

fn write_edge_to_tx<W: KvWriteTx>(tx: &mut W, edge: &EdgeAssertion) -> Result<(), StoreError> {
    let edge_bytes = encode_edge(edge)?;
    tx.set(&edge_key(edge.id), &edge_bytes)?;
    tx.set(
        &edge_out_key(edge.from, edge.kind, edge.id),
        &edge.to.to_bytes(),
    )?;
    tx.set(
        &edge_in_key(edge.to, edge.kind, edge.id),
        &edge.from.to_bytes(),
    )?;
    Ok(())
}

fn write_scope_rule_to_tx<W: KvWriteTx>(tx: &mut W, rule: &ScopeRule) -> Result<(), StoreError> {
    let bytes = encode_scope_rule(rule)?;
    tx.set(&scope_rule_key(rule.id), &bytes)?;
    Ok(())
}
