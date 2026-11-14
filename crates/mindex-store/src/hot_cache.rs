use arc_swap::ArcSwap;
use dashmap::DashMap;
use mindex_core::{
    CaptureMode, CompactEdge, EdgeAssertion, EffectiveState, MemoryId, MemoryItem, MemoryKind,
    Namespace, RefTarget, fold_effective_state, hamming_distance,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use xxhash_rust::xxh3::xxh3_64;

const MAX_RECENT_SIMHASH_PER_NS: usize = 64;

/// Compact node metadata kept in RAM for sub-microsecond filtering and graph traversal.
#[derive(Debug, Clone)]
pub struct CompactNodeMeta {
    pub id: MemoryId,
    pub created_at_ms: u64,
    pub namespace: Namespace,
    pub kind: MemoryKind,
    pub simhash: u64,
    pub user_demanded: bool,
    pub references: Vec<RefTarget>,
    pub tags: Vec<String>,
}

/// Aggregated counters per namespace exposed via `memory_namespaces`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NamespaceInfo {
    pub namespace: String,
    pub total_items: u64,
    pub active: u64,
    pub verified: u64,
    pub contested: u64,
    pub superseded: u64,
    pub retracted: u64,
    pub resolved: u64,
    pub last_created_ms: u64,
}

#[derive(Debug, Default)]
struct NsStatsCounters {
    total_items: AtomicU64,
    active: AtomicU64,
    verified: AtomicU64,
    contested: AtomicU64,
    superseded: AtomicU64,
    retracted: AtomicU64,
    resolved: AtomicU64,
    last_created_ms: AtomicU64,
}

impl NsStatsCounters {
    fn bump_state(&self, state: &EffectiveState, delta: i64) {
        let target = match state {
            EffectiveState::Active => &self.active,
            EffectiveState::Verified { .. } => &self.verified,
            EffectiveState::Contested { .. } => &self.contested,
            EffectiveState::Superseded { .. } => &self.superseded,
            EffectiveState::Retracted { .. } => &self.retracted,
            EffectiveState::Resolved { .. } => &self.resolved,
        };
        if delta >= 0 {
            target.fetch_add(delta as u64, Ordering::Relaxed);
        } else {
            let sub = delta.unsigned_abs();
            let _ = target.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_sub(sub))
            });
        }
    }

    fn snapshot(&self, namespace: &Namespace) -> NamespaceInfo {
        NamespaceInfo {
            namespace: namespace.as_str().to_owned(),
            total_items: self.total_items.load(Ordering::Relaxed),
            active: self.active.load(Ordering::Relaxed),
            verified: self.verified.load(Ordering::Relaxed),
            contested: self.contested.load(Ordering::Relaxed),
            superseded: self.superseded.load(Ordering::Relaxed),
            retracted: self.retracted.load(Ordering::Relaxed),
            resolved: self.resolved.load(Ordering::Relaxed),
            last_created_ms: self.last_created_ms.load(Ordering::Relaxed),
        }
    }
}

/// Lock-free in-memory graph, state, reference-bridge, and dedup cache.
pub struct HotGraphCache {
    nodes: DashMap<MemoryId, Arc<CompactNodeMeta>>,
    edges_out: DashMap<MemoryId, Arc<[CompactEdge]>>,
    edges_in: DashMap<MemoryId, Arc<[CompactEdge]>>,
    states: DashMap<MemoryId, EffectiveState>,
    ref_peers: DashMap<(u8, String), Arc<[MemoryId]>>,
    dedup_exact: DashMap<(u64, u64), MemoryId>,
    ns_recent_simhash: DashMap<Namespace, Vec<(MemoryId, u64)>>,
    ns_stats: DashMap<Namespace, NsStatsCounters>,
}

impl Default for HotGraphCache {
    fn default() -> Self {
        Self::new()
    }
}

impl HotGraphCache {
    #[must_use]
    pub fn new() -> Self {
        Self {
            nodes: DashMap::new(),
            edges_out: DashMap::new(),
            edges_in: DashMap::new(),
            states: DashMap::new(),
            ref_peers: DashMap::new(),
            dedup_exact: DashMap::new(),
            ns_recent_simhash: DashMap::new(),
            ns_stats: DashMap::new(),
        }
    }

    #[must_use]
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    #[must_use]
    pub fn contains(&self, id: MemoryId) -> bool {
        self.nodes.contains_key(&id)
    }

    #[must_use]
    pub fn node_meta(&self, id: MemoryId) -> Option<Arc<CompactNodeMeta>> {
        self.nodes.get(&id).map(|v| Arc::clone(v.value()))
    }

    #[must_use]
    pub fn effective_state(&self, id: MemoryId, as_of_ms: Option<u64>) -> EffectiveState {
        if let Some(cutoff) = as_of_ms {
            let incoming = self.edges_in(id);
            return fold_effective_state(&incoming, Some(cutoff));
        }
        self.states
            .get(&id)
            .map_or(EffectiveState::Active, |v| v.value().clone())
    }

    #[must_use]
    pub fn edges_out(&self, id: MemoryId) -> Arc<[CompactEdge]> {
        self.edges_out
            .get(&id)
            .map_or_else(|| Arc::from([]), |v| Arc::clone(v.value()))
    }

    #[must_use]
    pub fn edges_in(&self, id: MemoryId) -> Arc<[CompactEdge]> {
        self.edges_in
            .get(&id)
            .map_or_else(|| Arc::from([]), |v| Arc::clone(v.value()))
    }

    /// Probes active memories in `namespace` for an exact or near-duplicate (`simhash` <= `max_hamming`).
    #[must_use]
    pub fn find_auto_duplicate(
        &self,
        ns: &Namespace,
        content_hash: u64,
        simhash: u64,
        max_hamming: u32,
    ) -> Option<MemoryId> {
        let ns_hash = xxh3_64(ns.as_str().as_bytes());
        if let Some(existing) = self.dedup_exact.get(&(ns_hash, content_hash)) {
            let id = *existing.value();
            if self.effective_state(id, None).is_live() {
                return Some(id);
            }
        }
        if max_hamming == 0 {
            return None;
        }
        if let Some(recent) = self.ns_recent_simhash.get(ns) {
            for &(cand_id, cand_simhash) in recent.value().iter().rev() {
                if hamming_distance(simhash, cand_simhash) <= max_hamming
                    && self.effective_state(cand_id, None).is_live()
                {
                    return Some(cand_id);
                }
            }
        }
        None
    }

    /// Inserts a newly persisted (or recovered) `MemoryItem` into RAM indexes.
    pub fn insert_item(&self, item: &MemoryItem) {
        let meta = Arc::new(CompactNodeMeta {
            id: item.id,
            created_at_ms: item.created_at_ms,
            namespace: item.namespace.clone(),
            kind: item.kind,
            simhash: item.simhash,
            user_demanded: matches!(item.source.mode, CaptureMode::Explicit),
            references: item.references.clone(),
            tags: item.tags.clone(),
        });
        self.nodes.insert(item.id, meta);

        // Initialize state if no incoming edges arrived earlier during recovery.
        let initial_state = self
            .edges_in
            .get(&item.id)
            .map_or(EffectiveState::Active, |edges| {
                fold_effective_state(edges.value(), None)
            });
        self.states.insert(item.id, initial_state.clone());

        // Reference co-occurrence index.
        for r in &item.references {
            let key = r.canonical_index_key();
            self.ref_peers
                .entry(key)
                .and_modify(|slice| {
                    if !slice.contains(&item.id) {
                        let mut next = Vec::with_capacity(slice.len() + 1);
                        next.extend_from_slice(slice);
                        next.push(item.id);
                        *slice = Arc::from(next);
                    }
                })
                .or_insert_with(|| Arc::from([item.id]));
        }

        // Exact & SimHash dedup tracking.
        let ns_hash = xxh3_64(item.namespace.as_str().as_bytes());
        self.dedup_exact
            .insert((ns_hash, item.content_hash), item.id);
        self.ns_recent_simhash
            .entry(item.namespace.clone())
            .and_modify(|list| {
                list.push((item.id, item.simhash));
                if list.len() > MAX_RECENT_SIMHASH_PER_NS {
                    let drop_n = list.len() - MAX_RECENT_SIMHASH_PER_NS;
                    list.drain(..drop_n);
                }
            })
            .or_insert_with(|| vec![(item.id, item.simhash)]);

        // Namespace stats update.
        let counters = self.ns_stats.entry(item.namespace.clone()).or_default();
        counters.total_items.fetch_add(1, Ordering::Relaxed);
        counters.bump_state(&initial_state, 1);
        let _ = counters
            .last_created_ms
            .fetch_max(item.created_at_ms, Ordering::Relaxed);
    }

    /// Inserts an immutable `EdgeAssertion` into outbound/inbound adjacency and updates `EffectiveState`.
    pub fn insert_edge(&self, edge: &EdgeAssertion) -> EffectiveState {
        let out_rec = CompactEdge {
            edge_id: edge.id,
            peer: edge.to,
            kind: edge.kind,
            created_at_ms: edge.created_at_ms,
            outbound: true,
        };
        self.edges_out
            .entry(edge.from)
            .and_modify(|slice| {
                if !slice.iter().any(|e| e.edge_id == edge.id) {
                    let mut next = Vec::with_capacity(slice.len() + 1);
                    next.extend_from_slice(slice);
                    next.push(out_rec);
                    *slice = Arc::from(next);
                }
            })
            .or_insert_with(|| Arc::from([out_rec]));

        let in_rec = CompactEdge {
            edge_id: edge.id,
            peer: edge.from,
            kind: edge.kind,
            created_at_ms: edge.created_at_ms,
            outbound: false,
        };
        let new_state = {
            let mut entry = self
                .edges_in
                .entry(edge.to)
                .or_insert_with(|| Arc::from([]));
            if !entry.value().iter().any(|e| e.edge_id == edge.id) {
                let mut next = Vec::with_capacity(entry.value().len() + 1);
                next.extend_from_slice(entry.value());
                next.push(in_rec);
                *entry.value_mut() = Arc::from(next);
            }
            fold_effective_state(entry.value(), None)
        };

        let old_state = self.states.insert(edge.to, new_state.clone());
        if let Some(node) = self.nodes.get(&edge.to)
            && let Some(stats) = self.ns_stats.get(&node.namespace)
        {
            if let Some(ref prev) = old_state {
                if prev != &new_state {
                    stats.bump_state(prev, -1);
                    stats.bump_state(&new_state, 1);
                }
            } else {
                stats.bump_state(&new_state, 1);
            }
        }
        new_state
    }

    /// Returns peer IDs sharing any external reference with `id` (excluding `id` itself).
    #[must_use]
    pub fn shared_reference_peers(
        &self,
        id: MemoryId,
        cap_per_ref: usize,
    ) -> Vec<(MemoryId, RefTarget)> {
        let Some(meta) = self.nodes.get(&id) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        seen.insert(id);
        for ref_target in &meta.references {
            let key = ref_target.canonical_index_key();
            if let Some(peers) = self.ref_peers.get(&key) {
                // Take newest peers first.
                let mut count = 0_usize;
                for &peer_id in peers.value().iter().rev() {
                    if count >= cap_per_ref {
                        break;
                    }
                    if seen.insert(peer_id) {
                        out.push((peer_id, ref_target.clone()));
                        count += 1;
                    }
                }
            }
        }
        out
    }

    #[must_use]
    pub fn namespace_stats(&self, prefix: Option<&Namespace>) -> Vec<NamespaceInfo> {
        let mut res: Vec<NamespaceInfo> = self
            .ns_stats
            .iter()
            .filter(|entry| prefix.is_none_or(|p| entry.key().matches_prefix(p)))
            .map(|entry| entry.value().snapshot(entry.key()))
            .collect();
        res.sort_by(|a, b| a.namespace.cmp(&b.namespace));
        res
    }
}

/// Tokenizes text identically for both Tantivy's `code_ident` analyzer and `HotDeltaBuffer`.
#[must_use]
pub fn tokenize_code_ident(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();

    for ch in text.chars() {
        if ch.is_alphanumeric() || ch == '_' {
            current.push(ch);
        } else if !current.is_empty() {
            push_ident_tokens(&current, &mut out);
            current.clear();
        }
    }
    if !current.is_empty() {
        push_ident_tokens(&current, &mut out);
    }
    out
}

fn push_ident_tokens(ident: &str, out: &mut Vec<String>) {
    let full = ident.to_ascii_lowercase();
    if !full.is_empty() && full.len() <= 80 {
        out.push(full.clone());
    }

    // Split on '_' and camelCase boundaries to produce sub-tokens when compound.
    let mut sub_tokens = Vec::new();
    for part in ident.split('_').filter(|p| !p.is_empty()) {
        let mut buf = String::new();
        let mut prev_lower = false;
        for ch in part.chars() {
            if ch.is_uppercase() && prev_lower && !buf.is_empty() {
                sub_tokens.push(buf.to_ascii_lowercase());
                buf.clear();
            }
            buf.push(ch);
            prev_lower = ch.is_lowercase() || ch.is_ascii_digit();
        }
        if !buf.is_empty() {
            sub_tokens.push(buf.to_ascii_lowercase());
        }
    }
    if sub_tokens.len() > 1 {
        for sub in sub_tokens {
            if sub.len() <= 80 && sub != full {
                out.push(sub);
            }
        }
    }
}

#[derive(Debug, Clone)]
struct PendingDoc {
    generation: u64,
    item: Arc<MemoryItem>,
    term_weights: HashMap<String, f32>,
}

/// Lock-free recent-writes lexical buffer guaranteeing immediate read-your-writes visibility
/// before Tantivy's async micro-batcher commits segments to disk.
pub struct HotDeltaBuffer {
    next_gen: AtomicU64,
    committed_gen: ArcSwap<u64>,
    docs: DashMap<MemoryId, PendingDoc>,
}

impl Default for HotDeltaBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl HotDeltaBuffer {
    #[must_use]
    pub fn new() -> Self {
        Self {
            next_gen: AtomicU64::new(1),
            committed_gen: ArcSwap::from_pointee(0),
            docs: DashMap::new(),
        }
    }

    /// Registers a newly committed `SurrealKV` item in the RAM lexical delta buffer
    /// and returns its monotonic indexing generation.
    pub fn insert(&self, item: Arc<MemoryItem>) -> u64 {
        let generation = self.next_gen.fetch_add(1, Ordering::SeqCst);
        let mut term_weights: HashMap<String, f32> = HashMap::new();

        for tok in tokenize_code_ident(&item.summary) {
            *term_weights.entry(tok).or_insert(0.0) += 2.5;
        }
        for tok in tokenize_code_ident(&item.body) {
            *term_weights.entry(tok).or_insert(0.0) += 1.0;
        }
        for tag in &item.tags {
            for tok in tokenize_code_ident(tag) {
                *term_weights.entry(tok).or_insert(0.0) += 2.0;
            }
        }
        for r in &item.references {
            for tok in tokenize_code_ident(&r.search_tokens()) {
                *term_weights.entry(tok).or_insert(0.0) += 1.5;
            }
        }

        self.docs.insert(
            item.id,
            PendingDoc {
                generation,
                item,
                term_weights,
            },
        );
        generation
    }

    pub fn evict_up_to(&self, committed_gen: u64) {
        self.committed_gen.store(Arc::new(committed_gen));
        self.docs.retain(|_, doc| doc.generation > committed_gen);
    }

    #[must_use]
    pub fn pending_len(&self) -> usize {
        self.docs.len()
    }

    /// Searches pending uncommitted docs matching query tokens and metadata filters.
    #[must_use]
    pub fn search(
        &self,
        query: &str,
        namespace: Option<&Namespace>,
        include_sub_ns: bool,
        kinds: Option<&[MemoryKind]>,
        date_from: Option<u64>,
        date_to: Option<u64>,
    ) -> Vec<(MemoryId, f32)> {
        let q_tokens = tokenize_code_ident(query);
        if q_tokens.is_empty() || self.docs.is_empty() {
            return Vec::new();
        }
        let unique_tokens: HashSet<&str> = q_tokens.iter().map(String::as_str).collect();
        let mut hits = Vec::new();

        for entry in &self.docs {
            let item = &entry.value().item;
            if let Some(ns) = namespace {
                let matched = if include_sub_ns {
                    item.namespace.matches_prefix(ns)
                } else {
                    &item.namespace == ns
                };
                if !matched {
                    continue;
                }
            }
            if let Some(ks) = kinds
                && !ks.contains(&item.kind)
            {
                continue;
            }
            if date_from.is_some_and(|from| item.created_at_ms < from) {
                continue;
            }
            if date_to.is_some_and(|to| item.created_at_ms > to) {
                continue;
            }

            let mut score = 0.0_f32;
            for tok in &unique_tokens {
                if let Some(w) = entry.value().term_weights.get(*tok) {
                    // Saturating TF approximation aligned with Tantivy BM25 range.
                    score += (*w) / (*w + 1.5) * 3.0;
                }
            }
            if score > 0.0 {
                hits.push((item.id, score));
            }
        }
        hits
    }
}
