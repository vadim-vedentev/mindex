use dashmap::DashMap;
use mindex_core::{
    BOOST_BODY, BOOST_REFS, BOOST_SUMMARY, BOOST_TAGS, CaptureMode, CompactEdge, EdgeAssertion,
    EdgeKind, EffectiveState, EpistemicAccumulator, MemoryCard, MemoryId, MemoryItem, MemoryKind,
    Namespace, RefTarget, ScopeFilter, ScopeRule, ScopeRuleAction, compute_scope_free_content_hash,
    fold_effective_state, hamming_distance,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use xxhash_rust::xxh3::xxh3_64;

pub use mindex_core::tokenize_code_ident;

/// Matching semantics for reference index queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefMatchMode {
    Exact,
    Prefix,
    #[default]
    Contains,
}

const MAX_RECENT_SIMHASH_PER_NS: usize = 64;
const MAX_REF_PEERS_PER_KEY: usize = 128;
const MAX_EXACT_DEDUP_IDS: usize = 4;
const MAX_GLOBAL_DEDUP_IDS: usize = 16;
const EDGE_HASH_THRESHOLD: usize = 16;
const MAX_SCOPE_QUALIFIERS: usize = 4;
const MAX_SCOPE_INHERIT_DEPTH: u8 = 4;
const MAX_RESOLVED_SCOPES: usize = 16;

/// Compact node metadata kept in RAM for sub-microsecond filtering, cards, and graph traversal.
#[derive(Debug, Clone)]
pub struct CompactNodeMeta {
    pub id: MemoryId,
    pub created_at_ms: u64,
    pub namespace: Namespace,
    pub kind: MemoryKind,
    pub simhash: u64,
    pub user_demanded: bool,
    pub summary: Arc<str>,
    pub references: Vec<RefTarget>,
    pub tags: Vec<String>,
}

/// Effective active scope-inheritance edge folded from immutable `0x0B` `ScopeRule` records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveScopeLink {
    pub child: String,
    pub parent: String,
    pub rule_id: MemoryId,
    pub created_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rationale: Option<String>,
}

/// Aggregated counters per namespace exposed via `memory_namespaces`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NamespaceInfo {
    pub namespace: String,
    pub total_items: u64,
    #[serde(default)]
    pub direct_items: u64,
    pub active: u64,
    pub verified: u64,
    pub contested: u64,
    pub superseded: u64,
    pub retracted: u64,
    pub resolved: u64,
    pub last_created_ms: u64,
    #[serde(default)]
    pub is_virtual: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inherits: Vec<String>,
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
            target.update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                v.saturating_sub(sub)
            });
        }
    }

    fn snapshot(&self, namespace: &Namespace, inherits: Vec<String>) -> NamespaceInfo {
        let total = self.total_items.load(Ordering::Relaxed);
        NamespaceInfo {
            namespace: namespace.as_str().to_owned(),
            total_items: total,
            direct_items: total,
            active: self.active.load(Ordering::Relaxed),
            verified: self.verified.load(Ordering::Relaxed),
            contested: self.contested.load(Ordering::Relaxed),
            superseded: self.superseded.load(Ordering::Relaxed),
            retracted: self.retracted.load(Ordering::Relaxed),
            resolved: self.resolved.load(Ordering::Relaxed),
            last_created_ms: self.last_created_ms.load(Ordering::Relaxed),
            is_virtual: false,
            inherits,
        }
    }
}

#[derive(Debug, Default)]
struct EdgeBucket {
    edges: Vec<CompactEdge>,
    seen: Option<HashSet<MemoryId>>,
}

impl EdgeBucket {
    fn contains(&self, edge_id: MemoryId) -> bool {
        if let Some(ref set) = self.seen {
            set.contains(&edge_id)
        } else {
            self.edges.iter().any(|e| e.edge_id == edge_id)
        }
    }

    fn push(&mut self, rec: CompactEdge) -> bool {
        if self.contains(rec.edge_id) {
            return false;
        }
        self.edges.push(rec);
        if let Some(ref mut set) = self.seen {
            set.insert(rec.edge_id);
        } else if self.edges.len() >= EDGE_HASH_THRESHOLD {
            self.seen = Some(self.edges.iter().map(|e| e.edge_id).collect());
        }
        true
    }
}

#[derive(Debug, Default)]
struct RefPeerBucket {
    ids: VecDeque<MemoryId>,
    truncated: bool,
}

impl RefPeerBucket {
    fn push(&mut self, id: MemoryId) {
        if self.ids.contains(&id) {
            return;
        }
        self.ids.push_back(id);
        if self.ids.len() > MAX_REF_PEERS_PER_KEY {
            self.ids.pop_front();
            self.truncated = true;
        }
    }
}

#[derive(Debug, Default)]
struct NodeEpistemic {
    acc: EpistemicAccumulator,
    state: EffectiveState,
}

/// Concurrent in-memory graph, O(1) epistemic state, bounded reference-bridge, and dedup cache.
pub struct HotGraphCache {
    nodes: DashMap<MemoryId, Arc<CompactNodeMeta>>,
    edges_out: DashMap<MemoryId, EdgeBucket>,
    edges_in: DashMap<MemoryId, EdgeBucket>,
    edge_count: AtomicU64,
    epistemic: DashMap<MemoryId, NodeEpistemic>,
    scope_edge_rationales: DashMap<MemoryId, Arc<str>>,
    ref_peers: DashMap<(u8, String), RefPeerBucket>,
    ref_lower_index: RwLock<BTreeMap<(u8, String), Vec<String>>>,
    dedup_exact: DashMap<(u64, u64), Vec<MemoryId>>,
    dedup_content_global: DashMap<u64, Vec<MemoryId>>,
    ns_recent_simhash: DashMap<Namespace, VecDeque<(MemoryId, u64)>>,
    ns_stats: DashMap<Namespace, NsStatsCounters>,
    scope_rules: RwLock<Vec<ScopeRule>>,
    scope_rule_ids: DashMap<MemoryId, ()>,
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
            edge_count: AtomicU64::new(0),
            epistemic: DashMap::new(),
            scope_edge_rationales: DashMap::new(),
            ref_peers: DashMap::new(),
            ref_lower_index: RwLock::new(BTreeMap::new()),
            dedup_exact: DashMap::new(),
            dedup_content_global: DashMap::new(),
            ns_recent_simhash: DashMap::new(),
            ns_stats: DashMap::new(),
            scope_rules: RwLock::new(Vec::new()),
            scope_rule_ids: DashMap::new(),
        }
    }

    #[must_use]
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    #[must_use]
    pub fn edge_count(&self) -> usize {
        self.edge_count.load(Ordering::Relaxed) as usize
    }

    #[must_use]
    pub fn contains(&self, id: MemoryId) -> bool {
        self.nodes.contains_key(&id)
    }

    #[must_use]
    pub fn contains_edge(&self, from: MemoryId, edge_id: MemoryId) -> bool {
        self.edges_out
            .get(&from)
            .is_some_and(|bucket| bucket.contains(edge_id))
    }

    #[must_use]
    pub fn node_meta(&self, id: MemoryId) -> Option<Arc<CompactNodeMeta>> {
        self.nodes.get(&id).map(|v| Arc::clone(v.value()))
    }

    /// Builds a compact `MemoryCard` directly from RAM metadata without disk/VLog reads.
    #[must_use]
    pub fn card(&self, id: MemoryId, as_of_ms: Option<u64>) -> Option<MemoryCard> {
        let meta = self.nodes.get(&id)?;
        Some(MemoryCard {
            id: meta.id,
            created_at_ms: meta.created_at_ms,
            namespace: meta.namespace.clone(),
            kind: meta.kind,
            effective_state: self.effective_state(id, as_of_ms),
            summary: meta.summary.as_ref().to_owned(),
            tags: meta.tags.clone(),
            ref_count: meta.references.len(),
            scope_qualifiers: self.scope_qualifiers(id, as_of_ms),
            body: None,
            references: Vec::new(),
            edges: Vec::new(),
        })
    }

    /// Collects live incoming `EdgeKind::Scopes` applicability qualifiers for `id` at `as_of_ms`.
    #[must_use]
    pub fn scope_qualifiers(&self, id: MemoryId, as_of_ms: Option<u64>) -> Vec<String> {
        let Some(bucket) = self.edges_in.get(&id) else {
            return Vec::new();
        };
        let mut scope_edges: Vec<CompactEdge> = bucket
            .edges
            .iter()
            .copied()
            .filter(|e| {
                !e.outbound
                    && e.kind == EdgeKind::Scopes
                    && as_of_ms.is_none_or(|cutoff| e.created_at_ms <= cutoff)
            })
            .collect();
        if scope_edges.is_empty() {
            return Vec::new();
        }
        scope_edges.sort_by(|a, b| {
            b.created_at_ms
                .cmp(&a.created_at_ms)
                .then_with(|| b.edge_id.cmp(&a.edge_id))
        });

        let mut out = Vec::new();
        for edge in scope_edges {
            let Some(src_meta) = self.nodes.get(&edge.peer) else {
                continue;
            };
            if as_of_ms.is_some_and(|cutoff| src_meta.created_at_ms > cutoff) {
                continue;
            }
            if !self.effective_state(edge.peer, as_of_ms).is_live() {
                continue;
            }
            let text = self
                .scope_edge_rationales
                .get(&edge.edge_id)
                .map(|r| r.value().as_ref().to_owned())
                .unwrap_or_else(|| src_meta.summary.as_ref().to_owned());
            if !text.is_empty() && !out.contains(&text) {
                out.push(text);
                if out.len() >= MAX_SCOPE_QUALIFIERS {
                    break;
                }
            }
        }
        out
    }

    #[must_use]
    pub fn effective_state(&self, id: MemoryId, as_of_ms: Option<u64>) -> EffectiveState {
        if let Some(cutoff) = as_of_ms {
            return self
                .edges_in
                .get(&id)
                .map_or(EffectiveState::Active, |bucket| {
                    fold_effective_state(&bucket.edges, Some(cutoff))
                });
        }
        self.epistemic
            .get(&id)
            .map_or(EffectiveState::Active, |v| v.state.clone())
    }

    #[must_use]
    pub fn edges_out(&self, id: MemoryId) -> Vec<CompactEdge> {
        self.edges_out
            .get(&id)
            .map_or_else(Vec::new, |bucket| bucket.edges.clone())
    }

    #[must_use]
    pub fn edges_in(&self, id: MemoryId) -> Vec<CompactEdge> {
        self.edges_in
            .get(&id)
            .map_or_else(Vec::new, |bucket| bucket.edges.clone())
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
        self.find_auto_duplicate_excluding(ns, content_hash, simhash, max_hamming, None)
    }

    /// Probes active memories in `namespace` while skipping IDs listed in `excluded`
    /// (e.g., memories being superseded/retracted earlier inside the same atomic batch).
    #[must_use]
    pub fn find_auto_duplicate_excluding(
        &self,
        ns: &Namespace,
        content_hash: u64,
        simhash: u64,
        max_hamming: u32,
        excluded: Option<&HashSet<MemoryId>>,
    ) -> Option<MemoryId> {
        let is_eligible = |id: MemoryId| -> bool {
            excluded.is_none_or(|ex| !ex.contains(&id)) && self.effective_state(id, None).is_live()
        };
        let ns_hash = xxh3_64(ns.as_str().as_bytes());
        if let Some(existing_list) = self.dedup_exact.get(&(ns_hash, content_hash)) {
            for &id in existing_list.iter().rev() {
                if is_eligible(id) {
                    return Some(id);
                }
            }
        }
        if max_hamming == 0 {
            return None;
        }
        if let Some(recent) = self.ns_recent_simhash.get(ns) {
            for &(cand_id, cand_simhash) in recent.value().iter().rev() {
                if hamming_distance(simhash, cand_simhash) <= max_hamming && is_eligible(cand_id) {
                    return Some(cand_id);
                }
            }
        }
        None
    }

    /// Probes ancestor and persisted-inherited scopes for an identical active memory
    /// (advisory only — does not suppress persistence).
    #[must_use]
    pub fn find_inherited_exact_duplicate(
        &self,
        item_ns: &Namespace,
        scope_free_hash: u64,
        ancestors: &[Namespace],
        inherited: &[Namespace],
        excluded: Option<&HashSet<MemoryId>>,
    ) -> Option<(MemoryId, Namespace)> {
        if ancestors.is_empty() && inherited.is_empty() {
            return None;
        }
        let candidates = self.dedup_content_global.get(&scope_free_hash)?;
        for &cand_id in candidates.iter().rev() {
            if excluded.is_some_and(|ex| ex.contains(&cand_id)) {
                continue;
            }
            if !self.effective_state(cand_id, None).is_live() {
                continue;
            }
            let Some(meta) = self.nodes.get(&cand_id) else {
                continue;
            };
            if &meta.namespace == item_ns {
                continue;
            }
            let matches_ancestor = ancestors.iter().any(|a| &meta.namespace == a);
            let matches_inherited = inherited
                .iter()
                .any(|inh| meta.namespace.matches_prefix(inh));
            if matches_ancestor || matches_inherited {
                return Some((cand_id, meta.namespace.clone()));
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
            summary: Arc::from(item.summary.as_str()),
            references: item.references.clone(),
            tags: item.tags.clone(),
        });
        let is_new = self.nodes.insert(item.id, meta).is_none();

        let initial_state = self.epistemic.entry(item.id).or_default().state.clone();

        // Reference co-occurrence index (bounded newest peers per canonical ref key) + sorted lower index.
        for r in &item.references {
            let key = r.canonical_index_key();
            let is_new_key = !self.ref_peers.contains_key(&key);
            self.ref_peers.entry(key.clone()).or_default().push(item.id);
            if is_new_key {
                let lower = key.1.to_ascii_lowercase();
                let mut idx = match self.ref_lower_index.write() {
                    Ok(g) => g,
                    Err(poisoned) => poisoned.into_inner(),
                };
                let list = idx.entry((key.0, lower)).or_default();
                if !list.contains(&key.1) {
                    list.push(key.1);
                }
            }
        }

        // Exact & SimHash dedup tracking (exact-namespace + scope-free advisory index).
        let ns_hash = xxh3_64(item.namespace.as_str().as_bytes());
        self.dedup_exact
            .entry((ns_hash, item.content_hash))
            .and_modify(|list| {
                if !list.contains(&item.id) {
                    list.push(item.id);
                    if list.len() > MAX_EXACT_DEDUP_IDS {
                        list.remove(0);
                    }
                }
            })
            .or_insert_with(|| vec![item.id]);

        let scope_free_hash = compute_scope_free_content_hash(item.kind, &item.summary, &item.body);
        self.dedup_content_global
            .entry(scope_free_hash)
            .and_modify(|list| {
                if !list.contains(&item.id) {
                    list.push(item.id);
                    if list.len() > MAX_GLOBAL_DEDUP_IDS {
                        list.remove(0);
                    }
                }
            })
            .or_insert_with(|| vec![item.id]);

        self.ns_recent_simhash
            .entry(item.namespace.clone())
            .and_modify(|list| {
                if !list.iter().any(|(id, _)| *id == item.id) {
                    list.push_back((item.id, item.simhash));
                    if list.len() > MAX_RECENT_SIMHASH_PER_NS {
                        list.pop_front();
                    }
                }
            })
            .or_insert_with(|| VecDeque::from([(item.id, item.simhash)]));

        if is_new {
            let counters = self.ns_stats.entry(item.namespace.clone()).or_default();
            counters.total_items.fetch_add(1, Ordering::Relaxed);
            counters.bump_state(&initial_state, 1);
            let _ = counters
                .last_created_ms
                .fetch_max(item.created_at_ms, Ordering::Relaxed);
        }
    }

    /// Inserts an immutable `EdgeAssertion` into outbound/inbound adjacency and updates `EffectiveState` in O(1).
    pub fn insert_edge(&self, edge: &EdgeAssertion) -> EffectiveState {
        let out_rec = CompactEdge {
            edge_id: edge.id,
            peer: edge.to,
            kind: edge.kind,
            created_at_ms: edge.created_at_ms,
            outbound: true,
        };
        let _ = self.edges_out.entry(edge.from).or_default().push(out_rec);

        let in_rec = CompactEdge {
            edge_id: edge.id,
            peer: edge.from,
            kind: edge.kind,
            created_at_ms: edge.created_at_ms,
            outbound: false,
        };
        let inserted = self.edges_in.entry(edge.to).or_default().push(in_rec);
        if !inserted {
            return self.effective_state(edge.to, None);
        }
        if edge.kind == EdgeKind::Scopes
            && let Some(rat) = edge.rationale.as_deref().map(str::trim)
            && !rat.is_empty()
        {
            self.scope_edge_rationales.insert(edge.id, Arc::from(rat));
        }
        self.edge_count.fetch_add(1, Ordering::Relaxed);

        let (old_state, new_state) = {
            let mut epi = self.epistemic.entry(edge.to).or_default();
            let prev = epi.state.clone();
            epi.acc
                .record_incoming(edge.id, edge.from, edge.kind, edge.created_at_ms);
            epi.state = epi.acc.effective_state();
            (prev, epi.state.clone())
        };

        if old_state != new_state
            && let Some(node) = self.nodes.get(&edge.to)
            && let Some(stats) = self.ns_stats.get(&node.namespace)
        {
            stats.bump_state(&old_state, -1);
            stats.bump_state(&new_state, 1);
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
        self.shared_reference_peers_scoped(id, cap_per_ref, None)
    }

    /// Returns peer IDs sharing any external reference with `id`, filtering by `scope`
    /// before consuming `cap_per_ref` so out-of-scope peers cannot crowd out in-scope bridges.
    #[must_use]
    pub fn shared_reference_peers_scoped(
        &self,
        id: MemoryId,
        cap_per_ref: usize,
        scope: Option<&ScopeFilter>,
    ) -> Vec<(MemoryId, RefTarget)> {
        let Some(meta) = self.nodes.get(&id) else {
            return Vec::new();
        };
        let active_scope = scope.filter(|s| !s.is_unscoped());
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        seen.insert(id);
        for ref_target in &meta.references {
            let key = ref_target.canonical_index_key();
            if let Some(peers) = self.ref_peers.get(&key) {
                let mut count = 0_usize;
                for &peer_id in peers.ids.iter().rev() {
                    if count >= cap_per_ref {
                        break;
                    }
                    if let Some(s) = active_scope
                        && !self
                            .nodes
                            .get(&peer_id)
                            .is_some_and(|m| s.matches(&m.namespace))
                    {
                        continue;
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

    /// Matches canonical reference keys in RAM (`(kind_byte, canonical_key)`) by optional kind
    /// and case-insensitive substring, returning newest cached peers plus truncation flag.
    #[must_use]
    pub fn matching_ref_keys(
        &self,
        ref_kind: Option<u8>,
        needle_lower: &str,
        cap_peers: usize,
    ) -> Vec<(u8, String, Vec<MemoryId>, bool)> {
        self.matching_ref_keys_with_mode(ref_kind, needle_lower, RefMatchMode::Contains, cap_peers)
    }

    /// Matches canonical reference keys using the sorted lowercased `BTreeMap` index under
    /// `Exact`, `Prefix` ($O(\log R + K)$), or `Contains` semantics without per-entry lowercasing.
    #[must_use]
    pub fn matching_ref_keys_with_mode(
        &self,
        ref_kind: Option<u8>,
        needle_lower: &str,
        mode: RefMatchMode,
        cap_peers: usize,
    ) -> Vec<(u8, String, Vec<MemoryId>, bool)> {
        const ALL_KINDS: [u8; 5] = [
            RefTarget::KIND_MEMORY,
            RefTarget::KIND_GIT_OBJECT,
            RefTarget::KIND_SESSION,
            RefTarget::KIND_FILE_SPAN,
            RefTarget::KIND_URI,
        ];

        let mut matched_keys: Vec<(u8, String)> = Vec::new();
        {
            let idx = match self.ref_lower_index.read() {
                Ok(g) => g,
                Err(poisoned) => poisoned.into_inner(),
            };
            let kinds: &[u8] = match ref_kind {
                Some(ref k) => std::slice::from_ref(k),
                None => &ALL_KINDS,
            };

            match mode {
                RefMatchMode::Exact => {
                    for &k in kinds {
                        if let Some(canons) = idx.get(&(k, needle_lower.to_owned())) {
                            for canon in canons {
                                matched_keys.push((k, canon.clone()));
                            }
                        }
                    }
                }
                RefMatchMode::Prefix => {
                    for &k in kinds {
                        let start = (k, needle_lower.to_owned());
                        for ((entry_k, entry_lower), canons) in
                            idx.range((Bound::Included(start), Bound::Unbounded))
                        {
                            if *entry_k != k || !entry_lower.starts_with(needle_lower) {
                                break;
                            }
                            for canon in canons {
                                matched_keys.push((*entry_k, canon.clone()));
                            }
                        }
                    }
                }
                RefMatchMode::Contains => {
                    if let Some(k) = ref_kind {
                        let lo = (k, String::new());
                        let hi = (k.saturating_add(1), String::new());
                        let iter = if k < u8::MAX {
                            idx.range((Bound::Included(lo), Bound::Excluded(hi)))
                        } else {
                            idx.range((Bound::Included(lo), Bound::Unbounded))
                        };
                        for ((entry_k, entry_lower), canons) in iter {
                            if needle_lower.is_empty() || entry_lower.contains(needle_lower) {
                                for canon in canons {
                                    matched_keys.push((*entry_k, canon.clone()));
                                }
                            }
                        }
                    } else {
                        for ((entry_k, entry_lower), canons) in idx.iter() {
                            if needle_lower.is_empty() || entry_lower.contains(needle_lower) {
                                for canon in canons {
                                    matched_keys.push((*entry_k, canon.clone()));
                                }
                            }
                        }
                    }
                }
            }
        }

        let mut out = Vec::with_capacity(matched_keys.len());
        for (kind, canon) in matched_keys {
            if let Some(bucket) = self.ref_peers.get(&(kind, canon.clone())) {
                let peers: Vec<MemoryId> =
                    bucket.ids.iter().rev().take(cap_peers).copied().collect();
                out.push((kind, canon, peers, bucket.truncated));
            }
        }
        out
    }

    /// Records an immutable append-only `ScopeRule` in RAM (idempotent by `rule.id`).
    pub fn insert_scope_rule(&self, rule: ScopeRule) -> bool {
        if self.scope_rule_ids.insert(rule.id, ()).is_some() {
            return false;
        }
        let mut rules = match self.scope_rules.write() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        rules.push(rule);
        rules.sort_by(|a, b| {
            a.created_at_ms
                .cmp(&b.created_at_ms)
                .then_with(|| a.id.cmp(&b.id))
        });
        true
    }

    #[must_use]
    pub fn contains_scope_rule(&self, id: MemoryId) -> bool {
        self.scope_rule_ids.contains_key(&id)
    }

    /// Returns append-only `ScopeRule` history optionally filtered to rules whose `child` matches `prefix`.
    #[must_use]
    pub fn scope_rules_history(&self, prefix: Option<&Namespace>) -> Vec<ScopeRule> {
        let rules = match self.scope_rules.read() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        rules
            .iter()
            .filter(|r| prefix.is_none_or(|p| r.child.matches_prefix(p)))
            .cloned()
            .collect()
    }

    fn folded_latest_rules(
        &self,
        as_of_ms: Option<u64>,
    ) -> HashMap<(Namespace, Namespace), ScopeRule> {
        let rules = match self.scope_rules.read() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        let mut latest: HashMap<(Namespace, Namespace), ScopeRule> = HashMap::new();
        for rule in rules.iter() {
            if as_of_ms.is_some_and(|cutoff| rule.created_at_ms > cutoff) {
                continue;
            }
            let key = (rule.child.clone(), rule.parent.clone());
            match latest.get(&key) {
                Some(cur) if (cur.created_at_ms, cur.id) >= (rule.created_at_ms, rule.id) => {}
                _ => {
                    latest.insert(key, rule.clone());
                }
            }
        }
        latest
    }

    /// Returns all active folded scope-inheritance edges at `as_of_ms`.
    #[must_use]
    pub fn active_scope_links(
        &self,
        prefix: Option<&Namespace>,
        as_of_ms: Option<u64>,
    ) -> Vec<ActiveScopeLink> {
        let latest = self.folded_latest_rules(as_of_ms);
        let mut links: Vec<ActiveScopeLink> = latest
            .into_values()
            .filter(|r| {
                r.action == ScopeRuleAction::Inherit
                    && prefix.is_none_or(|p| r.child.matches_prefix(p))
            })
            .map(|r| ActiveScopeLink {
                child: r.child.as_str().to_owned(),
                parent: r.parent.as_str().to_owned(),
                rule_id: r.id,
                created_at_ms: r.created_at_ms,
                rationale: r.rationale,
            })
            .collect();
        links.sort_by(|a, b| a.child.cmp(&b.child).then_with(|| a.parent.cmp(&b.parent)));
        links
    }

    fn direct_inherited_parents_from_folded(
        ns: &Namespace,
        latest: &HashMap<(Namespace, Namespace), ScopeRule>,
    ) -> Vec<Namespace> {
        let mut owners = Vec::with_capacity(ns.depth());
        owners.push(ns.clone());
        owners.extend(ns.ancestors());

        let mut decided: HashSet<Namespace> = HashSet::new();
        let mut out = Vec::new();
        for owner in owners {
            let mut matching_rules: Vec<&ScopeRule> =
                latest.values().filter(|r| r.child == owner).collect();
            matching_rules.sort_by(|a, b| a.parent.cmp(&b.parent));
            for rule in matching_rules {
                if decided.insert(rule.parent.clone())
                    && rule.action == ScopeRuleAction::Inherit
                    && rule.parent != *ns
                {
                    out.push(rule.parent.clone());
                }
            }
        }
        out.sort();
        out.dedup();
        out
    }

    /// Resolves effective persisted inherited scopes reachable from `root` via prefix-aware BFS
    /// (bounded by depth 4 and 16 scopes, cycle-safe).
    #[must_use]
    pub fn resolve_inherited_scopes(
        &self,
        root: &Namespace,
        as_of_ms: Option<u64>,
    ) -> Vec<(Namespace, u8)> {
        let latest = self.folded_latest_rules(as_of_ms);
        if latest.is_empty() {
            return Vec::new();
        }
        let mut visited: HashSet<Namespace> = HashSet::new();
        visited.insert(root.clone());
        let mut queue: VecDeque<(Namespace, u8)> = VecDeque::new();
        queue.push_back((root.clone(), 0));
        let mut out: Vec<(Namespace, u8)> = Vec::new();

        while let Some((curr, hop)) = queue.pop_front() {
            if hop >= MAX_SCOPE_INHERIT_DEPTH || out.len() >= MAX_RESOLVED_SCOPES {
                break;
            }
            for parent in Self::direct_inherited_parents_from_folded(&curr, &latest) {
                if visited.insert(parent.clone()) {
                    let next_hop = hop + 1;
                    out.push((parent.clone(), next_hop));
                    if out.len() >= MAX_RESOLVED_SCOPES {
                        break;
                    }
                    queue.push_back((parent, next_hop));
                }
            }
        }
        out.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        out
    }

    /// Returns `true` if adding `child -> inherits -> parent` would introduce a direct,
    /// transitive, or prefix-induced inheritance cycle.
    #[must_use]
    pub fn would_create_scope_cycle(&self, child: &Namespace, parent: &Namespace) -> bool {
        if child == parent || parent.matches_prefix(child) {
            return true;
        }
        let reachable = self.resolve_inherited_scopes(parent, None);
        reachable
            .iter()
            .any(|(ns, _)| child.matches_prefix(ns) || ns.matches_prefix(child))
    }

    /// Lists all active namespaces matching `prefix` (exact or child hierarchy).
    #[must_use]
    pub fn matching_namespaces(&self, prefix: &Namespace) -> Vec<Namespace> {
        let mut list: Vec<Namespace> = self
            .ns_stats
            .iter()
            .filter(|entry| entry.key().matches_prefix(prefix))
            .map(|entry| entry.key().clone())
            .collect();
        list.sort();
        list
    }

    /// Lists all active concrete namespaces matching a layered [`ScopeFilter`].
    #[must_use]
    pub fn matching_namespaces_for_scope(&self, scope: &ScopeFilter) -> Vec<Namespace> {
        let mut list: Vec<Namespace> = self
            .ns_stats
            .iter()
            .filter(|entry| scope.matches(entry.key()))
            .map(|entry| entry.key().clone())
            .collect();
        list.sort();
        list
    }

    #[must_use]
    pub fn namespace_stats(&self, prefix: Option<&Namespace>) -> Vec<NamespaceInfo> {
        self.namespace_stats_with_rollups(prefix).0
    }

    /// Returns `(concrete_namespaces, subtree_rollups)` where `subtree_rollups` aggregates
    /// virtual and non-leaf parent prefix totals across all matching descendants.
    #[must_use]
    pub fn namespace_stats_with_rollups(
        &self,
        prefix: Option<&Namespace>,
    ) -> (Vec<NamespaceInfo>, Vec<NamespaceInfo>) {
        let latest_rules = self.folded_latest_rules(None);
        let all_concrete: Vec<(Namespace, NamespaceInfo)> = self
            .ns_stats
            .iter()
            .map(|entry| {
                let ns = entry.key().clone();
                let inherits = Self::direct_inherited_parents_from_folded(&ns, &latest_rules)
                    .into_iter()
                    .map(|p| p.as_str().to_owned())
                    .collect();
                let info = entry.value().snapshot(&ns, inherits);
                (ns, info)
            })
            .collect();

        let mut concrete: Vec<NamespaceInfo> = all_concrete
            .iter()
            .filter(|(ns, _)| prefix.is_none_or(|p| ns.matches_prefix(p)))
            .map(|(_, info)| info.clone())
            .collect();
        concrete.sort_by(|a, b| a.namespace.cmp(&b.namespace));

        // Build ancestor rollup keys from every concrete namespace with children/ancestors.
        let mut ancestor_set: HashSet<Namespace> = HashSet::new();
        for (ns, _) in &all_concrete {
            for anc in ns.ancestors() {
                if prefix.is_none_or(|p| anc.matches_prefix(p)) {
                    ancestor_set.insert(anc);
                }
            }
        }
        let concrete_map: HashMap<&Namespace, &NamespaceInfo> =
            all_concrete.iter().map(|(ns, info)| (ns, info)).collect();

        let mut rollups: Vec<NamespaceInfo> = ancestor_set
            .into_iter()
            .map(|anc| {
                let direct_entry = concrete_map.get(&anc).copied();
                let mut agg = NamespaceInfo {
                    namespace: anc.as_str().to_owned(),
                    direct_items: direct_entry.map_or(0, |d| d.direct_items),
                    is_virtual: direct_entry.is_none(),
                    inherits: Self::direct_inherited_parents_from_folded(&anc, &latest_rules)
                        .into_iter()
                        .map(|p| p.as_str().to_owned())
                        .collect(),
                    ..NamespaceInfo::default()
                };
                for (ns, info) in &all_concrete {
                    if ns.matches_prefix(&anc) {
                        agg.total_items += info.total_items;
                        agg.active += info.active;
                        agg.verified += info.verified;
                        agg.contested += info.contested;
                        agg.superseded += info.superseded;
                        agg.retracted += info.retracted;
                        agg.resolved += info.resolved;
                        agg.last_created_ms = agg.last_created_ms.max(info.last_created_ms);
                    }
                }
                agg
            })
            .collect();
        rollups.sort_by(|a, b| a.namespace.cmp(&b.namespace));

        (concrete, rollups)
    }
}

#[derive(Debug, Clone)]
struct PendingDoc {
    item: Arc<MemoryItem>,
    term_weights: HashMap<String, f32>,
}

/// Lock-free recent-writes lexical buffer with mini inverted postings index
/// guaranteeing immediate read-your-writes visibility before Tantivy commits segments.
pub struct HotDeltaBuffer {
    docs: DashMap<MemoryId, PendingDoc>,
    postings: DashMap<String, HashSet<MemoryId>>,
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
            docs: DashMap::new(),
            postings: DashMap::new(),
        }
    }

    /// Registers a newly committed KV item in the RAM lexical delta buffer.
    pub fn insert(&self, item: Arc<MemoryItem>) {
        let mut term_weights: HashMap<String, f32> = HashMap::new();

        for tok in tokenize_code_ident(&item.summary) {
            *term_weights.entry(tok).or_insert(0.0) += BOOST_SUMMARY;
        }
        for tok in tokenize_code_ident(&item.body) {
            *term_weights.entry(tok).or_insert(0.0) += BOOST_BODY;
        }
        for tag in &item.tags {
            for tok in tokenize_code_ident(tag) {
                *term_weights.entry(tok).or_insert(0.0) += BOOST_TAGS;
            }
        }
        for r in &item.references {
            for tok in tokenize_code_ident(&r.search_tokens()) {
                *term_weights.entry(tok).or_insert(0.0) += BOOST_REFS;
            }
        }

        let id = item.id;
        for tok in term_weights.keys() {
            self.postings.entry(tok.clone()).or_default().insert(id);
        }

        self.docs.insert(id, PendingDoc { item, term_weights });
    }

    /// Evicts specific committed `MemoryId`s from the delta buffer while preserving newer items.
    pub fn evict_ids(&self, ids: &[MemoryId]) {
        for &id in ids {
            if let Some((_, doc)) = self.docs.remove(&id) {
                for tok in doc.term_weights.keys() {
                    if let Some(mut bucket) = self.postings.get_mut(tok) {
                        bucket.remove(&id);
                    }
                    let _ = self.postings.remove_if(tok, |_, set| set.is_empty());
                }
            }
        }
    }

    #[must_use]
    pub fn pending_len(&self) -> usize {
        self.docs.len()
    }

    /// Searches pending uncommitted docs matching query tokens and metadata filters via mini postings.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn search(
        &self,
        query: &str,
        namespace: Option<&Namespace>,
        include_sub_ns: bool,
        kinds: Option<&[MemoryKind]>,
        tags: Option<&[String]>,
        date_from: Option<u64>,
        date_to: Option<u64>,
    ) -> Vec<(MemoryId, f32)> {
        let scope = match namespace {
            Some(ns) => ScopeFilter::single(ns.clone(), include_sub_ns, false),
            None => ScopeFilter::unscoped(),
        };
        self.search_scoped(query, &scope, kinds, tags, date_from, date_to)
    }

    /// Searches pending uncommitted docs filtered by a layered [`ScopeFilter`].
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn search_scoped(
        &self,
        query: &str,
        scope: &ScopeFilter,
        kinds: Option<&[MemoryKind]>,
        tags: Option<&[String]>,
        date_from: Option<u64>,
        date_to: Option<u64>,
    ) -> Vec<(MemoryId, f32)> {
        let q_tokens = tokenize_code_ident(query);
        if q_tokens.is_empty() || self.docs.is_empty() {
            return Vec::new();
        }
        let unique_tokens: HashSet<&str> = q_tokens.iter().map(String::as_str).collect();

        let mut candidate_ids = HashSet::new();
        for tok in &unique_tokens {
            if let Some(bucket) = self.postings.get(*tok) {
                candidate_ids.extend(bucket.iter().copied());
            }
        }
        if candidate_ids.is_empty() {
            return Vec::new();
        }

        let norm_tags: Vec<String> = tags
            .map(|ts| {
                ts.iter()
                    .map(|t| t.trim().to_ascii_lowercase())
                    .filter(|t| !t.is_empty())
                    .collect()
            })
            .unwrap_or_default();

        let mut hits = Vec::new();
        for id in candidate_ids {
            let Some(doc) = self.docs.get(&id) else {
                continue;
            };
            let item = &doc.item;
            if !scope.matches(&item.namespace) {
                continue;
            }
            if let Some(ks) = kinds
                && !ks.contains(&item.kind)
            {
                continue;
            }
            if !norm_tags.is_empty()
                && !norm_tags
                    .iter()
                    .all(|req| item.tags.iter().any(|t| t == req))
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
                if let Some(w) = doc.term_weights.get(*tok) {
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
