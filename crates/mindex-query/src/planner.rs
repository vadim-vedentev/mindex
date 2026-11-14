use crate::error::QueryError;
use crate::types::{
    ContextRequest, DetailLevel, MemoryDetail, MemoryQuery, QueryHit, QueryResult, StatusFilter,
};
use chrono::Utc;
use mindex_core::{
    EdgeKind, EffectiveState, MemoryCard, MemoryId, MemoryItem, MemoryKind, RefTarget,
    estimate_tokens,
};
use mindex_store::{CompactNodeMeta, MemoryStore};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

const HOP_DECAY: f32 = 0.55;
const MIN_ACTIVATION: f32 = 0.05;
const MAX_EDGE_FANOUT: usize = 32;
const MAX_REF_PEERS_PER_REF: usize = 8;
const MAX_SUPERSESSION_HOPS: usize = 16;

#[derive(Default)]
struct CandidateSignal {
    bm25_raw: f32,
    bm25_norm: f32,
    activation: f32,
    reasons: Vec<String>,
    supersedes_matched: Vec<MemoryId>,
}

/// Associative query planner executing wait-free / MVCC read operations against `MemoryStore`.
pub struct QueryEngine {
    store: Arc<MemoryStore>,
}

impl QueryEngine {
    #[must_use]
    pub fn new(store: Arc<MemoryStore>) -> Self {
        Self { store }
    }

    #[must_use]
    pub fn store(&self) -> &Arc<MemoryStore> {
        &self.store
    }

    /// Executes keyword, ID-seeded, reference, date, and namespace associative recall.
    pub fn query(&self, q: MemoryQuery) -> Result<QueryResult, QueryError> {
        let limit = q.limit.clamp(1, 50);
        let seed_cap = (limit * 6).max(60);
        let now_ms = q
            .as_of_ms
            .unwrap_or_else(|| Utc::now().timestamp_millis().max(0) as u64);

        let mut signals: HashMap<MemoryId, CandidateSignal> = HashMap::new();
        let has_lexical = q
            .query
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());

        // Stage 1: Seed Candidate Generation
        if let Some(ref query_text) = q.query
            && !query_text.trim().is_empty()
        {
            let lex_hits = self.store.search_lexical(
                query_text,
                q.namespace.as_ref(),
                q.include_sub_namespaces,
                q.kinds.as_deref(),
                q.date_from_ms,
                q.date_to_ms,
                seed_cap,
            )?;
            for (id, raw_score) in lex_hits {
                let norm = raw_score / (raw_score + 2.0);
                let entry = signals.entry(id).or_default();
                entry.bm25_raw = entry.bm25_raw.max(raw_score);
                entry.bm25_norm = entry.bm25_norm.max(norm);
                entry.activation = entry.activation.max(norm);
            }
        }

        if let Some(seed_id) = q.seed_id
            && self.store.hot_graph().contains(seed_id)
        {
            let entry = signals.entry(seed_id).or_default();
            entry.activation = 1.0;
            entry.reasons.push("seed_id".to_owned());
        }

        // Pure filtered seeds when no lexical query is given (or narrow with reference/tag when given).
        if !has_lexical && q.seed_id.is_none() {
            let filter_ids = self.collect_filtered_seeds(&q, seed_cap)?;
            for (idx, id) in filter_ids.into_iter().enumerate() {
                let base = 1.0 - (idx as f32 / (seed_cap as f32 + 1.0)) * 0.4;
                let entry = signals.entry(id).or_default();
                entry.activation = entry.activation.max(base);
            }
        } else if has_lexical {
            // If reference or tags are also specified alongside lexical query, verify/boost matching ref seeds.
            if let Some(ref ref_q) = q.reference {
                let ref_ids: HashSet<MemoryId> = self
                    .store
                    .scan_by_reference(ref_q.kind, &ref_q.value, seed_cap)?
                    .into_iter()
                    .collect();
                signals.retain(|id, _| ref_ids.contains(id));
                for id in ref_ids {
                    if let Some(meta) = self.store.node_meta(id)
                        && self.matches_non_ref_filters(&meta, &q, true)
                    {
                        signals.entry(id).or_default().activation =
                            signals.get(&id).map_or(0.45, |s| s.activation);
                    }
                }
            }
        }

        // Stage 2: Associative Spreading Activation
        let depth = q.associate_depth.min(3);
        if depth > 0 && !signals.is_empty() {
            self.spread_activation(&mut signals, depth, q.as_of_ms);
        }

        // Stage 3: Supersession Resolution & Filtering
        let resolved = self.resolve_and_filter(signals, &q)?;
        let total_candidates = resolved.len();

        // Stage 4: Hybrid Ranking
        let mut ranked: Vec<(MemoryId, f32, CandidateSignal)> = resolved
            .into_iter()
            .filter_map(|(id, sig)| {
                let meta = self.store.node_meta(id)?;
                let state = self.store.effective_state(id, q.as_of_ms);
                let recency = compute_recency_decay(now_ms, meta.created_at_ms, meta.kind);
                let trust = state.trust_score(meta.user_demanded);

                let score = if has_lexical {
                    0.45 * sig.bm25_norm + 0.30 * sig.activation + 0.15 * recency + 0.10 * trust
                } else {
                    0.50 * sig.activation + 0.30 * recency + 0.20 * trust
                };
                Some((id, score, sig))
            })
            .collect();

        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| b.0.cmp(&a.0)));

        // Stage 5: Fetch MVCC Payloads & Context-Window Greedy Token Packing
        let fetch_ids: Vec<MemoryId> = ranked
            .iter()
            .take(limit * 2)
            .map(|(id, _, _)| *id)
            .collect();
        let fetched = self.store.get_many(&fetch_ids)?;
        let item_map: HashMap<MemoryId, (MemoryItem, EffectiveState)> = fetched
            .into_iter()
            .map(|(item, _)| {
                let state = self.store.effective_state(item.id, q.as_of_ms);
                (item.id, (item, state))
            })
            .collect();

        let mut hits = Vec::new();
        let mut used_tokens = 0_usize;
        let mut truncated = false;
        let max_tokens = q.max_tokens;

        for (rank_idx, (id, score, sig)) in ranked.into_iter().enumerate() {
            if hits.len() >= limit {
                truncated = true;
                break;
            }
            let Some((item, state)) = item_map.get(&id) else {
                continue;
            };
            let include_body = match q.detail {
                DetailLevel::Cards => false,
                DetailLevel::Full => true,
                DetailLevel::Hybrid => rank_idx < 3,
            };

            let card = build_card(item, state.clone(), include_body);
            let card_tokens = estimate_card_tokens(&card);

            if let Some(budget) = max_tokens {
                if budget == 0 {
                    truncated = true;
                    break;
                }
                if !hits.is_empty() && used_tokens + card_tokens > budget {
                    truncated = true;
                    break;
                }
            }

            used_tokens += card_tokens;
            hits.push(QueryHit {
                card,
                score,
                bm25_score: sig.bm25_raw,
                activation_score: sig.activation,
                association_reasons: sig.reasons,
                supersedes_matched: sig.supersedes_matched,
            });
        }

        if !truncated && total_candidates > hits.len() {
            truncated = true;
        }

        Ok(QueryResult {
            hits,
            total_candidates,
            estimated_tokens: used_tokens,
            truncated,
        })
    }

    /// Direct ID fetch with optional relations, supersession lineage, and associative neighbors.
    pub fn get_memories(
        &self,
        ids: &[MemoryId],
        include_relations: bool,
        include_history: bool,
        follow_supersedes: bool,
        as_of_ms: Option<u64>,
        neighbor_depth: u8,
    ) -> Result<Vec<MemoryDetail>, QueryError> {
        let mut resolved_ids = Vec::with_capacity(ids.len());
        let mut seen = HashSet::new();

        for &id in ids {
            let final_id = if follow_supersedes {
                self.walk_supersedes_head(id, as_of_ms)
            } else {
                id
            };
            if seen.insert(final_id) {
                resolved_ids.push(final_id);
            }
        }

        let items = self.store.get_many(&resolved_ids)?;
        let mut out = Vec::with_capacity(items.len());

        for (item, _) in items {
            if as_of_ms.is_some_and(|cutoff| item.created_at_ms > cutoff) {
                continue;
            }
            let effective_state = self.store.effective_state(item.id, as_of_ms);
            let edges = if include_relations {
                self.store
                    .get_edge_details(item.id)?
                    .into_iter()
                    .filter(|e| as_of_ms.is_none_or(|cutoff| e.created_at_ms <= cutoff))
                    .collect()
            } else {
                Vec::new()
            };

            let history_chain = if include_history {
                self.collect_supersession_history(item.id, as_of_ms)
            } else {
                Vec::new()
            };

            let neighbors = if neighbor_depth > 0 {
                let mut neigh_q = MemoryQuery {
                    seed_id: Some(item.id),
                    associate_depth: neighbor_depth.min(2),
                    limit: 8,
                    max_tokens: Some(900),
                    as_of_ms,
                    status_filter: StatusFilter::ActiveOnly,
                    ..MemoryQuery::default()
                };
                neigh_q.follow_supersedes = true;
                self.query(neigh_q)?
                    .hits
                    .into_iter()
                    .filter(|h| h.card.id != item.id)
                    .collect()
            } else {
                Vec::new()
            };

            out.push(MemoryDetail {
                item,
                effective_state,
                edges,
                history_chain,
                neighbors,
            });
        }
        Ok(out)
    }

    /// Curates a deduplicated, token-budgeted context bundle for session start or turn priming.
    pub fn context_bundle(&self, req: ContextRequest) -> Result<QueryResult, QueryError> {
        let budget = if req.max_tokens == 0 {
            1800
        } else {
            req.max_tokens
        };
        let mut combined: HashMap<MemoryId, (f32, Vec<String>)> = HashMap::new();

        // 1. Task hint associative query
        if let Some(ref hint) = req.task_hint
            && !hint.trim().is_empty()
        {
            let res = self.query(MemoryQuery {
                query: Some(hint.clone()),
                namespace: req.namespace.clone(),
                associate_depth: 1,
                detail: DetailLevel::Cards,
                limit: 12,
                max_tokens: None,
                ..MemoryQuery::default()
            })?;
            for hit in res.hits {
                let entry = combined.entry(hit.card.id).or_insert((0.0, Vec::new()));
                entry.0 = entry.0.max(hit.score + 0.25);
                entry.1.push("task_hint".to_owned());
            }
        }

        // 2. Active files references (prioritizes pitfalls & decisions touching edited files)
        for file_path in &req.active_files {
            let norm = mindex_core::normalize_posix_path(file_path);
            for id in self
                .store
                .scan_by_reference(Some(RefTarget::KIND_FILE_SPAN), &norm, 8)?
            {
                let head = self.walk_supersedes_head(id, None);
                if self.store.effective_state(head, None).is_live() {
                    let entry = combined.entry(head).or_insert((0.0, Vec::new()));
                    entry.0 = entry.0.max(0.85);
                    entry.1.push(format!("active_file:{norm}"));
                }
            }
        }

        // 3. Branch reference
        if let Some(ref branch) = req.git_branch
            && !branch.trim().is_empty()
        {
            let key = format!("branch:{}", branch.trim().to_ascii_lowercase());
            for id in self
                .store
                .scan_by_reference(Some(RefTarget::KIND_GIT_OBJECT), &key, 6)?
            {
                let head = self.walk_supersedes_head(id, None);
                if self.store.effective_state(head, None).is_live() {
                    let entry = combined.entry(head).or_insert((0.0, Vec::new()));
                    entry.0 = entry.0.max(0.75);
                    entry.1.push(format!("branch:{branch}"));
                }
            }
        }

        // 4. Namespace recent decisions / pitfalls / open tasks
        if let Some(ref ns) = req.namespace {
            for id in self.store.scan_by_namespace(ns, true, None, None, 20)? {
                let head = self.walk_supersedes_head(id, None);
                if let Some(meta) = self.store.node_meta(head)
                    && self.store.effective_state(head, None).is_live()
                {
                    let kind_bonus = match meta.kind {
                        MemoryKind::Pitfall | MemoryKind::Decision => 0.70,
                        MemoryKind::Task => 0.65,
                        MemoryKind::Fact | MemoryKind::Procedure => 0.55,
                        MemoryKind::Observation | MemoryKind::SessionDigest => 0.35,
                    };
                    let entry = combined.entry(head).or_insert((0.0, Vec::new()));
                    entry.0 = entry.0.max(kind_bonus);
                    entry.1.push(format!("namespace:{}", ns.as_str()));
                }
            }
        }

        // 5. Recent session memories if session_id supplied
        if let Some(ref sid) = req.session_id {
            for id in self
                .store
                .scan_by_reference(Some(RefTarget::KIND_SESSION), sid, 8)?
            {
                let head = self.walk_supersedes_head(id, None);
                if self.store.effective_state(head, None).is_live() {
                    let entry = combined.entry(head).or_insert((0.0, Vec::new()));
                    entry.0 = entry.0.max(0.60);
                    entry.1.push("current_session".to_owned());
                }
            }
        }

        let mut ranked: Vec<(MemoryId, f32, Vec<String>)> = combined
            .into_iter()
            .map(|(id, (s, reasons))| (id, s, reasons))
            .collect();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| b.0.cmp(&a.0)));

        let total_candidates = ranked.len();
        let fetch_ids: Vec<MemoryId> = ranked.iter().take(40).map(|(id, _, _)| *id).collect();
        let fetched = self.store.get_many(&fetch_ids)?;
        let item_map: HashMap<MemoryId, (MemoryItem, EffectiveState)> = fetched
            .into_iter()
            .map(|(item, state)| (item.id, (item, state)))
            .collect();

        let mut hits = Vec::new();
        let mut used_tokens = 0_usize;
        let mut truncated = false;

        for (id, score, reasons) in ranked {
            let Some((item, state)) = item_map.get(&id) else {
                continue;
            };
            let card = build_card(item, state.clone(), false);
            let card_tokens = estimate_card_tokens(&card);
            if !hits.is_empty() && used_tokens + card_tokens > budget {
                truncated = true;
                break;
            }
            used_tokens += card_tokens;
            hits.push(QueryHit {
                card,
                score,
                bm25_score: 0.0,
                activation_score: score,
                association_reasons: reasons,
                supersedes_matched: Vec::new(),
            });
        }

        Ok(QueryResult {
            hits,
            total_candidates,
            estimated_tokens: used_tokens,
            truncated,
        })
    }

    fn collect_filtered_seeds(
        &self,
        q: &MemoryQuery,
        seed_cap: usize,
    ) -> Result<Vec<MemoryId>, QueryError> {
        let raw_ids = if let Some(ref ref_q) = q.reference {
            self.store
                .scan_by_reference(ref_q.kind, &ref_q.value, seed_cap * 2)?
        } else if let Some(first_tag) = q.tags.first() {
            self.store.scan_by_tag(first_tag, seed_cap * 2)?
        } else if let Some(ref ns) = q.namespace {
            self.store.scan_by_namespace(
                ns,
                q.include_sub_namespaces,
                q.date_from_ms,
                q.date_to_ms,
                seed_cap * 2,
            )?
        } else {
            self.store
                .scan_by_date(q.date_from_ms, q.date_to_ms, seed_cap * 2)?
        };

        let mut out = Vec::new();
        for id in raw_ids {
            if let Some(meta) = self.store.node_meta(id)
                && self.matches_non_ref_filters(&meta, q, false)
            {
                out.push(id);
                if out.len() >= seed_cap {
                    break;
                }
            }
        }
        Ok(out)
    }

    fn spread_activation(
        &self,
        signals: &mut HashMap<MemoryId, CandidateSignal>,
        depth: u8,
        as_of_ms: Option<u64>,
    ) {
        let mut frontier: Vec<(MemoryId, f32)> = signals
            .iter()
            .map(|(id, s)| (*id, s.activation))
            .collect();
        frontier.sort_by(|a, b| b.1.total_cmp(&a.1));
        frontier.truncate(64);

        for hop in 1..=depth {
            let mut next_frontier_map: HashMap<MemoryId, f32> = HashMap::new();

            for (u, act_u) in frontier {
                if act_u < MIN_ACTIVATION {
                    continue;
                }

                // Typed graph edges (both outbound & inbound)
                let mut edges = Vec::new();
                edges.extend_from_slice(&self.store.edges_out(u));
                edges.extend_from_slice(&self.store.edges_in(u));
                edges.retain(|e| as_of_ms.is_none_or(|c| e.created_at_ms <= c));
                edges.sort_by(|a, b| {
                    b.kind
                        .activation_weight()
                        .total_cmp(&a.kind.activation_weight())
                });
                edges.truncate(MAX_EDGE_FANOUT);

                for edge in edges {
                    let transmitted = (act_u * HOP_DECAY * edge.kind.activation_weight()).min(1.0);
                    if transmitted >= MIN_ACTIVATION {
                        let entry = signals.entry(edge.peer).or_default();
                        if transmitted > entry.activation {
                            entry.activation = transmitted;
                        }
                        let reason = format!("{hop}-hop {} via {u}", edge.kind.as_str());
                        if entry.reasons.len() < 4 && !entry.reasons.contains(&reason) {
                            entry.reasons.push(reason);
                        }
                        next_frontier_map
                            .entry(edge.peer)
                            .and_modify(|v| *v = v.max(transmitted))
                            .or_insert(transmitted);
                    }
                }

                // Shared external-reference associative bridges
                for (peer, ref_target) in self
                    .store
                    .shared_reference_peers(u, MAX_REF_PEERS_PER_REF)
                {
                    if let Some(meta) = self.store.node_meta(peer)
                        && as_of_ms.is_some_and(|c| meta.created_at_ms > c)
                    {
                        continue;
                    }
                    let transmitted =
                        (act_u * HOP_DECAY * ref_target.shared_bridge_weight()).min(1.0);
                    if transmitted >= MIN_ACTIVATION {
                        let entry = signals.entry(peer).or_default();
                        if transmitted > entry.activation {
                            entry.activation = transmitted;
                        }
                        let reason = format!("shared ref ({})", ref_target.search_tokens());
                        if entry.reasons.len() < 4 && !entry.reasons.contains(&reason) {
                            entry.reasons.push(reason);
                        }
                        next_frontier_map
                            .entry(peer)
                            .and_modify(|v| *v = v.max(transmitted))
                            .or_insert(transmitted);
                    }
                }
            }

            let mut next_frontier: Vec<(MemoryId, f32)> = next_frontier_map.into_iter().collect();
            next_frontier.sort_by(|a, b| b.1.total_cmp(&a.1));
            next_frontier.truncate(64);
            frontier = next_frontier;
            if frontier.is_empty() {
                break;
            }
        }
    }

    fn resolve_and_filter(
        &self,
        signals: HashMap<MemoryId, CandidateSignal>,
        q: &MemoryQuery,
    ) -> Result<HashMap<MemoryId, CandidateSignal>, QueryError> {
        let mut resolved: HashMap<MemoryId, CandidateSignal> = HashMap::new();
        let ref_whitelist: Option<HashSet<MemoryId>> = if let Some(ref ref_q) = q.reference {
            if q.seed_id.is_some() {
                Some(
                    self.store
                        .scan_by_reference(ref_q.kind, &ref_q.value, 500)?
                        .into_iter()
                        .collect(),
                )
            } else {
                None
            }
        } else {
            None
        };

        for (id, sig) in signals {
            let Some(meta) = self.store.node_meta(id) else {
                continue;
            };
            if q.as_of_ms.is_some_and(|c| meta.created_at_ms > c) {
                continue;
            }
            let state = self.store.effective_state(id, q.as_of_ms);

            let (target_id, replaced_from) = if q.follow_supersedes
                && matches!(state, EffectiveState::Superseded { .. })
            {
                let head = self.walk_supersedes_head(id, q.as_of_ms);
                if head != id {
                    (head, Some(id))
                } else {
                    (id, None)
                }
            } else {
                (id, None)
            };

            let Some(target_meta) = self.store.node_meta(target_id) else {
                continue;
            };
            if q.as_of_ms.is_some_and(|c| target_meta.created_at_ms > c) {
                continue;
            }

            // When expanding from `seed_id`, allow associative neighbors even across namespaces
            // unless explicit filters restrict them; always keep direct `seed_id` filter check lenient.
            let is_seed = q.seed_id == Some(target_id);
            if !is_seed && q.seed_id.is_none() && !self.matches_non_ref_filters(&target_meta, q, false)
            {
                continue;
            }
            if let Some(ref wl) = ref_whitelist
                && !is_seed
                && !wl.contains(&target_id)
            {
                continue;
            }

            let target_state = self.store.effective_state(target_id, q.as_of_ms);
            let status_ok = match q.status_filter {
                StatusFilter::ActiveOnly => target_state.is_live(),
                StatusFilter::IncludeInactive => true,
                StatusFilter::ContestedOnly => target_state.is_contested(),
                StatusFilter::TasksOpen => {
                    target_meta.kind == MemoryKind::Task && target_state.is_live()
                }
            };
            if !status_ok {
                continue;
            }

            let entry = resolved.entry(target_id).or_default();
            entry.bm25_raw = entry.bm25_raw.max(sig.bm25_raw);
            entry.bm25_norm = entry.bm25_norm.max(sig.bm25_norm);
            entry.activation = entry.activation.max(sig.activation);
            for r in sig.reasons {
                if entry.reasons.len() < 4 && !entry.reasons.contains(&r) {
                    entry.reasons.push(r);
                }
            }
            if let Some(old_id) = replaced_from
                && !entry.supersedes_matched.contains(&old_id)
            {
                entry.supersedes_matched.push(old_id);
            }
            for old_id in sig.supersedes_matched {
                if !entry.supersedes_matched.contains(&old_id) {
                    entry.supersedes_matched.push(old_id);
                }
            }
        }

        Ok(resolved)
    }

    fn matches_non_ref_filters(
        &self,
        meta: &CompactNodeMeta,
        q: &MemoryQuery,
        skip_ns_kind_date: bool,
    ) -> bool {
        if !skip_ns_kind_date {
            if let Some(ref ns) = q.namespace {
                let ns_ok = if q.include_sub_namespaces {
                    meta.namespace.matches_prefix(ns)
                } else {
                    &meta.namespace == ns
                };
                if !ns_ok {
                    return false;
                }
            }
            if let Some(ref ks) = q.kinds
                && !ks.contains(&meta.kind)
            {
                return false;
            }
            if q.date_from_ms.is_some_and(|f| meta.created_at_ms < f) {
                return false;
            }
            if q.date_to_ms.is_some_and(|t| meta.created_at_ms > t) {
                return false;
            }
        }
        if !q.tags.is_empty() {
            for required_tag in &q.tags {
                let norm = required_tag.trim().to_ascii_lowercase();
                if !meta.tags.iter().any(|t| t == &norm) {
                    return false;
                }
            }
        }
        true
    }

    fn walk_supersedes_head(&self, start: MemoryId, as_of_ms: Option<u64>) -> MemoryId {
        let mut curr = start;
        let mut visited = HashSet::new();
        visited.insert(curr);
        for _ in 0..MAX_SUPERSESSION_HOPS {
            match self.store.effective_state(curr, as_of_ms) {
                EffectiveState::Superseded { by } if visited.insert(by) => {
                    curr = by;
                }
                _ => break,
            }
        }
        curr
    }

    fn collect_supersession_history(
        &self,
        head: MemoryId,
        as_of_ms: Option<u64>,
    ) -> Vec<MemoryId> {
        let mut chain = vec![head];
        let mut visited = HashSet::new();
        visited.insert(head);
        let mut curr = head;
        for _ in 0..MAX_SUPERSESSION_HOPS {
            let out_edges = self.store.edges_out(curr);
            let prev = out_edges
                .iter()
                .filter(|e| {
                    e.kind == EdgeKind::Supersedes
                        && as_of_ms.is_none_or(|c| e.created_at_ms <= c)
                })
                .map(|e| e.peer)
                .find(|p| visited.insert(*p));
            match prev {
                Some(p) => {
                    chain.push(p);
                    curr = p;
                }
                None => break,
            }
        }
        chain
    }
}

fn build_card(item: &MemoryItem, state: EffectiveState, include_body: bool) -> MemoryCard {
    MemoryCard {
        id: item.id,
        created_at_ms: item.created_at_ms,
        namespace: item.namespace.clone(),
        kind: item.kind,
        effective_state: state,
        summary: item.summary.clone(),
        tags: item.tags.clone(),
        ref_count: item.references.len(),
        body: if include_body && !item.body.is_empty() {
            Some(item.body.clone())
        } else {
            None
        },
        references: if include_body {
            item.references.clone()
        } else {
            Vec::new()
        },
    }
}

fn estimate_card_tokens(card: &MemoryCard) -> usize {
    let base_overhead = 25_usize;
    let text_bytes = card.summary.len()
        + card.namespace.as_str().len()
        + card.tags.iter().map(String::len).sum::<usize>()
        + card.body.as_ref().map_or(0, String::len)
        + card.references.len() * 24;
    base_overhead + estimate_tokens(text_bytes)
}

fn compute_recency_decay(now_ms: u64, created_ms: u64, kind: MemoryKind) -> f32 {
    let delta_days = now_ms.saturating_sub(created_ms) as f32 / 86_400_000.0;
    let half_life_days = match kind {
        MemoryKind::Fact | MemoryKind::Decision | MemoryKind::Procedure => 60.0_f32,
        MemoryKind::Pitfall | MemoryKind::Task => 45.0_f32,
        MemoryKind::Observation | MemoryKind::SessionDigest => 21.0_f32,
    };
    (-std::f32::consts::LN_2 * (delta_days / half_life_days)).exp()
}
