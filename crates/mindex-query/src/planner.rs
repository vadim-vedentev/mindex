use crate::error::QueryError;
use crate::types::{
    ContextRequest, DetailLevel, MemoryDetail, MemoryQuery, QueryHit, QueryResult, RefQuery,
    StatusFilter,
};
use chrono::Utc;
use mindex_core::{
    BOOST_BODY, BOOST_REFS, BOOST_SUMMARY, BOOST_TAGS, EdgeAssertion, EdgeKind, EffectiveState,
    MemoryCard, MemoryId, MemoryItem, MemoryKind, Namespace, RefTarget, ScopeFilter, ScopeLayer,
    estimate_tokens, normalize_posix_path, tokenize_code_ident,
};
use mindex_store::{CompactNodeMeta, KvBackend, MemoryStore, RefMatchMode, SurrealKvBackend};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::Arc;

const HOP_DECAY: f32 = 0.55;
const MIN_ACTIVATION: f32 = 0.05;
const MAX_EDGE_FANOUT: usize = 32;
const MAX_REF_PEERS_PER_REF: usize = 8;
const MAX_SUPERSESSION_HOPS: usize = 16;
const FULL_FETCH_CHUNK: usize = 8;

#[derive(Default)]
struct CandidateSignal {
    bm25_raw: f32,
    bm25_norm: f32,
    activation: f32,
    reasons: Vec<String>,
    supersedes_matched: Vec<MemoryId>,
}

/// Associative query planner executing wait-free / MVCC read operations against `MemoryStore`.
pub struct QueryEngine<B: KvBackend = SurrealKvBackend> {
    store: Arc<MemoryStore<B>>,
}

impl<B: KvBackend> QueryEngine<B> {
    #[must_use]
    pub fn new(store: Arc<MemoryStore<B>>) -> Self {
        Self { store }
    }

    #[must_use]
    pub fn store(&self) -> &Arc<MemoryStore<B>> {
        &self.store
    }

    fn build_scope_filter(
        &self,
        primary: Option<&Namespace>,
        include_children: bool,
        include_ancestors: bool,
        fallback_namespaces: &[Namespace],
        use_scope_rules: bool,
        as_of_ms: Option<u64>,
    ) -> ScopeFilter {
        if primary.is_none() && fallback_namespaces.is_empty() {
            return ScopeFilter::unscoped();
        }
        let mut layers: Vec<ScopeLayer> = Vec::new();
        let mut push_layer = |ns: Namespace, inc_ch: bool, inc_anc: bool, weight: f32| {
            if let Some(existing) = layers.iter_mut().find(|l| {
                l.namespace == ns && l.include_children == inc_ch && l.include_ancestors == inc_anc
            }) {
                existing.weight = existing.weight.max(weight);
            } else {
                layers.push(ScopeLayer {
                    namespace: ns,
                    include_children: inc_ch,
                    include_ancestors: inc_anc,
                    weight,
                });
            }
        };

        if let Some(ns) = primary {
            push_layer(ns.clone(), include_children, include_ancestors, 1.0);
            if use_scope_rules {
                for (parent_ns, hop) in self.store.resolve_inherited_scopes(ns, as_of_ms) {
                    let w = (0.85_f32.powi(i32::from(hop.min(4)))).max(0.55);
                    push_layer(parent_ns, true, false, w);
                }
            }
        }

        for (idx, fb) in fallback_namespaces.iter().enumerate() {
            let base_w = (0.85_f32.powi(((idx + 1).min(3)) as i32)).max(0.55);
            push_layer(fb.clone(), true, false, base_w);
            if use_scope_rules {
                for (parent_ns, hop) in self.store.resolve_inherited_scopes(fb, as_of_ms) {
                    let w = (base_w * 0.85_f32.powi(i32::from(hop.min(3)))).max(0.55);
                    push_layer(parent_ns, true, false, w);
                }
            }
        }

        ScopeFilter { layers }
    }

    /// Executes keyword, ID-seeded, reference, date, and layered-namespace associative recall.
    pub fn query(&self, q: MemoryQuery) -> Result<QueryResult, QueryError> {
        let cursor_bound = q.cursor.as_deref().map(decode_cursor).transpose()?;

        let limit = q.limit.clamp(1, 50);
        let seed_cap = (limit * 6).max(60);
        let effective_date_to = match (q.date_to_ms, q.as_of_ms) {
            (Some(d), Some(a)) => Some(d.min(a)),
            (d, a) => d.or(a),
        };
        let now_ms = cursor_bound
            .as_ref()
            .map(|(_, _, c_now)| *c_now)
            .or(q.as_of_ms)
            .unwrap_or_else(|| Utc::now().timestamp_millis().max(0) as u64);

        let scope = self.build_scope_filter(
            q.namespace.as_ref(),
            q.include_sub_namespaces,
            q.include_ancestors,
            &q.fallback_namespaces,
            q.use_scope_rules,
            q.as_of_ms,
        );
        let active_scope = (!scope.is_unscoped()).then_some(&scope);

        let mut signals: HashMap<MemoryId, CandidateSignal> = HashMap::new();
        let mut precomputed_ref_set: Option<HashSet<MemoryId>> = None;
        let has_lexical = q.query.as_deref().is_some_and(|s| !s.trim().is_empty());

        // Stage 1: Seed Candidate Generation
        if let Some(ref query_text) = q.query
            && !query_text.trim().is_empty()
        {
            let tag_filter = (!q.tags.is_empty()).then_some(q.tags.as_slice());
            let lex_cap = if q.reference.is_some() {
                (seed_cap * 16).max(1000)
            } else {
                seed_cap
            };
            let lex_hits = self.store.search_lexical_scoped(
                query_text,
                &scope,
                q.kinds.as_deref(),
                tag_filter,
                q.date_from_ms,
                effective_date_to,
                lex_cap,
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
            && let Some(meta) = self.store.node_meta(seed_id)
            && q.as_of_ms.is_none_or(|c| meta.created_at_ms <= c)
        {
            let entry = signals.entry(seed_id).or_default();
            entry.activation = 1.0;
            entry.reasons.push("seed_id".to_owned());
        }

        // Pure filtered seeds when no lexical query is given, or filter lexical seeds by reference.
        if !has_lexical && q.seed_id.is_none() {
            let filter_ids =
                self.collect_filtered_seeds(&q, &scope, effective_date_to, seed_cap)?;
            for (idx, id) in filter_ids.into_iter().enumerate() {
                let base = 1.0 - (idx as f32 / (seed_cap as f32 + 1.0)) * 0.4;
                let entry = signals.entry(id).or_default();
                entry.activation = entry.activation.max(base);
            }
        } else if has_lexical && let Some(ref ref_q) = q.reference {
            let ref_val = normalize_ref_query_value(ref_q);
            let ref_ids = self.store.scan_by_reference_scoped(
                ref_q.kind,
                &ref_val,
                ref_q.match_mode,
                (seed_cap * 16).max(1000),
                active_scope,
            )?;
            let ref_set: HashSet<MemoryId> = ref_ids.iter().copied().collect();
            signals.retain(|id, _| q.seed_id == Some(*id) || ref_set.contains(id));

            // If global lexical top-K was flooded by non-reference docs, evaluate remaining ref_ids directly.
            if signals.len() < limit
                && let Some(ref query_text) = q.query
            {
                let q_tokens: HashSet<String> = mindex_core::tokenize_code_ident(query_text)
                    .into_iter()
                    .collect();
                if !q_tokens.is_empty() {
                    let missing: Vec<MemoryId> = ref_ids
                        .into_iter()
                        .filter(|id| {
                            !signals.contains_key(id)
                                && self.store.node_meta(*id).is_some_and(|m| {
                                    q.as_of_ms.is_none_or(|c| m.created_at_ms <= c)
                                        && self.matches_non_ref_filters(&m, &q, &scope, false)
                                })
                        })
                        .take(500)
                        .collect();
                    if !missing.is_empty() {
                        for (item, _) in self.store.get_many(&missing)? {
                            let summary_hits =
                                count_token_hits(std::iter::once(item.summary.as_str()), &q_tokens);
                            let tag_hits =
                                count_token_hits(item.tags.iter().map(String::as_str), &q_tokens);
                            let ref_tokens: Vec<String> = item
                                .references
                                .iter()
                                .map(RefTarget::search_tokens)
                                .collect();
                            let ref_hits =
                                count_token_hits(ref_tokens.iter().map(String::as_str), &q_tokens);
                            let body_hits =
                                count_token_hits(std::iter::once(item.body.as_str()), &q_tokens);
                            let weighted = summary_hits * BOOST_SUMMARY
                                + tag_hits * BOOST_TAGS
                                + ref_hits * BOOST_REFS
                                + body_hits * BOOST_BODY;
                            if weighted > 0.0 {
                                let norm = weighted / (weighted + 2.0);
                                let entry = signals.entry(item.id).or_default();
                                entry.bm25_raw = entry.bm25_raw.max(weighted);
                                entry.bm25_norm = entry.bm25_norm.max(norm);
                                entry.activation = entry.activation.max(norm);
                            }
                        }
                    }
                }
            }
            precomputed_ref_set = Some(ref_set);
        }

        // Stage 2: Scope-Bounded Associative Spreading Activation
        let depth = q.associate_depth.min(3);
        if depth > 0 && !signals.is_empty() {
            let traversal_scope = (!q.allow_cross_scope_activation)
                .then_some(&scope)
                .filter(|s| !s.is_unscoped());
            self.spread_activation(&mut signals, depth, q.as_of_ms, traversal_scope);
        }

        // Stage 3: Supersession Resolution & Filtering
        let resolved = self.resolve_and_filter(signals, &q, &scope, precomputed_ref_set)?;
        let total_candidates = resolved.len();

        // Stage 4: Specificity-Weighted Hybrid Ranking
        let mut ranked: Vec<(MemoryId, f32, CandidateSignal)> = resolved
            .into_iter()
            .filter_map(|(id, sig)| {
                let meta = self.store.node_meta(id)?;
                let state = self.store.effective_state(id, q.as_of_ms);
                let recency = compute_recency_decay(now_ms, meta.created_at_ms, meta.kind);
                let trust = state.trust_score(meta.user_demanded);

                let base_score = if has_lexical {
                    0.45 * sig.bm25_norm + 0.30 * sig.activation + 0.15 * recency + 0.10 * trust
                } else {
                    0.50 * sig.activation + 0.30 * recency + 0.20 * trust
                };
                let scope_weight = if q.seed_id == Some(id) && !scope.matches(&meta.namespace) {
                    1.0
                } else {
                    scope.specificity_weight(&meta.namespace)
                };
                Some((id, base_score * scope_weight, sig))
            })
            .collect();

        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| b.0.cmp(&a.0)));

        if let Some((c_score, c_id, _)) = cursor_bound {
            ranked.retain(|(id, score, _)| {
                matches!(score.total_cmp(&c_score), Ordering::Less)
                    || (matches!(score.total_cmp(&c_score), Ordering::Equal) && *id < c_id)
            });
        }
        let remaining_candidates = ranked.len();

        // Stage 5: Card-Fast Projection / Conditional MVCC Fetch + Context-Window Greedy Token Packing
        let mut hits = Vec::new();
        let mut used_tokens = 0_usize;
        let mut truncated = false;
        let max_tokens = q.max_tokens;
        let mut last_emitted: Option<(f32, MemoryId)> = None;

        if matches!(max_tokens, Some(0)) {
            return Ok(QueryResult {
                hits,
                total_candidates,
                estimated_tokens: 0,
                truncated: remaining_candidates > 0,
                next_cursor: None,
            });
        }

        let hybrid_ids: Vec<MemoryId> = match q.detail {
            DetailLevel::Hybrid => ranked
                .iter()
                .take(3.min(limit))
                .map(|(id, _, _)| *id)
                .collect(),
            DetailLevel::Cards | DetailLevel::Full => Vec::new(),
        };

        let mut item_map: HashMap<MemoryId, MemoryItem> = if hybrid_ids.is_empty() {
            HashMap::new()
        } else {
            self.store
                .get_many(&hybrid_ids)?
                .into_iter()
                .map(|(item, _)| (item.id, item))
                .collect()
        };
        let mut edge_map: HashMap<MemoryId, Vec<EdgeAssertion>> = HashMap::new();
        let mut full_fetched_up_to = 0_usize;

        for rank_idx in 0..ranked.len() {
            if hits.len() >= limit {
                truncated = true;
                break;
            }

            if matches!(q.detail, DetailLevel::Full) && rank_idx >= full_fetched_up_to {
                let remaining_slots = limit.saturating_sub(hits.len());
                let chunk_len = remaining_slots.clamp(1, FULL_FETCH_CHUNK);
                let end = (rank_idx + chunk_len).min(ranked.len());
                let chunk_ids: Vec<MemoryId> = ranked[rank_idx..end]
                    .iter()
                    .map(|(cid, _, _)| *cid)
                    .collect();
                item_map = self
                    .store
                    .get_many(&chunk_ids)?
                    .into_iter()
                    .map(|(item, _)| (item.id, item))
                    .collect();
                edge_map = self.store.get_edge_details_many(&chunk_ids)?;
                full_fetched_up_to = end;
            }

            let (id, score, ref mut sig) = ranked[rank_idx];
            let card = match q.detail {
                DetailLevel::Cards => {
                    let Some(c) = self.store.card(id, q.as_of_ms) else {
                        continue;
                    };
                    c
                }
                DetailLevel::Hybrid if rank_idx >= 3 => {
                    let Some(c) = self.store.card(id, q.as_of_ms) else {
                        continue;
                    };
                    c
                }
                DetailLevel::Hybrid => {
                    let Some(item) = item_map.get(&id) else {
                        continue;
                    };
                    let state = self.store.effective_state(id, q.as_of_ms);
                    let qualifiers = self.store.scope_qualifiers(id, q.as_of_ms);
                    build_card(item, state, qualifiers, true, Vec::new())
                }
                DetailLevel::Full => {
                    let Some(item) = item_map.get(&id) else {
                        continue;
                    };
                    let state = self.store.effective_state(id, q.as_of_ms);
                    let qualifiers = self.store.scope_qualifiers(id, q.as_of_ms);
                    let edges = edge_map
                        .get(&id)
                        .map(|all| {
                            all.iter()
                                .filter(|e| q.as_of_ms.is_none_or(|c| e.created_at_ms <= c))
                                .cloned()
                                .collect()
                        })
                        .unwrap_or_default();
                    build_card(item, state, qualifiers, true, edges)
                }
            };

            let card_tokens = estimate_card_tokens(&card);
            if let Some(budget) = max_tokens
                && !hits.is_empty()
                && used_tokens + card_tokens > budget
            {
                truncated = true;
                break;
            }

            used_tokens += card_tokens;
            last_emitted = Some((score, id));
            hits.push(QueryHit {
                card,
                score,
                bm25_score: sig.bm25_raw,
                activation_score: sig.activation,
                association_reasons: std::mem::take(&mut sig.reasons),
                supersedes_matched: std::mem::take(&mut sig.supersedes_matched),
            });
        }

        if !truncated && remaining_candidates > hits.len() {
            truncated = true;
        }
        let next_cursor = if truncated && !hits.is_empty() && hits.len() < remaining_candidates {
            last_emitted.map(|(s, id)| encode_cursor(s, id, now_ms))
        } else {
            None
        };

        Ok(QueryResult {
            hits,
            total_candidates,
            estimated_tokens: used_tokens,
            truncated,
            next_cursor,
        })
    }

    /// Direct ID fetch sharing MVCC read snapshots with optional relations, lineage, and scoped neighbors.
    pub fn get_memories(
        &self,
        ids: &[MemoryId],
        include_relations: bool,
        include_history: bool,
        follow_supersedes: bool,
        as_of_ms: Option<u64>,
        neighbor_depth: u8,
    ) -> Result<Vec<MemoryDetail>, QueryError> {
        self.get_memories_with_options(
            ids,
            include_relations,
            include_history,
            follow_supersedes,
            as_of_ms,
            neighbor_depth,
            false,
        )
    }

    /// Direct ID fetch sharing MVCC read snapshots with configurable neighbor scope isolation.
    #[allow(clippy::too_many_arguments)]
    pub fn get_memories_with_options(
        &self,
        ids: &[MemoryId],
        include_relations: bool,
        include_history: bool,
        follow_supersedes: bool,
        as_of_ms: Option<u64>,
        neighbor_depth: u8,
        cross_scope_neighbors: bool,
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
        let item_ids: Vec<MemoryId> = items.iter().map(|(it, _)| it.id).collect();
        let mut edges_by_id = if include_relations && !item_ids.is_empty() {
            self.store.get_edge_details_many(&item_ids)?
        } else {
            HashMap::new()
        };

        let mut out = Vec::with_capacity(items.len());
        for (item, _) in items {
            if as_of_ms.is_some_and(|cutoff| item.created_at_ms > cutoff) {
                continue;
            }
            let effective_state = self.store.effective_state(item.id, as_of_ms);
            let scope_qualifiers = self.store.scope_qualifiers(item.id, as_of_ms);
            let edges = if include_relations {
                edges_by_id
                    .remove(&item.id)
                    .unwrap_or_default()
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
                let neigh_q = MemoryQuery {
                    seed_id: Some(item.id),
                    namespace: (!cross_scope_neighbors).then(|| item.namespace.clone()),
                    include_sub_namespaces: true,
                    include_ancestors: !cross_scope_neighbors,
                    use_scope_rules: !cross_scope_neighbors,
                    allow_cross_scope_activation: cross_scope_neighbors,
                    associate_depth: neighbor_depth.min(2),
                    limit: 8,
                    max_tokens: Some(900),
                    as_of_ms,
                    status_filter: StatusFilter::ActiveOnly,
                    follow_supersedes: true,
                    ..MemoryQuery::default()
                };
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
                scope_qualifiers,
                edges,
                history_chain,
                neighbors,
            });
        }
        Ok(out)
    }

    /// Curates a deduplicated, token-budgeted context bundle across layered scopes for session priming.
    pub fn context_bundle(&self, req: ContextRequest) -> Result<QueryResult, QueryError> {
        let budget = if req.max_tokens == 0 {
            1800
        } else {
            req.max_tokens
        };
        let scope = self.build_scope_filter(
            req.namespace.as_ref(),
            true,
            req.include_ancestors,
            &req.fallback_namespaces,
            req.use_scope_rules,
            None,
        );
        let active_scope = (!scope.is_unscoped()).then_some(&scope);
        let mut combined: HashMap<MemoryId, (f32, Vec<String>)> = HashMap::new();

        // 1. Task hint associative query (honors primary + ancestors + scope rules + fallbacks)
        if let Some(ref hint) = req.task_hint
            && !hint.trim().is_empty()
        {
            let res = self.query(MemoryQuery {
                query: Some(hint.clone()),
                namespace: req.namespace.clone(),
                include_sub_namespaces: true,
                include_ancestors: req.include_ancestors,
                fallback_namespaces: req.fallback_namespaces.clone(),
                use_scope_rules: req.use_scope_rules,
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

        // 2. Active files references (exact normalized path match, scoped before truncation)
        for file_path in &req.active_files {
            let norm = mindex_core::normalize_posix_path(file_path);
            for id in self.store.scan_by_reference_scoped(
                Some(RefTarget::KIND_FILE_SPAN),
                &norm,
                RefMatchMode::Exact,
                12,
                active_scope,
            )? {
                let head = self.walk_supersedes_head(id, None);
                if let Some(weight) = self.accept_context_candidate(head, &scope) {
                    let bonus = (0.85 + self.verified_bonus(head)) * weight;
                    let entry = combined.entry(head).or_insert((0.0, Vec::new()));
                    entry.0 = entry.0.max(bonus);
                    let reason = format!("active_file:{norm}");
                    if !entry.1.contains(&reason) {
                        entry.1.push(reason);
                    }
                }
            }
        }

        // 3. Branch reference (matches both `branch:{name}` and repo-qualified `branch:{name}@*`,
        // scoped before truncation to prevent cross-repo starvation)
        if let Some(ref branch) = req.git_branch
            && !branch.trim().is_empty()
        {
            for id in self.store.scan_git_branch_scoped(branch, 8, active_scope)? {
                let head = self.walk_supersedes_head(id, None);
                if let Some(weight) = self.accept_context_candidate(head, &scope) {
                    let bonus = (0.75 + self.verified_bonus(head)) * weight;
                    let entry = combined.entry(head).or_insert((0.0, Vec::new()));
                    entry.0 = entry.0.max(bonus);
                    let reason = format!("branch:{branch}");
                    if !entry.1.contains(&reason) {
                        entry.1.push(reason);
                    }
                }
            }
        }

        // 4. Scoped recent decisions / pitfalls / open tasks across primary + ancestors + fallbacks
        if !scope.is_unscoped() {
            let mut open_tasks_added = 0_usize;
            for id in self.store.scan_by_scope(&scope, None, None, 60)? {
                let head = self.walk_supersedes_head(id, None);
                if let Some(meta) = self.store.node_meta(head)
                    && scope.matches(&meta.namespace)
                    && self.store.effective_state(head, None).is_live()
                {
                    let is_task = meta.kind == MemoryKind::Task;
                    if is_task {
                        open_tasks_added += 1;
                    }
                    let kind_bonus = match meta.kind {
                        MemoryKind::Pitfall | MemoryKind::Decision => 0.70,
                        MemoryKind::Task => 0.68,
                        MemoryKind::Fact | MemoryKind::Procedure => 0.55,
                        MemoryKind::Observation | MemoryKind::SessionDigest => 0.35,
                    };
                    if combined.len() >= 24 && !is_task && kind_bonus < 0.55 {
                        continue;
                    }
                    let bonus = (kind_bonus + self.verified_bonus(head))
                        * scope.specificity_weight(&meta.namespace);
                    let entry = combined.entry(head).or_insert((0.0, Vec::new()));
                    entry.0 = entry.0.max(bonus);
                    let reason = if is_task {
                        format!("open_task:{}", meta.namespace.as_str())
                    } else {
                        format!("namespace:{}", meta.namespace.as_str())
                    };
                    if !entry.1.contains(&reason) {
                        entry.1.push(reason);
                    }
                    if open_tasks_added >= 10 && combined.len() >= 30 {
                        break;
                    }
                }
            }
        }

        // 5. Recent session memories if session_id supplied (exact match, scoped before truncation)
        if let Some(ref sid) = req.session_id {
            for id in self.store.scan_by_reference_scoped(
                Some(RefTarget::KIND_SESSION),
                sid,
                RefMatchMode::Exact,
                12,
                active_scope,
            )? {
                let head = self.walk_supersedes_head(id, None);
                if let Some(weight) = self.accept_context_candidate(head, &scope) {
                    let bonus = (0.60 + self.verified_bonus(head)) * weight;
                    let entry = combined.entry(head).or_insert((0.0, Vec::new()));
                    entry.0 = entry.0.max(bonus);
                    let reason = "current_session".to_owned();
                    if !entry.1.contains(&reason) {
                        entry.1.push(reason);
                    }
                }
            }
        }

        let mut ranked: Vec<(MemoryId, f32, Vec<String>)> = combined
            .into_iter()
            .map(|(id, (s, reasons))| (id, s, reasons))
            .collect();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| b.0.cmp(&a.0)));

        let total_candidates = ranked.len();
        let mut hits = Vec::new();
        let mut used_tokens = 0_usize;
        let mut truncated = false;

        for (id, score, reasons) in ranked {
            let Some(card) = self.store.card(id, None) else {
                continue;
            };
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

        if !truncated && total_candidates > hits.len() {
            truncated = true;
        }

        Ok(QueryResult {
            hits,
            total_candidates,
            estimated_tokens: used_tokens,
            truncated,
            next_cursor: None,
        })
    }

    fn accept_context_candidate(&self, id: MemoryId, scope: &ScopeFilter) -> Option<f32> {
        let meta = self.store.node_meta(id)?;
        if !scope.matches(&meta.namespace) {
            return None;
        }
        if !self.store.effective_state(id, None).is_live() {
            return None;
        }
        Some(scope.specificity_weight(&meta.namespace))
    }

    fn verified_bonus(&self, id: MemoryId) -> f32 {
        match self.store.effective_state(id, None) {
            EffectiveState::Verified { corroborations, .. } => {
                0.10 + 0.03 * (corroborations.min(3) as f32)
            }
            _ => 0.0,
        }
    }

    fn collect_filtered_seeds(
        &self,
        q: &MemoryQuery,
        scope: &ScopeFilter,
        effective_date_to: Option<u64>,
        seed_cap: usize,
    ) -> Result<Vec<MemoryId>, QueryError> {
        let probe = (seed_cap * 8).max(500);
        let active_scope = (!scope.is_unscoped()).then_some(scope);
        let mut out = Vec::new();
        let mut seen = HashSet::new();

        let mut push_filtered = |ids: Vec<MemoryId>| -> bool {
            for id in ids {
                if out.len() >= seed_cap {
                    return true;
                }
                if seen.contains(&id) {
                    continue;
                }
                if let Some(meta) = self.store.node_meta(id)
                    && q.as_of_ms.is_none_or(|c| meta.created_at_ms <= c)
                    && self.matches_non_ref_filters(&meta, q, scope, false)
                {
                    seen.insert(id);
                    out.push(id);
                }
            }
            out.len() >= seed_cap
        };

        if let Some(ref ref_q) = q.reference {
            let ref_val = normalize_ref_query_value(ref_q);
            let ids = self.store.scan_by_reference_scoped(
                ref_q.kind,
                &ref_val,
                ref_q.match_mode,
                probe,
                active_scope,
            )?;
            let _ = push_filtered(ids);
            return Ok(out);
        }

        if let Some(first_tag) = q.tags.iter().map(|t| t.trim()).find(|t| !t.is_empty()) {
            let ids = self.store.scan_by_tag(first_tag, probe)?;
            let saturated = push_filtered(ids);
            if !saturated && !scope.is_unscoped() {
                let ns_ids =
                    self.store
                        .scan_by_scope(scope, q.date_from_ms, effective_date_to, probe)?;
                let _ = push_filtered(ns_ids);
            }
            return Ok(out);
        }

        if !scope.is_unscoped() {
            let ids = self
                .store
                .scan_by_scope(scope, q.date_from_ms, effective_date_to, probe)?;
            let _ = push_filtered(ids);
            return Ok(out);
        }

        let ids = self
            .store
            .scan_by_date(q.date_from_ms, effective_date_to, probe)?;
        let _ = push_filtered(ids);
        Ok(out)
    }

    fn spread_activation(
        &self,
        signals: &mut HashMap<MemoryId, CandidateSignal>,
        depth: u8,
        as_of_ms: Option<u64>,
        traversal_scope: Option<&ScopeFilter>,
    ) {
        let mut frontier: Vec<(MemoryId, f32)> =
            signals.iter().map(|(id, s)| (*id, s.activation)).collect();
        frontier.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
        frontier.truncate(64);

        let mut closed: HashSet<MemoryId> = HashSet::new();

        for hop in 1..=depth {
            let mut next_frontier_map: HashMap<MemoryId, f32> = HashMap::new();

            for (u, act_u) in frontier {
                if act_u < MIN_ACTIVATION || !closed.insert(u) {
                    continue;
                }

                // Typed graph edges (both outbound & inbound), filtered by active scope
                // BEFORE applying MAX_EDGE_FANOUT so foreign scopes cannot crowd out frontiers.
                let mut edges = Vec::new();
                edges.extend_from_slice(&self.store.edges_out(u));
                edges.extend_from_slice(&self.store.edges_in(u));
                edges.retain(|e| {
                    as_of_ms.is_none_or(|c| e.created_at_ms <= c)
                        && traversal_scope.is_none_or(|s| {
                            self.store
                                .node_meta(e.peer)
                                .is_some_and(|m| s.matches(&m.namespace))
                        })
                });
                edges.sort_by(|a, b| {
                    b.kind
                        .activation_weight()
                        .total_cmp(&a.kind.activation_weight())
                        .then_with(|| b.created_at_ms.cmp(&a.created_at_ms))
                        .then_with(|| b.edge_id.cmp(&a.edge_id))
                });
                edges.truncate(MAX_EDGE_FANOUT);

                for edge in edges {
                    if edge.peer == u {
                        continue;
                    }
                    let transmitted = (act_u * HOP_DECAY * edge.kind.activation_weight()).min(1.0);
                    if transmitted >= MIN_ACTIVATION {
                        let entry = signals.entry(edge.peer).or_default();
                        if !closed.contains(&edge.peer) {
                            entry.activation = (entry.activation
                                + transmitted * (1.0 - entry.activation))
                                .min(1.0);
                        } else if transmitted > entry.activation {
                            entry.activation = transmitted;
                        }
                        let reason = format!("{hop}-hop {} via {u}", edge.kind.as_str());
                        if entry.reasons.len() < 4 && !entry.reasons.contains(&reason) {
                            entry.reasons.push(reason);
                        }
                        if !closed.contains(&edge.peer) {
                            next_frontier_map
                                .entry(edge.peer)
                                .and_modify(|v| *v = v.max(transmitted))
                                .or_insert(transmitted);
                        }
                    }
                }

                // Shared external-reference associative bridges (scoped before capping per ref)
                for (peer, ref_target) in self.store.shared_reference_peers_scoped(
                    u,
                    MAX_REF_PEERS_PER_REF,
                    traversal_scope,
                ) {
                    if let Some(meta) = self.store.node_meta(peer)
                        && as_of_ms.is_some_and(|c| meta.created_at_ms > c)
                    {
                        continue;
                    }
                    let transmitted =
                        (act_u * HOP_DECAY * ref_target.shared_bridge_weight()).min(1.0);
                    if transmitted >= MIN_ACTIVATION {
                        let entry = signals.entry(peer).or_default();
                        if !closed.contains(&peer) {
                            entry.activation = (entry.activation
                                + transmitted * (1.0 - entry.activation))
                                .min(1.0);
                        } else if transmitted > entry.activation {
                            entry.activation = transmitted;
                        }
                        let reason = format!("shared ref ({})", ref_target.search_tokens());
                        if entry.reasons.len() < 4 && !entry.reasons.contains(&reason) {
                            entry.reasons.push(reason);
                        }
                        if !closed.contains(&peer) {
                            next_frontier_map
                                .entry(peer)
                                .and_modify(|v| *v = v.max(transmitted))
                                .or_insert(transmitted);
                        }
                    }
                }
            }

            let mut next_frontier: Vec<(MemoryId, f32)> = next_frontier_map.into_iter().collect();
            next_frontier.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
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
        scope: &ScopeFilter,
        precomputed_ref_set: Option<HashSet<MemoryId>>,
    ) -> Result<HashMap<MemoryId, CandidateSignal>, QueryError> {
        let mut resolved: HashMap<MemoryId, CandidateSignal> = HashMap::new();
        let active_scope = (!scope.is_unscoped()).then_some(scope);
        let ref_whitelist: Option<HashSet<MemoryId>> = if let Some(set) = precomputed_ref_set {
            Some(set)
        } else if let Some(ref ref_q) = q.reference {
            let ref_val = normalize_ref_query_value(ref_q);
            Some(
                self.store
                    .scan_by_reference_scoped(
                        ref_q.kind,
                        &ref_val,
                        ref_q.match_mode,
                        1000,
                        active_scope,
                    )?
                    .into_iter()
                    .collect(),
            )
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
                && !matches!(q.status_filter, StatusFilter::IncludeInactive)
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

            // Direct `seed_id` stays allowed even if its namespace differs; neighbors must obey explicit filters.
            let is_seed = q.seed_id == Some(target_id);
            if !is_seed && !self.matches_non_ref_filters(&target_meta, q, scope, false) {
                continue;
            }
            if let Some(ref wl) = ref_whitelist
                && !is_seed
                && !wl.contains(&target_id)
                && replaced_from.is_none_or(|old| !wl.contains(&old))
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
        scope: &ScopeFilter,
        skip_ns_kind_date: bool,
    ) -> bool {
        if !skip_ns_kind_date {
            if !scope.matches(&meta.namespace) {
                return false;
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
                if norm.is_empty() {
                    continue;
                }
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

    /// Breadth-first collection over supersession/merge ancestry DAG starting from `head`.
    fn collect_supersession_history(&self, head: MemoryId, as_of_ms: Option<u64>) -> Vec<MemoryId> {
        let max_nodes = MAX_SUPERSESSION_HOPS * 2;
        let mut chain = vec![head];
        let mut visited = HashSet::new();
        visited.insert(head);
        let mut queue = VecDeque::new();
        queue.push_back(head);

        while let Some(curr) = queue.pop_front() {
            if chain.len() >= max_nodes {
                break;
            }
            let mut out_edges = self.store.edges_out(curr);
            out_edges.sort_by(|a, b| {
                b.created_at_ms
                    .cmp(&a.created_at_ms)
                    .then_with(|| b.edge_id.cmp(&a.edge_id))
            });
            for edge in out_edges {
                if matches!(edge.kind, EdgeKind::Supersedes | EdgeKind::Merges)
                    && as_of_ms.is_none_or(|c| edge.created_at_ms <= c)
                    && visited.insert(edge.peer)
                {
                    chain.push(edge.peer);
                    if chain.len() >= max_nodes {
                        break;
                    }
                    queue.push_back(edge.peer);
                }
            }
        }
        chain
    }
}

fn normalize_ref_query_value(ref_q: &RefQuery) -> String {
    if ref_q.kind == Some(RefTarget::KIND_FILE_SPAN) {
        normalize_posix_path(&ref_q.value)
    } else {
        ref_q.value.trim().to_owned()
    }
}

fn count_token_hits<'a>(
    texts: impl IntoIterator<Item = &'a str>,
    q_tokens: &HashSet<String>,
) -> f32 {
    texts
        .into_iter()
        .flat_map(tokenize_code_ident)
        .filter(|t| q_tokens.contains(t))
        .collect::<HashSet<_>>()
        .len() as f32
}

fn encode_cursor(score: f32, id: MemoryId, now_ms: u64) -> String {
    format!("{:08x}:{id}:{now_ms}", score.to_bits())
}

fn decode_cursor(raw: &str) -> Result<(f32, MemoryId, u64), QueryError> {
    let trimmed = raw.trim();
    let mut parts = trimmed.split(':');
    let Some(bits_hex) = parts.next() else {
        return Err(QueryError::InvalidCursor(raw.to_owned()));
    };
    let Some(id_str) = parts.next() else {
        return Err(QueryError::InvalidCursor(raw.to_owned()));
    };
    let Some(now_str) = parts.next() else {
        return Err(QueryError::InvalidCursor(raw.to_owned()));
    };
    if parts.next().is_some() || bits_hex.len() != 8 {
        return Err(QueryError::InvalidCursor(raw.to_owned()));
    }
    let bits =
        u32::from_str_radix(bits_hex, 16).map_err(|_| QueryError::InvalidCursor(raw.to_owned()))?;
    let score = f32::from_bits(bits);
    if !score.is_finite() {
        return Err(QueryError::InvalidCursor(raw.to_owned()));
    }
    let id = MemoryId::from_str(id_str).map_err(|_| QueryError::InvalidCursor(raw.to_owned()))?;
    let now_ms = now_str
        .parse::<u64>()
        .map_err(|_| QueryError::InvalidCursor(raw.to_owned()))?;
    Ok((score, id, now_ms))
}

fn build_card(
    item: &MemoryItem,
    state: EffectiveState,
    scope_qualifiers: Vec<String>,
    include_body: bool,
    edges: Vec<EdgeAssertion>,
) -> MemoryCard {
    MemoryCard {
        id: item.id,
        created_at_ms: item.created_at_ms,
        namespace: item.namespace.clone(),
        kind: item.kind,
        effective_state: state,
        summary: item.summary.clone(),
        tags: item.tags.clone(),
        ref_count: item.references.len(),
        scope_qualifiers,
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
        edges,
    }
}

fn estimate_card_tokens(card: &MemoryCard) -> usize {
    let base_overhead = 25_usize;
    let text_bytes = card.summary.len()
        + card.namespace.as_str().len()
        + card.tags.iter().map(String::len).sum::<usize>()
        + card.scope_qualifiers.iter().map(String::len).sum::<usize>()
        + card.body.as_ref().map_or(0, String::len)
        + card.references.len() * 24
        + card.edges.len() * 32;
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
