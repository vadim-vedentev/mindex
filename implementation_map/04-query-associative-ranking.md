# 04 — Associative Query Planner, Spreading Activation & Ranking

Canonical specification for `mindex-query` retrieval, filtering, graph expansion, and context-window packing.

---

## 1. Supported Query Shapes

Every query resolves through a single unified `MemoryQuery` pipeline regardless of which primary entry point the client uses:

| Mode | Trigger | Execution Strategy |
| :--- | :--- | :--- |
| **Direct ID Fetch** | `memory_get { id / ids }` | $O(\log N)$ `SurrealKV` snapshot point read + `HotGraphCache` edge/state lookup; optional `follow_supersedes` and `depth` neighbors |
| **ID-Seeded Associative Recall** | `memory_query { seed_id, query: None }` | Seeds spreading activation directly from `seed_id` across typed edges + shared references |
| **Keyword Primary Query** | `memory_query { query: "jwt refresh" }` | Parallel `Tantivy` BM25 + `HotDeltaBuffer` lexical match -> top-$K$ seeds -> spreading activation expansion |
| **Pure Filtered Query** | `memory_query { query: None, reference / namespace / date_from..date_to / kind / tags }` | Direct `SurrealKV` index prefix scans (`0x05ref:`, `0x06ns:`, `0x07date:`, `0x08tag:`) intersected in memory -> optionally expanded associatively |
| **Hybrid Query** | `memory_query { query + filters + associate_depth }` | Lexical candidates filtered by predicates (pre- or post-filter depending on selectivity) + associative neighborhood scoring |

---

## 2. Two-Stage Retrieval & Spreading Activation

### Stage 1: Layered Scope Resolution & Seed Candidate Generation
1. Resolve a layered `ScopeFilter` from `q.namespace` (`include_sub_namespaces`, `include_ancestors`), persisted `0x0B` `ScopeRule` inheritance edges at `as_of_ms` (when `use_scope_rules = true`, default `true`), and explicit `fallback_namespaces`. Compute `effective_date_to = min(date_to_ms, as_of_ms)` so newer records cannot starve historical `as_of` recall. Compute candidate set $C_{\text{lex}}$ from `Tantivy` + `HotDeltaBuffer` when `query` is present, pushing the full multi-layer `ScopeFilter` (`BooleanQuery(Should)` across `namespace_prefix` + ancestor/exact `namespace_exact`), `kind`, exact `tags`, and `[date_from_ms, effective_date_to]` predicates directly into `search_lexical_scoped`.
   - When BOTH `query` AND `reference` are supplied (`has_lexical && reference.is_some()`), normalize `FileSpan` paths, widen the lexical candidate cap, strictly intersect with `scan_by_reference_scoped` (filtering by `ScopeFilter` before truncation and reusing the scanned `ref_set` in Stage 3 so expanded neighbors also obey `reference`), and evaluate uncovered `ref_ids` using `tokenize_code_ident` across `summary`, `tags`, `references`, and `body` weighted by canonical `BOOST_SUMMARY` (`2.5`), `BOOST_TAGS` (`2.0`), `BOOST_REFS` (`1.5`), and `BOOST_BODY` (`1.0`) when global lexical hits are crowded out by noise.
2. If `query` is `None` and `seed_id` is `None`: adaptively probe `collect_filtered_seeds` from the most selective `KvBackend` index (`reference` scoped -> `tags` + `scope` -> `scope` via `scan_by_scope` -> `date`, bounded by `effective_date_to`), verifying all secondary non-reference filters in RAM (`matches_non_ref_filters`, ignoring empty/whitespace tags).
3. If `seed_id` is supplied and existed at `as_of_ms`: inject `(seed_id, activation = 1.0)` directly; discovered neighbors still enforce the resolved `ScopeFilter` and explicit `kind`, `tags`, `date`, and `reference` filters during Stage 2/3.

### Stage 2: Scope-Bounded Associative Spreading Activation (`associate_depth`: default `1`, range `0..=3`)
Starting from normalized initial activations $A_0(u) \in [0, 1]$ on seed nodes, propagate energy through `HotGraphCache` in bounded BFS frontier waves ($d = 1 \dots \text{associate\_depth}$), tracking a `closed` set (never re-queuing closed nodes into `next_frontier`) and breaking recency/weight ties deterministically using timestamp order. When a query is scoped and `allow_cross_scope_activation == false` (default), both typed edge expansion and `shared_reference_peers_scoped` skip out-of-scope peers **before** applying `MAX_EDGE_FANOUT` (`32`), `MAX_REF_PEERS_PER_REF` (`8`), or `frontier.truncate(64)` — preventing cross-namespace frontier crowding, hop-2 bounce-back, and foreign `MemoryId` leakage in `association_reasons`:

$$A_{\text{next}}(v) = 1 - \big(1 - A_{\text{curr}}(v)\big)\big(1 - A_{\text{curr}}(u) \cdot \alpha \cdot w(\text{kind}(u \to v))\big)$$

*(Combining multiple independent paths via bounded noisy-OR aggregation avoids arbitrary clamping loss while capping per-node fanout at 32 highest-weight edges and pruning energy increments below threshold $\tau = 0.05$!)*

**Edge & Bridge Weights $w(\cdot)$ (symmetric over both `edges_out` and `edges_in`, with hop decay $\alpha = 0.55$):**
- `Refines` / `Supersedes` / `Merges`: `0.95`
- `Corroborates` / `Scopes` / `Resolves`: `0.80`
- `CausedBy` / `LeadsTo` / `DependsOn` / `SplitsFrom`: `0.75`
- `Contradicts`: `0.70` *(surfaces conflicting facts purposefully so agents don't miss caveats!)*
- `RelatesTo`: `0.55`
- `Retracts`: `0.25`
- **Implicit Shared-Reference Bridges** (weighted by reference specificity, capped at top 8 co-referenced peers):
  - Shared `Memory`: `0.70`
  - Shared `GitObject` (commit/diff), `FileSpan`, or `Uri`: `0.50`
  - Shared `Session`: `0.35`

Each expanded result records an `AssociationReason` (e.g., `"2-hop caused_by via 01JCH9..."` or `"shared ref (file src/store.rs)"` via `RefTarget::search_tokens`), giving agents transparent explainability!

---

## 3. Supersession Resolution, DAG History & Temporal Evaluation

- **`follow_supersedes: true` (default for active/contested/open queries):**
  - When `status_filter != IncludeInactive` and a matched node $u$ has `EffectiveState::Superseded`, walk outgoing/reverse `Supersedes*` chain (cycle-guarded via visited set) to the living terminal successor $u^*$.
  - Replace/deduplicate $u$ with $u^*$ in primary results while attaching `supersedes_matched: [u.id]` so the agent gets the **current truth** instead of stale advice; `IncludeInactive` preserves historical superseded items un-collapsed for auditability.
- **Ancestry DAG Lineage (`collect_supersession_history`):** Traverses outbound (`edges_out`) `Supersedes` and `Merges` ancestor edges in BFS order (sorted newest edge first, bounded by `MAX_SUPERSESSION_HOPS * 2` with cycle detection) rather than a single-parent linear walk.
- **`status_filter` Defaults:**
  - `active_only` (default): keeps `Active`, `Verified`, and `Contested`; hides `Retracted` and superseded predecessors.
  - `include_inactive`: returns `Superseded`, `Retracted`, and `Resolved` items too.
  - `contested_only` / `tasks_open`: focused filters for agent triage and session wrap-up.
- **Temporal Time-Travel (`as_of: Option<u64>`):**
  - Filters out memories with `created_at_ms > as_of` and recomputes `EffectiveState` + 1-hop `card.edges` using only edges with `created_at_ms <= as_of`.
- **Single-Snapshot Reads (`get_memories`) & Layered Session Context (`context_bundle`):**
  - `QueryEngine<B: KvBackend = SurrealKvBackend>` is generic over `KvBackend`. `get_memories` fetches resolved IDs via batched `get_many`, edges via `get_edge_details_many`, surfaces live `scope_qualifiers` from incoming `EdgeKind::Scopes` edges, and scopes optional `neighbor_depth > 0` lookups to the item's namespace lineage (`include_ancestors: true`, `use_scope_rules: true`) unless `cross_scope_neighbors` is requested.
  - `context_bundle` builds a layered `ScopeFilter` from `req.namespace` (defaulting `include_ancestors = true`, `use_scope_rules = true`) + `req.fallback_namespaces`, performs scope-filtered reference scans **before** capping limits (`RefMatchMode::Exact` for `active_files`/`session_id`, and `Exact("branch:{b}")` + `Prefix("branch:{b}@")` for repo-qualified and legacy `git_branch` refs), scans recent decisions/pitfalls/open tasks across the full resolved scope chain via `scan_by_scope` scaled by `scope.specificity_weight`, boosts `Verified` trust, prioritizes open `Task`s, and accurately reports `truncated`.

---

## 4. Final Ranking Score

For every candidate surviving filters, let $S_{\text{scope}}(m) \in [0.55, 1.0]$ be `ScopeFilter::specificity_weight(m.namespace)` (`1.0` for unscoped, primary namespace, or descendants; `0.85^d` for upward ancestors or inherited/fallback hops):

- **With lexical `query` (`has_lexical == true`):**
  $$\text{Score}(m) = S_{\text{scope}}(m) \cdot \big(0.45 \cdot \text{BM25}_{\text{norm}}(m) + 0.30 \cdot \text{Activation}(m) + 0.15 \cdot \text{Recency}(m) + 0.10 \cdot \text{EpistemicTrust}(m)\big)$$
- **Without lexical `query` (`has_lexical == false`):**
  $$\text{Score}(m) = S_{\text{scope}}(m) \cdot \big(0.50 \cdot \text{Activation}(m) + 0.30 \cdot \text{Recency}(m) + 0.20 \cdot \text{EpistemicTrust}(m)\big)$$

- **$\text{BM25}_{\text{norm}}$**: Saturation normalized (`score / (score + 2.0)`) lexical relevance (`0` if filter-only query).
- **$\text{Activation}$**: Bounded noisy-OR spreading activation energy from Stage 2.
- **$\text{Recency}$**: Exponential half-life decay $\exp(-\ln(2) \cdot \Delta t / H_{\text{half}})$ (`Fact`/`Decision`/`Procedure`: 60d, `Pitfall`/`Task`: 45d, `Observation`/`SessionDigest`: 21d), using the cursor-pinned `now_ms` across paginated pages.
- **$\text{EpistemicTrust}$**: `Active = 0.50`, `Verified = 0.55 + 0.15 * min(corroborations, 3)`, `Contested = 0.25`, `Superseded`/`Resolved = 0.20`, `Retracted = 0.0`, plus `+0.10` when `user_demanded && state.is_live()` (clamped `[0.0, 1.0]`).

---

## 5. Keyset Cursor Pagination & Context-Window Budget Packer

Agents often ask *"give me everything relevant that fits in 1,500 tokens"* or page incrementally through large result sets.

- Token estimator: fast byte heuristic `est_tokens = ceil(bytes / 3.8)` + fixed per-card structural overhead (~25 tokens).
- **Zero-Disk RAM Cards & Greedy Packing Algorithm:**
  1. Sort ranked candidates descending by `(Score, MemoryId)`. If `cursor` is provided, decode `(score_hex, last_id, now_ms)` (returning `QueryError::InvalidCursor` on malformed tokens) and filter strictly after `(score, last_id)` while pinning `now_ms` against clock drift.
  2. Support `detail_level`:
     - `cards` (default): projected directly in RAM via `store.card()` with zero disk reads.
     - `full`: lazily batch-fetches full bodies (`store.get_many()`) and 1-hop `EdgeAssertion`s (`store.get_edge_details_many()`) in bounded chunks (`FULL_FETCH_CHUNK = 8`), halting disk reads as soon as `max_tokens` is reached.
     - `hybrid`: batch-fetches top-3 as `full`, remaining budget packed from RAM `store.card()`.
  3. Pack within `max_tokens` (returning empty hits with `truncated: remaining > 0` if `max_tokens == Some(0)`, or at least the first item otherwise).
  4. Return `{ hits, total_candidates, estimated_tokens, truncated, next_cursor }`.
