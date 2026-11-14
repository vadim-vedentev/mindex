# 04 — Associative Query Planner, Spreading Activation & Ranking

Canonical specification for `mindex-query` retrieval, filtering, graph expansion, and context-window packing.

---

## 1. Supported Query Shapes

Every query resolves through a single unified `MemoryQuery` pipeline regardless of which primary entry point the client uses:

| Mode | Trigger | Execution Strategy |
| :--- | :--- | :--- |
| **Direct ID Fetch** | `memory_get { id / ids }` | $O(\log N)$ `SurrealKV` snapshot point read + `HotGraphCache` edge/state lookup; optional `follow_supersedes` and `depth` neighbors |
| **ID-Seeded Associative Recall** | `memory_query { id: seed_id, query: None }` | Seeds spreading activation directly from `seed_id` across typed edges + shared references |
| **Keyword Primary Query** | `memory_query { query: "jwt refresh" }` | Parallel `Tantivy` BM25 + `HotDeltaBuffer` lexical match -> top-$K$ seeds -> spreading activation expansion |
| **Pure Filtered Query** | `memory_query { query: None, reference / namespace / date_from..date_to / kind / tags }` | Direct `SurrealKV` index prefix scans (`0x05ref:`, `0x06ns:`, `0x07date:`, `0x08tag:`) intersected in memory -> optionally expanded associatively |
| **Hybrid Query** | `memory_query { query + filters + associate_depth }` | Lexical candidates filtered by predicates (pre- or post-filter depending on selectivity) + associative neighborhood scoring |

---

## 2. Two-Stage Retrieval & Spreading Activation

### Stage 1: Seed Candidate Generation
1. Compute candidate set $C_{\text{lex}}$ (up to `max(limit * 5, 50)` seeds) from `Tantivy` + `HotDeltaBuffer` if `query` is present, applying `namespace` prefix and `date` / `kind` / `tags` / `reference` filters.
2. If `query` is `None`: generate $C_{\text{filter}}$ directly from the most selective `SurrealKV` secondary index prefix (`reference` -> `tag` -> `namespace` -> `date`), ordered newest-first.
3. If `seed_id` is supplied: inject `(seed_id, activation = 1.0)` directly into the activation frontier.

### Stage 2: Associative Spreading Activation (`associate_depth`: default `1`, range `0..=3`)
Starting from normalized initial activations $A_0(u) \in [0, 1]$ on seed nodes, propagate energy through `HotGraphCache` in BFS waves ($d = 1 \dots \text{associate\_depth}$):

$$A_{d}(v) = \max\Big(A_{d-1}(v),\; \sum_{u \to v} A_{d-1}(u) \cdot \alpha \cdot w(\text{kind}(u \to v))\Big)$$

*(Capped at $1.0$ per hop, pruning neighbors below threshold $\tau = 0.05$ and capping fanout at 32 highest-weight edges per node to guarantee bounded latency on hub nodes!)*

**Edge & Bridge Weights $w(\cdot)$ (with decay $\alpha = 0.55$):**
- `Refines` / `Supersedes` (forward): `0.95`
- `Corroborates` / `Scopes` / `Resolves`: `0.80`
- `CausedBy` / `LeadsTo` / `DependsOn`: `0.75`
- `Contradicts`: `0.70` *(surfaces conflicting facts purposefully so agents don't miss caveats!)*
- `RelatesTo`: `0.55`
- **Implicit Shared-Reference Bridges** (weighted by reference specificity, capped at top 8 co-referenced peers):
  - Shared `GitObject` (commit/diff) or `FileSpan`: `0.50`
  - Shared `Session`: `0.35`

Each expanded result records an `AssociationReason` (e.g., `"2-hop via caused_by from 01JCH9..."` or `"shared ref file:src/store.rs"`), giving agents transparent explainability!

---

## 3. Supersession Resolution & Temporal Evaluation

- **`follow_supersedes: true` (default):**
  - If a matched node $u$ has `EffectiveState::Superseded`, walk outgoing/reverse `Supersedes*` chain (cycle-guarded via visited set) to the living terminal successor $u^*$.
  - Replace/deduplicate $u$ with $u^*$ in primary results while attaching `supersedes_matched: [u.id]` so the agent gets the **current truth** instead of stale advice.
- **`status_filter` Defaults:**
  - `active_only` (default): keeps `Active`, `Verified`, and `Contested` (annotated with a prominent `"CONTESTED"` badge!); hides `Retracted` and superseded predecessors (after following to successor).
  - `include_inactive`: returns `Superseded`, `Retracted`, and `Resolved` items too (essential for post-mortems/audits).
  - `contested_only` / `tasks_open`: focused filters for agent triage and session wrap-up.
- **Temporal Time-Travel (`as_of: Option<u64>`):**
  - Filters out memories with `created_at_ms > as_of` and recomputes `EffectiveState` using only edges with `created_at_ms <= as_of`.

---

## 4. Final Ranking Score

For every candidate surviving filters:

$$\text{Score}(m) = 0.45 \cdot \text{BM25}_{\text{norm}}(m) + 0.30 \cdot \text{Activation}(m) + 0.15 \cdot \text{Recency}(m) + 0.10 \cdot \text{EpistemicTrust}(m)$$

- **$\text{BM25}_{\text{norm}}$**: Min-max / saturation normalized (`score / (score + k)`) lexical relevance (`0` if filter-only query).
- **$\text{Activation}$**: Spreading activation energy from Stage 2.
- **$\text{Recency}$**: Exponential half-life decay $\exp(-\ln(2) \cdot \Delta t / H_{\text{half}})$ with default half-life $H_{\text{half}} = 30\text{ days}$ (configurable; `Fact`/`Decision` decay slower than `Observation`).
- **$\text{EpistemicTrust}$**: Base `0.5` + `0.15 * min(corroborations, 3)` + `0.10` if `user_demanded`; `-0.25` if `Contested`.

---

## 5. Context-Window Budget Packer

Agents often ask *"give me everything relevant that fits in 1,500 tokens"*.

- Token estimator: fast byte/char heuristic `est_tokens = ceil(bytes / 3.8)` + fixed per-card structural overhead (~25 tokens).
- **Greedy Packing Algorithm:**
  1. Sort ranked candidates descending by `Score`.
  2. Iterate candidates: check `used_tokens + item_tokens <= max_tokens` (always returning at least the top-1 card even if `max_tokens` is tight, unless `max_tokens == 0`).
  3. Support `detail_level`:
     - `cards` (default): only `MemoryCard` metadata + `summary` (~60–110 tokens/item -> ~15 memories fit in 1.5k tokens!).
     - `full`: includes full `body` + references + 1-hop edges.
     - `hybrid`: top-3 results returned as `full`, remaining budget packed with `cards`!
  4. Return `{ items, total_candidates, truncated, next_cursor, estimated_tokens }`.
