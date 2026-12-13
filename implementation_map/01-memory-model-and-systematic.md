# 01 — Memory Model, References, and Epistemic Systematic

Canonical specification for the `mindex-core` domain model.

---

## 1. Identity & Immutability

- **Identifier (`MemoryId`)**: **ULID** (128-bit: 48-bit UTC millisecond timestamp + 80-bit entropy, generated via a process-local `Mutex<ulid::Generator>` to preserve strict monotonicity within identical milliseconds, encoded as 26-char Crockford Base32, e.g. `01JCH9K8M2P7X...`).
  - Lexicographical string/byte order equals chronological creation order.
  - 26 chars vs 36-char UUID saves ~25–30% ID tokens in LLM context windows.
  - Under the optional `schemars` feature, domain enums (`MemoryKind`, `EdgeKind`, `GitObjKind`, `CaptureMode`, `RefTarget`) derive `JsonSchema` directly and `MemoryId` exposes a `type: string` schema with ULID format description (no JSON Schema regex `pattern` constraint) for zero-duplication MCP schema generation.
- **Timestamp (`created_at`)**: UTC epoch milliseconds (`u64`) embedded directly in the ULID (`edge.created_at_ms = edge.id.timestamp_ms()` for edges).
- **Readonly Invariant & Pre/Post Validation**: Once committed, a `MemoryItem` or `EdgeAssertion` is **strictly immutable**. Updates, corrections, completions, and invalidations append new timestamped records rather than mutating existing ones. `validate_item_structure` validates canonical namespace, non-empty content, and size/tag/reference/metadata bounds (`MAX_SESSION_ID_BYTES = 128`, `MAX_AGENT_BYTES = 128`, rejecting NUL bytes inside `RefTarget` fields; reused by both ingress validation and `scrub()`); `validate_item_record` / `validate_edge_record` add `MAX_RATIONALE_BYTES = 2048` and single-pass `RegexSet` secret checks for persistence/import integrity; and `scrub_item` / `scrub_edge` audit secret leaks (`pem_private_key`, `sk_api_key`, `stripe_key`, `github_pat`, `github_fine_pat`, `gitlab_pat`, `aws_access_key`, `slack_token`, `bearer_jwt` across `summary`, `body`, `tags`, `source.session_id`, `source.agent`, edge `rationale`/`session_id`, and `RefTarget::visit_text_fields`).
- **Allocation-Free Integrity Hashes & Tokenization**: `compute_content_hash` (XXH3-64 over namespace + kind + summary + body), `compute_scope_free_content_hash` (XXH3-64 over kind + summary + body for fast advisory ancestor/inherited duplicate checks), and `compute_simhash_parts` (64-bit token SimHash using an allocation-free stack-buffered ASCII alphanumeric/underscore tokenizer, falling back to `Xxh3` when no tokens match) avoid concatenated temporary allocations; `tokenize_code_ident` is shared across `HotDeltaBuffer`, Tantivy indexing, and `mindex-query` reference-overflow fallback, while `BOOST_*` constants (`BOOST_SUMMARY`, `BOOST_TAGS`, `BOOST_REFS`, `BOOST_BODY`) are shared across `HotDeltaBuffer`, Tantivy indexing, and `mindex-query` fallback scoring.

---

## 2. `MemoryItem` Schema & Context-Window Budget

```rust
pub struct MemoryItem {
    pub id: MemoryId,               // 26-char ULID
    pub created_at_ms: u64,         // Immutable creation timestamp
    pub namespace: Namespace,       // Hierarchical slash-delimited domain (e.g. "repo/mindex/storage")
    pub kind: MemoryKind,           // Semantic category
    pub summary: String,            // Compact recall card text (<= 280 bytes)
    pub body: String,               // Atomic detail payload (soft <= 2048 B, hard <= 8192 B)
    pub tags: Vec<String>,          // Normalized lowercase slugs (<= 16 tags, <= 48 B each)
    pub references: Vec<RefTarget>, // Anchors to memories, git objects, sessions, files, URIs
    pub source: CaptureSource,      // Origin metadata (agent, session_id, auto vs explicit)
    pub content_hash: u64,          // XXH3-64 over normalized (namespace + kind + summary + body)
    pub simhash: u64,               // 64-bit token SimHash for near-duplicate auto-capture detection
}
```

### `MemoryKind` Enumeration
- `Fact`: Verified system/codebase/environment truth.
- `Decision`: Architectural or design choice with rationale and trade-offs.
- `Procedure`: Actionable workflow, command sequence, or runbook step.
- `Pitfall`: Bug root cause, edge case, or "do not do X because Y".
- `Observation`: Tentative runtime finding or hypothesis (lower default trust until corroborated).
- `Task`: Open work item, follow-up, or unresolved question (lifecycle-compatible with `resolves`).
- `SessionDigest`: Compact wrap-up anchor linking a session's outputs.

### Context-Window Bounds
| Field | Soft Target | Hard Limit | Behavior on Exceed |
| :--- | :--- | :--- | :--- |
| `summary` | <= 200 bytes (~50 tokens) | 280 bytes (`MAX_SUMMARY_BYTES`) | Explicit summaries > 280 bytes are rejected (`SummaryTooLong`); omitted summaries auto-derived from `body` clip cleanly to <= 280 bytes |
| `body` | <= 2,048 bytes (`SOFT_BODY_BYTES`, ~500 tokens) | 8,192 bytes (`MAX_BODY_BYTES`, ~2k tokens) | Emit soft warning in MCP `memory_remember` above `SOFT_BODY_BYTES`; reject write above `MAX_BODY_BYTES` with hint to split into atomic memories or attach `RefTarget::GitObject` / `FileSpan` |
| `tags` | 2–6 tags | 16 tags x 48 bytes | Reject invalid/excess tags |
| `references` | 1–5 refs | 32 refs (no NUL bytes) | Reject excess or malformed refs |
| `rationale` / `session_id` / `agent` | concise | `2,048 B` / `128 B` / `128 B` | Reject oversized metadata or embedded secrets |

### Compact Projection (`MemoryCard`)
Queries return `MemoryCard` by default (`id`, `created_at_ms`, `namespace`, `kind`, `effective_state`, `summary`, `tags`, `ref_count`, plus `scope_qualifiers: Vec<String>` populated from live incoming `EdgeKind::Scopes` assertions and optional `body`, `references`, and 1-hop `edges: Vec<EdgeAssertion>` when `detail = Full`), keeping `Cards` projection compact and RAM-served while reserving full `body` and relation payloads for `DetailLevel::Full`, `Hybrid` top-3, or `memory_get`.

### Hierarchical Scopes, Canonical Roots & Append-Only `ScopeRule`
- **`Namespace` Hierarchy Helpers:** `Namespace` exposes `ancestors()` (strict parent path chain nearest-first), `root_segment()`, `depth()`, `matches_prefix()`, `matches_lineage(query, include_children, include_ancestors)`, and `is_canonical_root()` against `Namespace::CANONICAL_ROOTS = ["repo", "user", "host", "lang", "org", "session", "test", "default"]` (used for advisory capture warnings without rejecting non-canonical namespaces).
- **`ScopeFilter` / `ScopeLayer`:** Ordered specificity-weighted scope matcher (`namespace`, `include_children`, `include_ancestors`, `weight`) shared across `mindex-core`, `mindex-store`, and `mindex-query`. Exact/child hits carry full layer weight; upward ancestors decay by `0.85^delta` (floored at `0.55`).
- **Append-Only `ScopeRule`:** Immutable timestamped assertion `{ id: MemoryId, created_at_ms: u64, child: Namespace, parent: Namespace, action: ScopeRuleAction (Inherit | Uninherit), session_id?, rationale? }`. Validated by `build_scope_rule` / `validate_scope_rule_record` (rejects `child == parent`, oversized metadata, and secrets). Effective inheritance folds deterministically by latest `(created_at_ms, id)` per `(child, parent)` at `as_of_ms`; child namespaces inherit rules defined on their path prefixes unless a more specific `Uninherit` overrides them.

---

## 3. Typed External References (`RefTarget`)

Every memory can anchor itself to external entities using canonical normalized variants so reference queries and associative bridges share exact keys:

```rust
pub enum RefTarget {
    Memory { id: MemoryId },
    GitObject {
        repo: Option<String>,       // Normalized remote/repo slug
        kind: GitObjKind,           // Commit | Tree | Blob | Tag | Branch | Diff
        oid: String,                // Lowercase SHA-1/SHA-256 or branch ref
        path: Option<String>,       // Optional repo-relative path
    },
    Session {
        agent: Option<String>,      // e.g. "claude-code", "antigravity", "codex"
        session_id: String,
        step: Option<u64>,
    },
    FileSpan {
        path: String,               // Repo-relative normalized POSIX path
        line_start: Option<u32>,
        line_end: Option<u32>,
    },
    Uri {
        scheme: String,             // https, issue, pr, crate, cargo, etc.
        value: String,
    },
}
```

Normalization rules guarantee `FileSpan("src/./store.rs")` and `FileSpan("src/store.rs")` map to the same canonical lookup key. `GitObject::canonical_index_key()` encodes `{kind}:{oid}@{repo}` when `repo` is present and `{kind}:{oid}` when `repo` is `None`, preventing cross-repository collisions on shared branch names (`branch:main@repo_a` vs `branch:main@repo_b`) while preserving prefix matching on `{kind}:{oid}` and backward compatibility with legacy unqualified keys.

---

## 4. Two-Axis Epistemic & Associative Systematic

Instead of overloaded `extend / cancel / overwrite / prove` mutations, `mindex` models memory evolution as **immutable `EdgeAssertion` records** between `from: MemoryId` and `to: MemoryId`.

An `EdgeAssertion` can be embedded at creation time on a new `MemoryItem` OR created independently via `memory_link` (which receives its own ULID `edge_id`, `created_at_ms`, `session_id`, and `rationale: Option<String>`).

### Axis A: `EdgeKind` Taxonomy

| Category | `EdgeKind` | Replaces / Improves | Semantics |
| :--- | :--- | :--- | :--- |
| **Lifecycle** | `Supersedes` | `overwrite` | `from` replaces `to` as current canonical knowledge; `to` remains readable for audit/history |
| **Lifecycle** | `Retracts` | `cancel` (false/void) | `from` declares `to` erroneous, unsafe, or void without replacing it |
| **Lifecycle** | `Resolves` | `cancel` (completed) | `from` completes/answers an open `Task` or `Observation` (`to`) |
| **Lifecycle** | `Refines` | `extend` | `from` adds detail, edge cases, or constraints while leaving `to` active |
| **Lifecycle** | `Merges` | *(new)* | `from` consolidates multiple fragmented `to` memories into one concise card |
| **Lifecycle** | `SplitsFrom` | *(new)* | `from` extracts an atomic sub-claim from an oversized `to` memory |
| **Epistemic** | `Corroborates` | `prove` | Independent verification (test pass, commit, observation) confirms `to`; increments confidence |
| **Epistemic** | `Contradicts` | *(new)* | Evidence conflicts with `to`; marks `to` as `Contested` unless resolved/retracted |
| **Epistemic** | `Scopes` | *(new)* | Narrows applicability conditions of `to` (e.g., OS, version, environment); surfaced automatically in `MemoryCard.scope_qualifiers` and `MemoryDetail.scope_qualifiers` from live incoming `Scopes` assertions (`rationale` or source `summary`, respecting `as_of`) |
| **Associative** | `DependsOn` | *(new)* | Prerequisite architectural or operational dependency |
| **Associative** | `CausedBy` / `LeadsTo` | *(new)* | Directed causal chain (root cause <-> symptom <-> fix) |
| **Associative** | `RelatesTo` | *(new)* | General semantic/contextual link for spreading activation |

### Axis B: Deterministic `EffectiveState` Fold ($O(1)$ Commutative Accumulation)

Given target memory `M` and incoming edges `E_in(M)` (optionally filtered by `edge.created_at_ms <= as_of`), `EpistemicAccumulator` merges edges incrementally and commutes cleanly regardless of insertion order using `(created_at_ms, edge_id, kind_precedence)` tie-breaking:

1. **Terminal / Override Check (latest decisive lifecycle edge wins):**
   - Compare latest `Retracts`, `Supersedes`, and `Resolves` by `(created_at_ms, edge_id, kind_precedence)` (`Retracts > Supersedes > Resolves`):
     - Latest decisive is `Retracts` -> `EffectiveState::Retracted { by }`.
     - Latest decisive is `Supersedes` -> `EffectiveState::Superseded { by }` (transitive chain follows `Supersedes*` to find living head!).
     - Latest decisive is `Resolves` -> `EffectiveState::Resolved { by }`.
2. **Epistemic Confidence Check (when no decisive lifecycle override applies):**
   - Track `corroborations` and `contradictions` counts alongside latest `(created_at_ms, edge_id)` of `Corroborates` vs `Contradicts`.
   - If `latest_contradicts > latest_corroborates` -> `EffectiveState::Contested { corroborations, contradictions }`.
   - Else if `corroborations > 0` -> `EffectiveState::Verified { corroborations, contradictions }`.
   - Else -> `EffectiveState::Active`.

This guarantees deterministic $O(1)$ state updates in RAM (`HotGraphCache`) and identical historical evaluation at any `as_of` cutoff without ever mutating historical records.
