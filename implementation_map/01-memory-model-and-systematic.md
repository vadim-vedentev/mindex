# 01 — Memory Model, References, and Epistemic Systematic

Canonical specification for the `mindex-core` domain model.

---

## 1. Identity & Immutability

- **Identifier (`MemoryId`)**: **ULID** (128-bit: 48-bit UTC millisecond timestamp + 80-bit CSPRNG entropy, encoded as 26-char Crockford Base32, e.g. `01JCH9K8M2P7X...`).
  - Lexicographical string/byte order equals chronological creation order.
  - Zero central coordination: concurrent writer threads generate unique IDs independently without lock contention.
  - 26 chars vs 36-char UUID saves ~25–30% ID tokens in LLM context windows.
- **Timestamp (`created_at`)**: UTC epoch milliseconds (`u64`) embedded in the ULID plus optional nanosecond monotonic tie-breaker (`seq: u16`) for strict within-process ordering.
- **Readonly Invariant**: Once committed, a `MemoryItem` or `EdgeAssertion` is **strictly immutable**. Updates, corrections, completions, and invalidations append new timestamped records rather than mutating existing ones.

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
| `summary` | <= 200 bytes (~50 tokens) | 280 bytes | Truncated/rejected with actionable hint |
| `body` | <= 2,048 bytes (~500 tokens) | 8,192 bytes (~2k tokens) | Reject write with hint to split into atomic memories or attach `RefTarget::GitObject` / `FileSpan` |
| `tags` | 2–6 tags | 16 tags x 48 bytes | Reject invalid/excess tags |
| `references` | 1–5 refs | 32 refs | Reject excess refs |

### Compact Projection (`MemoryCard`)
Queries return `MemoryCard` by default (`id`, `created_at_ms`, `namespace`, `kind`, `effective_state`, `summary`, `tags`, `ref_count`, `score`, `activation_path`), reserving full `body` retrieval for `memory_get` or explicit `include_body: true` under token budgets.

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

Normalization rules guarantee `FileSpan("src/./store.rs")` and `FileSpan("src/store.rs")` map to the same canonical lookup key, and git OIDs support unambiguous hex prefix matching (minimum 7 hex chars).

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
| **Epistemic** | `Scopes` | *(new)* | Narrows applicability conditions of `to` (e.g., OS, version, environment) |
| **Associative** | `DependsOn` | *(new)* | Prerequisite architectural or operational dependency |
| **Associative** | `CausedBy` / `LeadsTo` | *(new)* | Directed causal chain (root cause <-> symptom <-> fix) |
| **Associative** | `RelatesTo` | *(new)* | General semantic/contextual link for spreading activation |

### Axis B: Deterministic `EffectiveState` Fold

Given target memory `M` and incoming edges `E_in(M)` sorted chronologically by `edge_id` (optionally filtered by `edge.created_at_ms <= as_of`):

1. **Terminal / Override Check (latest decisive lifecycle edge wins)**:
   - Latest `Retracts` (if newer than any reinstating edge) -> `EffectiveState::Retracted { by }`.
   - Else latest `Supersedes` -> `EffectiveState::Superseded { by }` (transitive chain follows `Supersedes*` to find living head!).
   - Else latest `Resolves` -> `EffectiveState::Resolved { by }`.
2. **Epistemic Confidence Check (when active)**:
   - Count `corroborations` and `contradictions`; inspect timestamps of latest `Corroborates` vs latest `Contradicts`.
   - If `latest_contradicts > latest_corroborates` -> `EffectiveState::Contested { corroborations, contradictions }`.
   - Else if `corroborations > 0` -> `EffectiveState::Verified { corroborations, contradictions }`.
   - Else -> `EffectiveState::Active`.

This guarantees deterministic, lock-free state computation at any point in history (`as_of`) without ever mutating historical records.
