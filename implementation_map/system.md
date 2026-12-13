# `mindex` — System Architecture & Cross-Cutting Design

> Authoritative system-level architecture specification. See [`index.md`](index.md) for the workspace roadmap and module specs [`01`](01-memory-model-and-systematic.md)–[`05`](05-mcp-v2-api-and-agent-capture.md) for per-subsystem details.

---

## 1. Context & Boundaries

### Purpose & Problem Solved
`mindex` is a local-first, append-only associative memory engine and MCP v2.x server designed for coding agents and local developer tooling. It preserves cross-session architectural decisions, debugging traces, code-symbol associations, and epistemic status (verified, contested, superseded, retracted, resolved) with predictable sub-millisecond reads and strict context-window budgets—without external database daemons or embedding-model dependencies.

### Actors & Entrypoints
- **MCP Clients** (IDE assistants, CLI agents) communicating via JSON-RPC over `stdio` or Streamable HTTP (`axum 0.8.9`) using `rmcp 3.10.0` (MCP `2026-07-28`, backward-compatible with `2025-11-25`).
- **CLI Operators** invoking `mindex` subcommands (`stdio`, `serve`, `inspect`, `export`, `import`, `rebuild-fts`, `scope`).
- **Peer `mindex` Processes** sharing the same data directory (`resolve_data_dir`, including `./.mindex` CWD auto-detection) via the transparent Unix Domain Socket (UDS) auto-broker (`mindex.lock` / `mindex.sock` in `mindex-mcp`).

### System & Storage Boundaries
- **Authoritative Local Store:** Embedded `SurrealKV 1.4.0` holding append-only primary memory items (`0x01`), edge assertions (`0x02`), scope-inheritance rules (`0x0B`), and composite secondary indexes inside `<data_dir>`.
- **Derived Lexical Store:** Embedded `Tantivy 0.27.0` BM25 index synced asynchronously via the persistent `0x0C` (`PREFIX_FTS_PENDING`) outbox and rebuildable at any time from `SurrealKV`.
- **Ephemeral Hot Memory:** Sharded-`RwLock` (`DashMap`) in-process `HotGraphCache` (graph adjacency, `EdgeKind::Scopes` qualifier rationales, recent ref peers, exact/SimHash + cross-scope advisory dedup sets, per-namespace stats & rollups, folded effective scope-inheritance rules) and `HotDeltaBuffer` (recent uncommitted lexical postings for immediate read-your-writes).

### Trust & Security Boundaries
- **Ingress Content Guardrails:** All drafts, edge assertions, metadata (`session_id`, `agent`, `rationale`), and imported records pass structural bounds checking, NUL-byte validation, and `RegexSet` secret detection (`scan_secrets`) before persistence.
- **No Unbounded Inline Blobs:** Heavy artifacts (files, commits, URLs, symbols) are stored as typed `RefTarget` pointers rather than full inline payloads.
- **Transport Hygiene:** In `stdio` MCP mode, `stdout` is strictly reserved for MCP JSON-RPC frames; all structured diagnostics route through `tracing` to `stderr`. HTTP transport enforces loopback `Host`/`Origin` validation and confines JSONL snapshots strictly inside `<data_dir>/snapshots/`.
- **Compile-Time Safety Guarantees:** Workspace lints set `unsafe_code = "forbid"`, deny `clippy::unwrap_used`, `clippy::expect_used`, `clippy::panic`, and `clippy::todo`, and enforce `cargo::unused_dependencies`.

### Explicit Non-Goals
- Multi-host distributed consensus or remote database replication.
- Neural dense-vector / ANN embedding storage or GPU inference.
- In-place `UPDATE` / `DELETE` semantics on persisted memories or edges.
- General-purpose large binary/document object storage.

---

## 2. Design Insights & Core Invariants

1. **Strict Immutability (Append-Only Epistemics & Scope Rules):**
   Persisted `MemoryItem` (`0x01`), `EdgeAssertion` (`0x02`), and `ScopeRule` (`0x0B`) records are never mutated or deleted in place. Corrections, contradictions, confirmations, merges, splits, resolutions, retractions, and scope inheritance/uninheritance assertions are written as new timestamped ULID records (`EffectiveState` and effective scope inheritance are folded deterministically at query time).
   *Why:* Preserves full decision and scope lineage, enables deterministic `as_of` temporal queries, and eliminates read-modify-write locking.

2. **Conflict-Free Composite Keyspace (`MemoryId` ULID Suffix):**
   Every primary record and secondary index key (`0x01`–`0x08`, `0x0B`, `0x0C`) ends with a unique monotonic 128-bit `MemoryId` (ULID).
   *Why:* Concurrent writers generate lexicographically distinct keys and commit in `SurrealKV` without write-write contention on shared mutable buckets.

3. **Context-Window Discipline:**
   `MemoryDraft` / `MemoryItem` enforce compact summaries (`MAX_SUMMARY_BYTES`), bounded bodies (`MAX_BODY_BYTES`, with `SOFT_BODY_BYTES` advisory warnings at the MCP boundary), capped tags and references, and token-budgeted `MemoryCard` packing via `estimate_tokens`.
   *Why:* Prevents memory recall from exhausting agent prompt context windows.

4. **Read-First Performance & Bounded-Lag Consistency:**
   Read paths open lock-free `SurrealKV` snapshots and query lock-free RAM structures (`HotGraphCache`, `HotDeltaBuffer`) without blocking on background Tantivy writers or compaction. Newly persisted items become immediately searchable in `HotDeltaBuffer` and are evicted individually via `evict_ids(&committed_ids)` once Tantivy commits the batch and prunes `0x0C`.

---

## 3. High-Level Components & Topology

Dependency flow is strictly acyclic (`mindex-core` at the base, `mindex-mcp` at the edge):

```mermaid
flowchart LR
    Clients["MCP Clients (stdio / HTTP)"] --> Mcp["mindex-mcp (Server, Broker, CLI)"]
    Peers["Peer mindex Processes"] -->|"UDS (.sock / LinesCodec)"| Mcp
    Mcp --> Query["mindex-query (QueryEngine, Spreading Activation, Packer)"]
    Mcp --> Store["mindex-store (MemoryStore, Caches, FTS)"]
    Query --> Store
    Query --> Core["mindex-core (Types, Epistemics, Guardrails)"]
    Store --> Core
    Store --> KV["SurrealKV 1.4.0 (0x01..0x0C)"]
    Store --> FTS["Tantivy 0.27.0 (Derived BM25)"]
```

| Crate | Primary Responsibility | Must NOT Do (Seam Rule) | Spec |
| :--- | :--- | :--- | :--- |
| `mindex-core` | Domain types (`MemoryId`, `MemoryItem`, `EdgeAssertion`, `RefTarget`), epistemic folding (`EffectiveState`), tokenization, SimHash, `RegexSet` secret scanner, validation & boosts | No filesystem, storage engine, async runtime, or transport dependencies | [`01-memory-model-and-systematic.md`](01-memory-model-and-systematic.md) |
| `mindex-store` | `SurrealKV` backend, conflict-free key encoding, `postcard` codecs, `HotGraphCache`, `HotDeltaBuffer`, `FtsIndex` outbox pipeline, `export`/`import`/`scrub` | No MCP wire types or query-ranking policy | [`02-storage-engine-and-layout.md`](02-storage-engine-and-layout.md), [`03-concurrency-and-ipc.md`](03-concurrency-and-ipc.md) |
| `mindex-query` | Two-stage lexical + structural seed retrieval, noisy-OR spreading activation, supersession & `as_of` folding, recency/trust ranking, token-budget packing | No direct KV byte encoding or transport concerns | [`04-query-associative-ranking.md`](04-query-associative-ranking.md) |
| `mindex-mcp` | `rmcp 3.10.0` server (7 tools, 5 resource templates + `mindex://stats`, 3 prompts, MRTR, tasks), HTTP `Host`/`Origin` + snapshot guards, UDS auto-broker & failover, CLI runner, benchmarks | No duplicate domain validation or raw KV access | [`05-mcp-v2-api-and-agent-capture.md`](05-mcp-v2-api-and-agent-capture.md) |

### Core Data Flows
- **Write Path (`remember` / `remember_batch`):** Validate draft, metadata bounds & scan secrets (`mindex-core`) -> capture FTS rebuild epoch & acquire `ns`-hash stripe mutex for `CaptureMode::Auto` exact/SimHash deduplication against `HotGraphCache` (plus advisory cross-scope duplicate check against ancestor/inherited scopes and non-canonical namespace root check; offloading duplicate `get` lookups to `spawn_blocking` after dropping the stripe guard) -> commit `0x01`–`0x08` + `0x0C` outbox entries in `SurrealKV` -> insert into `HotGraphCache` and `HotDeltaBuffer` -> return immediately -> background worker commits Tantivy batch on fixed deadline (`50ms` from first pending item or `256` items), evicts committed IDs (`evict_ids`), and prunes `0x0C`.
- **Query Path (`query`):** Build layered `ScopeFilter` from primary `namespace` (`include_sub_namespaces`, `include_ancestors`), persisted `0x0B` `ScopeRule` inheritance (when `use_scope_rules = true`), and explicit `fallback_namespaces` -> push `ScopeFilter`/`kind`/`tags`/`date` (bounded by `as_of`) into lexical (`HotDeltaBuffer` + zero-doc-store fast-field `Tantivy`) and structural index seeds -> scope-bounded BFS noisy-OR spreading activation (default `associate_depth = 1`, `0..=3`; stays inside `ScopeFilter` unless `allow_cross_scope_activation = true`) -> Stage 3 `as_of` + `follow_supersedes` + explicit filter resolution -> specificity-weighted composite scoring (`(0.45*bm25 + 0.30*act + 0.15*rec + 0.10*trust) * scope_weight` / non-lexical `(0.50*act + 0.30*rec + 0.20*trust) * scope_weight`) + cursor filtering -> RAM `MemoryCard` projection (`Cards`, including live incoming `EdgeKind::Scopes` `scope_qualifiers`) or chunked conditional `get_many` / `get_edge_details_many` (`Hybrid`/`Full`) + greedy `max_tokens` packing.

---

## 4. Targets & Quantitative Metrics

| Target | Design Goal | Current Observed | Verification Source |
| :--- | :--- | :--- | :--- |
| Workspace test pass rate | 100% passing, 0 skipped/ignored | 49 passed, 0 failed (`mindex-core` unit: 1, `core_tests`: 12, `store_tests`: 17, `query_tests`: 9, `broker_tests`: 5, `mcp_tests`: 5) — `rustc 1.100.1`, `2026-12-13` | `cargo test --workspace --offline` |
| Static safety & formatting | 0 clippy/cargo warnings (`-D warnings`), 0 fmt diffs | 0 warnings (including `cargo::unused_dependencies`), 0 formatting diffs — `rustc 1.100.1`, `2026-12-13` | `cargo clippy --workspace --all-targets --offline -- -D warnings` & `cargo fmt --all -- --check` |
| Parallel writes (`eventual`, 800 items) | Sub-ms latency & high burst throughput | `19,969.8` / `50,571.1` / `70,990.2` / `78,364.0` ops/s (`1`/`4`/`8`/`16` tasks); `0.09ms` p50 / `0.38ms` p99 (`8` tasks) — `rustc 1.100.1`, `2026-12-12` | `cargo run -p mindex-mcp --example bench --release --offline` |
| Parallel writes (`immediate`, 200 items, 8 tasks) | Sub-ms durable write commit | `75,350.2` ops/s; `0.08ms` p50 / `0.28ms` p99 — `rustc 1.100.1`, `2026-12-12` | `cargo run -p mindex-mcp --example bench --release --offline` |
| Lock-free point lookups (`get`, 1,000 nodes, 20k ops) | Microsecond read latency scaling across tasks | `1,058,273.7` / `2,236,742.7` / `3,944,383.4` / `4,165,494.3` ops/s (`1`/`4`/`8`/`16` tasks); `1.0us` p50 / `2.0us` p99 (`8` tasks) — `rustc 1.100.1`, `2026-12-12` | `cargo run -p mindex-mcp --example bench --release --offline` |
| Hybrid associative queries (BM25 + 2-hop + pack, 1,200 ops) | Single-digit ms associative recall | `799.2` / `2,511.6` / `2,815.0` / `2,422.0` QPS (`1`/`4`/`8`/`16` tasks); `2.68ms` p50 / `3.63ms` p99 (`8` tasks) — `rustc 1.100.1`, `2026-12-12` | `cargo run -p mindex-mcp --example bench --release --offline` |
| Mixed readers + writers (`8` readers / `4` writers) | Non-blocking reads alongside active writes | Readers: `2,055.1` QPS (`3.62ms` p50 / `6.77ms` p99); Writers: `18,357.6` ops/s (`0.10ms` p50 / `1.67ms` p99) — `rustc 1.100.1`, `2026-12-12` | `cargo run -p mindex-mcp --example bench --release --offline` |

---

## 5. Compromises, Trade-offs & Decisions

| Decision | Choice Made | Alternative(s) Rejected | Rationale & Trade-off | Revisit Trigger |
| :--- | :--- | :--- | :--- | :--- |
| Storage split | `SurrealKV 1.4.0` (authoritative KV) + `Tantivy 0.27.0` (derived FTS) | Single SQLite/FTS5 file or external DB daemon | Clean separation between immutable MVCC truth and rebuildable lexical index; single-process locking mitigated by UDS auto-broker. | If cross-host shared writes become a core requirement. |
| Similarity & retrieval | Code-ident tokenizer + 64-bit SimHash + noisy-OR graph activation | Dense vector embeddings + HNSW | Zero model weights, deterministic latency, exact code-symbol matching; trades semantic paraphrase recall for speed and offline predictability. | If users demand local multilingual semantic paraphrase retrieval over prose corpora. |
| Exact dedup locus | In-RAM `HotGraphCache::dedup_exact` protected by 64-stripe `ns`-hash mutex | On-disk `0x09` dedup index | Avoids extra KV index writes while keeping `0x09` unused; relies on full warm-up of exact hashes from `0x01` on `open()`. | If corpora exceed memory comfortable for storing 64-bit hash maps of active items. |
| Multi-process coordination | Automatic UDS owner/client broker in `mindex-mcp` | Failing second processes on SurrealKV lock | Multiple local agents share one directory seamlessly; adds newline-framed JSON IPC overhead when proxying through a peer. | If an underlying storage backend natively supports multi-process shared commits. |
| Record serialization | `postcard` binary encoding inside `SurrealKV`; JSONL for `export`/`import` | Storing raw JSON per KV record | Smaller on-disk footprint and faster decoding; requires `export`/`import` or typed migrations for incompatible schema shifts. | If backwards-incompatible `Wire*` field changes accumulate frequently. |
| Token budgeting | Heuristic `estimate_tokens` | Embedded BPE tokenizer tables | Fast and asset-free; slightly approximates exact model token counts. | If strict per-model token caps within <5% tolerance are needed. |

---

## 6. Cross-Cutting Risks, Failure Modes & Observability

- **Concurrent Delta Eviction Race:** Using a global monotonic `generation` watermark across asynchronous tasks risks prematurely evicting an out-of-order `HotDeltaBuffer` entry if a higher-generation item commits to Tantivy first. *Mitigation:* Track and evict exact committed `MemoryId` batches (`evict_ids(&committed_ids)`).
- **Crash Between KV Commit and Tantivy Commit:** Could leave `Tantivy` behind `SurrealKV`. *Mitigation:* Atomic write of `0x0C` outbox keys alongside primary items; `MemoryStore::open()` replays unpruned `0x0C` keys into `HotDeltaBuffer` + `FtsIndex`.
- **Schema Drift, Missing or Corrupted Derived Index:** Opening an existing data directory with an evolved `Tantivy` schema (`TantivyError::SchemaError`) or a missing/wiped `fts/` directory while `SurrealKV` holds persisted items (`node_count > 0 && fts.num_docs() == 0`) triggers automatic streaming rebuild from `SurrealKV` (`0x01`); operators can also run `rebuild-fts` / `memory_maintain`.
- **Dangling Edges or Secret Leakage via Import / Bugs:** Bad imports or bugs could introduce secrets, malformed bounds, or broken graph links. *Mitigation:* Ingress guardrails (`validate_item_record`, `validate_edge_record`, `scan_secrets`) and full-snapshot `MemoryStore::scrub()` auditing secrets, structural validity, self-relations, and dangling endpoints.
- **Process Lock Contention / Owner Crash:** Multiple CLI/MCP clients on the same `<data_dir>` contend on the `SurrealKV` lock. *Mitigation:* `mindex.lock` / `mindex.sock` broker election with client retries and idempotency keys for failover.
- **Observability:** Structured `tracing` diagnostics emitted to `stderr` (never `stdout` in `stdio` mode); live store metrics (item/edge counts, namespace stats, delta buffer sizes) exposed via `memory_maintain` and `mindex://stats`.
