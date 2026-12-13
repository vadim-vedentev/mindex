# 02 — Local Storage Engine & Keyspace Layout

Canonical specification for `mindex-store` persistence, indexing, and crash recovery.

---

## 1. Open-Source Engine Selection Rationale

`mindex` separates **durable structured/graph storage** from **inverted full-text lexical indexing**, using two pure-Rust open-source engines:

1. **Primary Source of Truth: `SurrealKV` (`1.4.0` via `surrealkv ^1.0`, Apache-2.0, pure Rust)**
   - **Why selected:**
     - **MVCC Snapshot Isolation:** Readers pin an atomic sequence number and read immutable SSTables + lock-free radix-tree (`vart`) memtables with zero read locks.
     - **Non-Blocking Parallel Writes:** Uses a concurrent adaptive radix-tree memtable in a fixed arena + lock-free commit ring buffer with Optimistic Concurrency Control (OCC) and group-commit WAL batching.
     - **Value Separation & Integrity:** Optional WiscKey-style separation for payloads >1 KiB, CRC32 block/WAL checksums, zero C/C++ build dependencies.
   - **Alternative Evaluated (`Fjall v3.x`, Apache-2.0/MIT):** Kept cleanly behind a `KvBackend` trait boundary in `mindex-store` if strict `#![forbid(unsafe_code)]` is ever prioritized over `SurrealKV`'s lock-free arena/commit-ring implementation.
   - **Rejected Engines:** `redb` & `SQLite` (`rusqlite`) enforce single-writer serialization; `RocksDB` adds heavy C++ FFI compilation; `Turso 0.7` (`BEGIN CONCURRENT`) brings relational SQL overhead where an immutable LSM prefix-scan layout gives zero-conflict guarantees natively.

2. **Full-Text Search Index: `Tantivy` (`v0.27.x`, MIT, pure Rust)**
   - **Why selected:** Wait-free `Searcher` snapshots over immutable segments (`IndexReader`), multi-threaded `IndexWriter::add_document()`, native BM25 scoring, custom code-aware tokenizers (snake_case/camelCase splitting so `mindex_query` or `TreeBuilder` matches sub-tokens!).

### Storage Trait Boundary
`MemoryStore<B: KvBackend = SurrealKvBackend>` isolates transactions, bidirectional range iterators, backend-agnostic `Durability` (`Eventual | Immediate`), WAL flush (`flush_wal(true)`), and graceful close behind `KvBackend` (with `StoreError::Backend` for non-SurrealKV implementations), keeping engine swaps (e.g., `MockKvBackend` or future `Fjall` backend) clean without leaking storage crate types into upper crates.

---

## 2. Conflict-Free Disjoint Composite Keyspace (`SurrealKV`)

**Core Principle:** Every write creates new keys terminating in a unique monotonic `MemoryId` (or `EdgeId` ULID). No two concurrent writers ever read-modify-write the same key, reducing OCC write-write conflicts to **0%**.

All keys use big-endian/ASCII prefix separation inside `KvBackend`:

| Prefix | Key Structure | Value Payload | Purpose |
| :--- | :--- | :--- | :--- |
| `0x01` (`mem:`) | `0x01 \| ulid_bytes(16)` | Postcard `MemoryItem` | Primary $O(\log N)$ point read by ID; chronological scan |
| `0x02` (`edge:`) | `0x02 \| edge_ulid(16)` | `EdgeAssertion` (`id, from, to, kind, ts, session, rationale`) | Primary immutable edge log |
| `0x03` (`eout:`) | `0x03 \| from_ulid(16) \| kind(1) \| edge_ulid(16)` | `to_ulid(16)` | Outbound adjacency prefix scan (depth 1..N traversal) |
| `0x04` (`ein:`) | `0x04 \| to_ulid(16) \| kind(1) \| edge_ulid(16)` | `from_ulid(16)` | Inbound adjacency + deterministic `EffectiveState` fold |
| `0x05` (`ref:`) | `0x05 \| ref_kind(1) \| canonical_ref_bytes \| 0x00 \| mem_ulid(16)` | `u8` flags (relation hint) | Exact & prefix reference lookup (`git:`, `session:`, `file:`, `uri:`) |
| `0x06` (`ns:`) | `0x06 \| ns_utf8 \| 0x00 \| ts_be(8) \| mem_ulid(16)` | `MemoryKind(1)` | Hierarchical namespace prefix scan + date-ordered listing |
| `0x07` (`date:`) | `0x07 \| ts_be(8) \| mem_ulid(16)` | `ns_hash(8) \| kind(1)` | Global date-range scan (`date_from..date_to`) |
| `0x08` (`tag:`) | `0x08 \| tag_utf8 \| 0x00 \| mem_ulid(16)` | `empty` | Exact tag filtering without full scan |
| `0x09` *(retired)* | *(unused on disk)* | — | Formerly planned `dedup:`; exact dedup lives in-RAM (`HotGraphCache::dedup_exact`) |
| `0x0A` (`meta:`) | `0x0A \| meta_key` | `u64` / schema version | KV schema version (`META_SCHEMA_VERSION`); legacy `tantivy_watermark` (read-only migration fallback, not updated during steady-state drain) |
| `0x0B` (`scope:`) | `0x0B \| rule_ulid(16)` | Postcard `ScopeRule` | Append-only immutable scope-inheritance assertions (`Inherit` / `Uninherit`), folded deterministically into `HotGraphCache` |
| `0x0C` (`ftspend:`) | `0x0C \| mem_ulid(16)` | `empty` | Transactional FTS outbox ensuring out-of-order concurrent writers never miss indexing |

### Atomic Multi-Key & Batch Write Transaction
`remember` and `remember_batch` write all primary items, edges, secondary indexes (`0x01..0x08`), and `0x0Cftspend:` outbox markers in a **single atomic `KvBackend` write transaction**. Hierarchical and layered scope scans (`scan_by_scope` / `scan_by_namespace`) use starvation-free k-way merge across discovered matching namespaces (falling back cleanly to `0x07date:` post-filter when >64 namespaces match). Reference scans (`scan_by_reference_scoped`) apply optional `ScopeFilter` predicates before truncation (including legacy unqualified `GitObject` fallback during disk overflow scans) so high-volume refs in one namespace cannot starve another. `HotGraphCache` also tracks `ScopeRule` history, prefix-aware BFS inheritance resolution (capped at depth 4, max 16 resolved scopes, cycle-guarded on write), `Scopes` edge rationales, scope-free exact-content hashes for advisory ancestor/inherited duplicate warnings, and virtual parent namespace tree rollups (`namespace_stats_with_rollups`).

---

## 3. `Tantivy` Document Schema & Custom Tokenization

`Tantivy` acts strictly as a **derived search index** synchronized from `SurrealKV`.

| Tantivy Field | Type / Options | Notes |
| :--- | :--- | :--- |
| `id` | `STRING` | Exact 26-char ULID (`Term` deletes guarantee idempotent replay; not `STORED`) |
| `id_hi` + `id_lo` | `u64 \| FAST` | Columnar 128-bit ULID split across two fast fields so `FtsIndex::search` reconstructs `MemoryId` with zero doc-store decompression |
| `created_at_ms` | `u64 \| FAST` | Fast field supporting `RangeQuery` (`FastFieldRangeWeight` in Tantivy 0.27) & recency filtering |
| `namespace_prefix` + `namespace_exact` | `TEXT` (`ns_prefix` tokenizer) + `STRING` | `ns_prefix` indexes path prefixes (`repo`, `repo/mindex`, `repo/mindex/storage`); `namespace_exact` matches exact domain |
| `kind` | `STRING` | Exact facet filter |
| `tags` + `tag_exact` | `TEXT` (`code_ident`, `WithFreqs`, boost `BOOST_TAGS = 2.0`) + `STRING` | Supports both tokenized symbol recall and exact `tag_exact` pushdown |
| `summary` | `TEXT` (`code_ident`, `WithFreqs`, boost `BOOST_SUMMARY = 2.5`) | Primary high-signal lexical field (queried with `BoostQuery`) |
| `body` | `TEXT` (`code_ident`, `WithFreqs`, boost `BOOST_BODY = 1.0`) | Full atomic content |
| `refs_text` | `TEXT` (`code_ident`, `WithFreqs`, boost `BOOST_REFS = 1.5`) | Flattened filenames, git SHAs, branch names, session IDs |

### Tokenizer Chains
1. Custom Rust `CodeIdentTokenizer` (`code_ident`) preserving original compound tokens (`foo_bar`, `TreeBuilder`) AND emitting lowercase split snake/camel/path/punctuation sub-tokens (`foo`, `bar`, `tree`, `builder`). Zero English stemming on code identifiers to avoid mangling symbol/crate names.
2. Custom Rust `NsPrefixTokenizer` (`ns_prefix`) indexing cumulative slash-delimited prefixes of `namespace_prefix`.

---

## 4. Durability, Outbox Replay & Diagnostics

- **Source of Truth:** `SurrealKV` WAL + SSTables are the sole canonical durable store.
- **Transactional FTS Outbox (`0x0Cftspend:`) & Watermark:**
  - Every committed `remember` / `remember_batch` captures `fts.current_epoch()` before `tx.commit()` and inserts `0x0Cftspend:<id>`.
  - `rebuild_fts()` pins a KV MVCC snapshot and bumps `fts.bump_epoch()` immediately afterward; any live write carrying an `epoch < last_rebuild_epoch` automatically runs idempotently (`delete_term(id)` + `add_document`), eliminating duplicate Tantivy docs and lost writes across concurrent rebuilds.
  - Background Tantivy micro-batcher commits pending docs with `PreparedCommit::set_payload`, evicts those exact committed IDs from `HotDeltaBuffer` via `evict_ids(&committed_ids)`, and deletes drained `0x0C` keys from KV (`0x0Ameta:tantivy_watermark` is only read as a legacy migration fallback, not updated on drain). Failed batch commits retain pending entries (marked idempotent) with capped exponential backoff rather than dropping them.
  - Using the explicit `0x0C` outbox instead of relying solely on sequential ULID ordering guarantees no items are skipped even when concurrent transactions finish out of ULID order.
- **Schema Evolution & Crash Recovery:**
  1. `open()` opens `SurrealKV` and `Tantivy`; if `FtsIndex::open` catches `TantivyError::SchemaError`, it recreates the FTS directory (`needs_rebuild = true`).
  2. Hydrates `HotGraphCache` via streaming scan of `0x01mem:` and `0x02edge:`.
  3. If `needs_rebuild` is set OR `Tantivy` opened empty while persisted items exist (`hot_graph.node_count() > 0 && fts.num_docs() == 0`, e.g., deleted `fts/` directory), `open()` streams a full non-OOM rebuild from `0x01mem:` via `rebuild_fts()` (`META_SCHEMA_VERSION` versions the KV store independently).
  4. Otherwise replays all `0x0Cftspend:` items (plus items above legacy `0x0Ameta:tantivy_watermark` if present) before serving queries.
- **Single-Pass `import_jsonl`, Scoped `export_jsonl` & Scoped `scrub()`:**
  - `export_jsonl_scoped(path, namespace)` exports `memory`, `edge`, and `scope_rule` JSONL records; when `namespace` is supplied, exports only memories matching `namespace`, edges whose endpoints both belong to the exported set, and scope rules whose `child` matches `namespace`.
  - `import_jsonl` parses and validates `memory`, `edge`, and `scope_rule` lines in a single file pass (via `validate_item_record`, `validate_edge_record`, and `validate_scope_rule_record`), deduplicates intra-file duplicate IDs upfront before committing chunked transactions, and logs any skipped dangling edges.
  - `scrub_scoped(namespace)` streams persisted `0x01mem:`, `0x02edge:`, and `0x0Bscope:` records, returning a `ScrubReport` (`scanned_items`, `scanned_edges`, `scanned_scope_rules`, and `findings` for secret leaks via `scrub_item`/`scrub_edge`/`scrub_scope_rule`, structural payload violations, self-relations, and dangling `from`/`to` edge endpoints; when scoped, builds the full `seen_items` set before filtering audited records so valid cross-namespace edges are not misreported as dangling).
  - Clean `close()` flushes Tantivy, calls `flush_wal(true)` on `SurrealKV`, and awaits storage close.
