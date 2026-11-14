# 02 — Local Storage Engine & Keyspace Layout

Canonical specification for `mindex-store` persistence, indexing, and crash recovery.

---

## 1. Open-Source Engine Selection Rationale

`mindex` separates **durable structured/graph storage** from **inverted full-text lexical indexing**, using two pure-Rust open-source engines:

1. **Primary Source of Truth: `SurrealKV` (`v1.0.x`, Apache-2.0, pure Rust)**
   - **Why selected:**
     - **MVCC Snapshot Isolation:** Readers pin an atomic sequence number and read immutable SSTables + lock-free radix-tree (`vart`) memtables with zero read locks.
     - **Non-Blocking Parallel Writes:** Uses a concurrent adaptive radix-tree memtable in a fixed arena + lock-free commit ring buffer with Optimistic Concurrency Control (OCC) and group-commit WAL batching.
     - **Value Separation & Integrity:** Optional WiscKey-style separation for payloads >1 KiB, CRC32 block/WAL checksums, zero C/C++ build dependencies.
   - **Alternative Evaluated (`Fjall v3.x`, Apache-2.0/MIT):** Kept cleanly behind a `KvBackend` trait boundary in `mindex-store` if strict `#![forbid(unsafe_code)]` is ever prioritized over `SurrealKV`'s lock-free arena/commit-ring implementation.
   - **Rejected Engines:** `redb` & `SQLite` (`rusqlite`) enforce single-writer serialization; `RocksDB` adds heavy C++ FFI compilation; `Turso 0.7` (`BEGIN CONCURRENT`) brings relational SQL overhead where an immutable LSM prefix-scan layout gives zero-conflict guarantees natively.

2. **Full-Text Search Index: `Tantivy` (`v0.27.x`, MIT, pure Rust)**
   - **Why selected:** Wait-free `Searcher` snapshots over immutable segments (`IndexReader`), multi-threaded `IndexWriter::add_document()`, native BM25 scoring, custom code-aware tokenizers (snake_case/camelCase splitting so `mindex_query` or `TreeBuilder` matches sub-tokens!).

---

## 2. Conflict-Free Disjoint Composite Keyspace (`SurrealKV`)

**Core Principle:** Every write creates new keys terminating in a unique monotonic `MemoryId` (or `EdgeId` ULID). No two concurrent writers ever read-modify-write the same key, reducing OCC write-write conflicts to **0%**.

All keys use big-endian/ASCII prefix separation inside `SurrealKV`:

| Prefix | Key Structure | Value Payload | Purpose |
| :--- | :--- | :--- | :--- |
| `0x01` (`mem:`) | `0x01 \| ulid_bytes(16)` | Postcard/Bincode `MemoryItem` | Primary $O(\log N)$ point read by ID; chronological scan |
| `0x02` (`edge:`) | `0x02 \| edge_ulid(16)` | `EdgeAssertion` (`id, from, to, kind, ts, session, rationale`) | Primary immutable edge log |
| `0x03` (`eout:`) | `0x03 \| from_ulid(16) \| kind(1) \| edge_ulid(16)` | `to_ulid(16)` | Outbound adjacency prefix scan (depth 1..N traversal) |
| `0x04` (`ein:`) | `0x04 \| to_ulid(16) \| kind(1) \| edge_ulid(16)` | `from_ulid(16)` | Inbound adjacency + deterministic `EffectiveState` fold |
| `0x05` (`ref:`) | `0x05 \| ref_kind(1) \| canonical_ref_bytes \| 0x00 \| mem_ulid(16)` | `u8` flags (relation hint) | Exact & prefix reference lookup (`git:`, `session:`, `file:`, `uri:`) |
| `0x06` (`ns:`) | `0x06 \| ns_utf8 \| 0x00 \| ts_be(8) \| mem_ulid(16)` | `MemoryKind(1)` | Hierarchical namespace prefix scan + date-ordered listing |
| `0x07` (`date:`) | `0x07 \| ts_be(8) \| mem_ulid(16)` | `ns_hash(8) \| kind(1)` | Global date-range scan (`date_from..date_to`) |
| `0x08` (`tag:`) | `0x08 \| tag_utf8 \| 0x00 \| mem_ulid(16)` | `empty` | Exact tag filtering without full scan |
| `0x09` (`dedup:`) | `0x09 \| ns_hash(8) \| content_hash_be(8) \| mem_ulid(16)` | `simhash(8) \| ts_be(8)` | O(1) prefix probe for auto-capture duplicate suppression |
| `0x0A` (`meta:`) | `0x0A \| meta_key` | `u64` / schema version | Schema version, Tantivy watermark ULID |

### Atomic Multi-Key Write Transaction
Inserting a `MemoryItem` with $R$ references and $E$ edges writes all `0x01..0x09` keys in a **single `SurrealKV` atomic transaction** (`txn.commit().await`). Either the item and every secondary/graph index key commit together, or none do.

---

## 3. `Tantivy` Document Schema & Custom Tokenization

`Tantivy` acts strictly as a **derived search index** synchronized from `SurrealKV`.

| Tantivy Field | Type / Options | Notes |
| :--- | :--- | :--- |
| `id` | `STRING \| STORED` | Exact 26-char ULID (`FAST` not required; stored for result mapping) |
| `created_at_ms` | `u64 \| INDEXED \| FAST` | Supports range queries & fast recency scoring |
| `namespace` | `TEXT` (prefix/hierarchical tokenizer) + `STRING` (`ns_exact`) | Supports `repo/mindex` matching `repo/mindex/storage` |
| `kind` | `STRING \| FAST` | Fast facet filter |
| `tags` | `TEXT` (`code_ident` tokenizer) | Keyword/tag matching |
| `summary` | `TEXT` (`code_ident` tokenizer, boost `2.5`) | Primary high-signal lexical field |
| `body` | `TEXT` (`code_ident` tokenizer, boost `1.0`) | Full atomic content |
| `refs_text` | `TEXT` (`code_ident` tokenizer) | Flattened filenames, git SHAs, branch names, session IDs |

### `code_ident` Tokenizer Chain
1. `Raw` / whitespace & punctuation split while preserving original compound tokens (`foo_bar`, `TreeBuilder`) AND emitting split sub-tokens (`foo`, `bar`, `tree`, `builder`).
2. Lowercasing + ASCII folding.
3. No aggressive English stemming on code identifiers (prevents mangling crate/symbol names).

---

## 4. Durability, Crash Recovery & Rebuild Guarantees

- **Source of Truth:** `SurrealKV` WAL + SSTables are the sole canonical durable store.
- **Tantivy Sync Watermark:** Each Tantivy commit stores `last_indexed_ulid` in Tantivy commit user-metadata (`opstamp` / `commit_meta`) and `0x0Ameta:tantivy_watermark` in `SurrealKV`.
- **Startup Recovery:**
  1. Open `SurrealKV` (validates WAL/SSTable CRC32 checksums).
  2. Read Tantivy's committed `last_indexed_ulid`; scan `0x01mem:` from `last_indexed_ulid..MAX` and replay missing items into Tantivy before serving queries (or concurrently into Hot Delta Buffer while replaying!).
  3. Hydrate the Lock-Free Hot Adjacency & Effective-State Cache via one sequential scan over `0x01` + `0x02` (fast: 100k compact edge records load in tens of milliseconds).
- **Explicit Rebuild (`memory_maintain { action: "rebuild_fts" }`):** Drops and deterministically rebuilds the entire Tantivy directory from `SurrealKV` without downtime using atomic directory swap or staged indexing.
