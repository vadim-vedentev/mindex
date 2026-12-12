# 03 — Concurrency Model, Hot Consistency & Multi-Process IPC

Canonical specification for lock-free parallel reads, non-blocking parallel writes, and multi-process safety.

---

## 1. Execution Concurrency Architecture

```text
  [HTTP / UDS / Stdio Clients] (N concurrent async tasks)
       │
       ├──► READS (Zero write locks, wait-free)
       │      ├── SurrealKV MVCC Snapshot (seq pin)
       │      ├── Tantivy IndexReader Searcher (immutable segments)
       │      ├── Hot Delta Inverted Buffer (lock-free recent writes)
       │      └── Hot Graph & EffectiveState Cache (lock-free DashMap shards + EdgeBucket adjacency)
       │
       └──► WRITES (Non-blocking parallel commits)
              ├── 1. Validate size/secrets & generate unique ULID
              ├── 2. SurrealKV parallel OCC txn -> lock-free Commit Ring -> WAL group commit
              ├── 3. Insert into lock-free Hot Delta Buffer + Hot Graph Cache (immediate visibility)
              └── 4. Send doc to non-blocking bounded channel -> Background Tantivy Micro-Batcher
```

---

## 2. Why Parallel Reads Never Block

1. **MVCC Snapshot Isolation (`SurrealKV`):** Read transactions pin an atomic sequence watermark; active writes and background SSTable compactions never acquire reader-blocking locks.
2. **Immutable Searcher Snapshots (`Tantivy`):** `reader.searcher()` returns a wait-free handle pinned to current committed segments; background segment merges and commits happen asynchronously and atomically swap the reader pointer.
3. **Concurrent In-Memory Graph, Reference & Card Cache (`HotGraphCache`):**
   - Stores compact node metadata (`CompactNodeMeta` including compact `summary` and `tags`), $O(1)$ `EpistemicAccumulator` state, amortized `EdgeBucket` outgoing/incoming adjacency (`edges_out` / `edges_in` return owned snapshots cleanly), bounded `MAX_REF_PEERS_PER_KEY = 128`, RAM `card()`, a sorted lowercased `BTreeMap` secondary index supporting `RefMatchMode::{Exact, Prefix, Contains}` ($O(\log R)$ exact/prefix lookups without per-entry string allocations), and multi-ID exact dedup tracking in concurrent `DashMap` shards.
   - Readers traverse 1–3 spreading-activation hops and serve `DetailLevel::Cards` projections purely in RAM without disk seeks.
   - Blocking operations (`FtsIndex::open`, `flush_wal(true)`, and dedup `get`/`get_many` reads after releasing `dedup_stripes`) run on `tokio::task::spawn_blocking` so Tokio async workers stay unblocked.

---

## 3. Why Parallel Writes Never Block Each Other

1. **Disjoint Key Guarantee & Striped Auto-Dedup:** Because every `MemoryItem` and `EdgeAssertion` uses a fresh monotonic ULID, all `KvBackend` mutations target brand-new composite keys with zero OCC key collisions. Auto-capture duplicate suppression (`CaptureMode::Auto`) coordinates concurrent writes in the same namespace through a **64-stripe async mutex** keyed by namespace hash so identical concurrent writes cannot bypass dedup via TOCTOU while distinct namespaces stay fully parallel.
2. **Decoupled Tantivy Commits & Outbox Eviction:**
   - Committed `KvBackend` items are immediately inserted into `HotDeltaBuffer` — using mini inverted token postings (`token -> HashSet<MemoryId>`) plus `tags` / `namespace` / `kind` / `date` filters so hot reads avoid linear full-buffer scans — and queued to the background **Tantivy Micro-Batcher**.
   - After `Tantivy` commits (fixed deadline `50ms` from first pending item arrival, or `256` items), evicted batch IDs are removed atomically via `HotDeltaBuffer::evict_ids` (even concurrently with `rebuild_fts`, preserving newer writes!) and drained from `0x0Cftspend:`.
   - **Result:** Writers return immediately after WAL group-commit while lexical search merges `Tantivy` + `HotDeltaBuffer` for strict read-your-writes consistency.
3. **$O(1)$ Cache Updates:** Updating `HotGraphCache` appends immutable `CompactEdge` entries into `EdgeBucket` and folds incoming edges via `EpistemicAccumulator` in $O(1)$ per link without rebuilding whole `Arc` slices.

---

## 4. Multi-Process Access: Transparent UDS Auto-Broker

### Problem
Multiple local AI tools (e.g., 4 parallel subagents or separate IDE windows) often launch `mindex stdio` as child processes pointing at the same `~/.local/share/mindex` directory. Embedded engines (`SurrealKV` and `Tantivy`) hold exclusive OS file locks on their data directory, so a second standalone process would fail with a lock error.

### Solution: Leader Election + Unix Domain Socket (`mindex.sock`) Proxy

Within `<data_dir>`:
- `mindex.lock` — exclusive non-blocking OS file lock (`std::fs::File::try_lock`, zero `unsafe`) containing `{ pid, sock_path, proto_version }`.
- `mindex.sock` — local Unix Domain Socket (`0o600` permissions on Unix) speaking cancel-safe newline-delimited JSON-RPC via `tokio_util::codec::{FramedRead, LinesCodec}` (`16 MiB` max frame guard, preserving partially read large fragmented frames across `tokio::select!`).

**Startup Algorithm (`mindex stdio`):**
1. Attempt non-blocking lock on `mindex.lock`.
2. **If lock acquired (Leader):**
   - Clean stale `mindex.sock` and **bind `mindex.sock` (`0o600`) immediately** with a `tokio::sync::watch` readiness channel *before* opening `MemoryStore` so concurrent followers connect immediately and await store initialization without polling failures.
   - Serve local `stdin/stdout` MCP traffic alongside UDS client streams (local stdio + UDS allow external paths for CLI convenience).
   - On Leader shutdown (`stdin` EOF + optional `--linger-secs`, or `SIGINT`/`SIGTERM`): cancel & drain stdio service (bounded `2s`) -> **unlink `mindex.sock` first** so new followers stop dialing -> cancel UDS listener and drain active UDS clients in parallel (shared `2s` deadline) -> flush WAL and close `SurrealKV`/`Tantivy` -> release `mindex.lock`.
3. **If lock held (Follower):**
   - Connect to `mindex.sock` (using PID-jittered backoff in `acquire_or_connect`) and act as a full-duplex JSON-RPC proxy between `stdin/stdout` and Leader's UDS listener, recording only `initialize`/`notifications/initialized` preamble and `in_flight` request metadata (`id`, raw line, `method`, `idempotent` flag; only frames with both `"method"` and non-null `"id"` are tracked).
   - On UDS disconnect while idle (`in_flight` empty), stay lazily detached until either `stdin` closes or the next request arrives.
   - **Failover Idempotency & Timeout Guard:** On unexpected leader crash while requests are in flight, emit JSON-RPC `-32000` errors for in-flight **non-idempotent** mutations (`memory_remember`, `memory_link`, `import_jsonl`, `export_jsonl`) rather than blindly duplicating writes, and replay only **idempotent** requests after re-electing/promoting. Synthetic `initialize` replay is skipped when an `initialize` request is already in `in_flight` (preventing double-initialize) and bounded by `shutdown` + `10s` timeout.
   - Local CLI admin subcommands (`inspect`, `export`, `import`, `rebuild-fts`) reuse a single bounded-timeout UDS connection (`call_tools_over_uds`), retry leader-lock acquisition if a leader exits during the lock->connect window, validate `isError` responses, and exit cleanly; `mindex inspect` on a nonexistent `data_dir` reports an empty read-only summary without creating directories or lock files.

**Explicit Daemon Mode (`mindex serve --http 127.0.0.1:PORT`):**
- Holds `mindex.lock`, serves Streamable HTTP `/mcp` with `allow_external_paths = false` (strict `data_dir` containment), and simultaneously serves `mindex.sock` (`allow_external_paths = true`) for local `stdio` and CLI peers.

---

## 5. Graceful Shutdown & Backpressure

- Bounded write queue sizes and `MAX_IPC_FRAME_BYTES` frame caps with explicit backpressure rather than unbounded memory growth.
- On `SIGINT` or `SIGTERM`: cancel cleanly (interrupting backoff sleeps immediately) -> drain active UDS clients -> unlink `mindex.sock` -> drain pending Tantivy micro-batch & `flush_wal(true)` -> release `mindex.lock`.
