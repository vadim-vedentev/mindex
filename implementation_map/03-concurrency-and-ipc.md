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
       │      └── Hot Graph & EffectiveState Cache (lock-free concurrent map + ArcSwap slices)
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
3. **Lock-Free In-Memory Graph & Effective-State Cache (`HotGraphCache`):**
   - Stores compact adjacency (`MemoryId -> Arc<[CompactEdge]>`, `MemoryId -> EffectiveState`, and `RefKey -> Arc<[MemoryId]>`) in lock-free concurrent hash structures (`papaya` or `dashmap` with `ArcSwap` edge lists).
   - Readers traverse 1–3 spreading-activation hops purely in RAM without mutex contention or disk seeks.

---

## 3. Why Parallel Writes Never Block Each Other

1. **Disjoint Key Guarantee:** Because every `MemoryItem` and `EdgeAssertion` uses a fresh CSPRNG+timestamp ULID, all `SurrealKV` mutations target brand-new composite keys. Multiple Tokio tasks calling `txn.commit().await` execute concurrently through `SurrealKV`'s concurrent radix-tree memtable (`vart`) and lock-free commit ring with zero OCC key collisions.
2. **Decoupled Tantivy Commits (Zero Commit-Lock Contention on Writers):**
   - Calling `IndexWriter::commit()` on every write would serialize writers and stall throughput under disk fsync.
   - Instead, committed `SurrealKV` items are:
     1. Immediately inserted into the lock-free **Hot Delta Buffer** (a lock-free concurrent map + mini inverted index keyed by `MemoryId`, bounded by commit generation).
     2. Pushed over a multi-producer async channel (`flume` / `tokio::sync::mpsc`) to a background **Tantivy Micro-Batcher** (`commit()` every `50ms` or `256` items, whichever comes first).
     3. Once `Tantivy` finishes `commit()` + `reader.reload()`, all items up to that batch generation are evicted from the Hot Delta Buffer atomically.
   - **Result:** Writers return immediately after `SurrealKV` group-commit without waiting for Lucene segment commits, while keyword queries 0.1ms later scan **both** `Tantivy` segments AND the small Hot Delta Buffer for **strict read-your-writes consistency**!
3. **Idempotent Cache Updates:** Updating `HotGraphCache` appends immutable `CompactEdge` entries and recomputes the target's `EffectiveState` via per-node fine-grained atomic swap (`ArcSwap` / shard lock held for nanoseconds), never stalling unrelated nodes or readers.

---

## 4. Multi-Process Access: Transparent UDS Auto-Broker

### Problem
Multiple local AI tools (e.g., 4 parallel subagents or separate IDE windows) often launch `mindex stdio` as child processes pointing at the same `~/.local/share/mindex` directory. Embedded engines (`SurrealKV` and `Tantivy`) hold exclusive OS file locks on their data directory, so a second standalone process would fail with a lock error.

### Solution: Leader Election + Unix Domain Socket (`mindex.sock`) Proxy

Within `<data_dir>`:
- `mindex.lock` — `flock(LOCK_EX | LOCK_NB)` leader election file containing `{ pid, sock_path, proto_version }`.
- `mindex.sock` — local Unix Domain Socket speaking framed length-prefixed JSON-RPC / `rmcp` internal IPC requests.

**Startup Algorithm (`mindex stdio`):**
1. Attempt non-blocking `flock` on `mindex.lock`.
2. **If lock acquired (Leader):**
   - Open `SurrealKV` + `Tantivy` + `HotGraphCache`.
   - Bind `mindex.sock` (cleaning stale socket only after acquiring `flock`) and accept concurrent UDS client streams alongside local `stdin/stdout` MCP traffic.
   - If another `stdio` client connects while Leader's own `stdin` closes (EOF): configurable `--linger-secs` (default `5s` grace or `--daemon` persistent) OR clean shutdown after releasing lock so a remaining worker re-elects cleanly; even better, spawn/hand off seamlessly by having clients retry leader election on socket EOF (`backoff 10..50ms`, max 5 retries)!
3. **If lock held (Follower):**
   - Connect to `mindex.sock` and act as a zero-overhead async duplex proxy between its `stdin/stdout` MCP pipe and the Leader's engine over UDS.
   - If `mindex.sock` fails/resets mid-startup (leader crashed or exited), loop back to Step 1 and race to become the new Leader.

**Explicit Daemon Mode (`mindex serve --http 127.0.0.1:PORT`):**
- Always acts as persistent Leader (holding `mindex.lock`), simultaneously serving Streamable HTTP `/mcp` AND `mindex.sock` so any local `stdio` tool automatically shares the running daemon seamlessly!

---

## 5. Graceful Shutdown & Backpressure

- Bounded write queue sizes with explicit backpressure metrics rather than unbounded memory growth.
- On `SIGINT`/`SIGTERM`: stop accepting new writes -> drain pending Tantivy micro-batch + commit -> flush `SurrealKV` -> remove `mindex.sock` -> release `mindex.lock`.
- Windows portability note: abstract `LocalBrokerTransport` behind a trait (`tokio::net::UnixStream` on Linux/macOS, named pipe on Windows if ever needed later).
