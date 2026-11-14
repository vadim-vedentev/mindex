# `mindex` — Local Associative Memory Index MCP Server

`mindex` is a local, zero-external-service associative memory engine written in Rust (Edition `2024`, toolchain `rustc 1.94.0`) exposing an **MCP v2.x (`2026-07-28`)** interface over both `stdio` (with automatic multi-process Unix Domain Socket brokering) and stateless Streamable HTTP (`/mcp`).

For full architecture specifications, data layout, epistemic systematic, query planner math, and MCP protocol mappings, see [`implementation_map/index.md`](implementation_map/index.md).

## Workspace Crates

- [`crates/mindex-core`](crates/mindex-core) — Immutable `MemoryItem`, ULID `MemoryId`, typed `RefTarget`, Two-Axis `EdgeAssertion` (`EdgeKind`) & deterministic `EffectiveState` fold, payload bounds, SimHash, and secret guardrails.
- [`crates/mindex-store`](crates/mindex-store) — Hybrid embedded engine combining **SurrealKV 1.4.0** (MVCC non-blocking `WriteOnly` commits + disjoint composite keyspace), **Tantivy 0.27.0** (async micro-batched full-text search with `code_ident` tokenizer), `HotGraphCache`, and lock-free `HotDeltaBuffer` for read-your-writes.
- [`crates/mindex-query`](crates/mindex-query) — Unified query planner: Tantivy BM25 + hot-delta scoring, shared-reference/date/namespace/tag seeds, multi-hop spreading activation, `as_of` time travel, `follow_supersedes`, and greedy `max_tokens` context packing.
- [`crates/mindex-mcp`](crates/mindex-mcp) — `rmcp 3.10.0` MCP v2.x server, CLI binary (`mindex`), Streamable HTTP router (`/mcp`), and `mindex.lock` / `mindex.sock` multi-process auto-broker.

## Build & Verify

```bash
# Build release binary
cargo build --workspace --release

# Run full workspace tests
cargo test --workspace

# Run concurrency & hybrid query benchmark
cargo run -p mindex-mcp --example bench --release
```

*(In offline environments without Cargo registry access, append `--offline`.)*

## CLI Usage

Global options:
- `--data-dir <PATH>` (or env `MINDEX_DATA_DIR`) — Storage directory containing SurrealKV & Tantivy data. If omitted, uses `./.mindex` when `--local` is passed or `./.mindex` already exists; otherwise `<XDG_DATA_HOME>/mindex`.
- `--local` — Force `./.mindex` in the current working directory.

Subcommands:
- `mindex stdio [--linger-secs <N>]` *(default if no subcommand is provided)* — Run MCP over `stdio`. Concurrent `mindex stdio` processes targeting the same `data_dir` elect one **Leader** via `mindex.lock` (`std::fs::File::try_lock`) and route peer calls over `mindex.sock` with automatic failover promotion if the leader exits.
- `mindex serve [--http 127.0.0.1:8742]` — Run an explicit long-lived Streamable HTTP daemon serving `/mcp`, while also exposing `mindex.sock` for local `stdio` clients and CLI commands.
- `mindex inspect [--prefix <NS>] [--limit 20] [--json]` — Inspect store metrics, namespace counts, and recent active memories (routes via UDS automatically if a Leader is already running).
- `mindex export <PATH>` — Export all immutable memories and edges to JSONL.
- `mindex import <PATH>` — Import memories and edges from a JSONL snapshot.
- `mindex rebuild-fts` — Rebuild the Tantivy full-text index from persisted SurrealKV records.

All operational logs go to `stderr`; `stdout` is strictly reserved for MCP JSON-RPC frames in `stdio` mode and structured CLI output.

## MCP Client Configuration

### Stdio Auto-Brokered (Claude / Cursor / CLI Agents)

```json
{
  "mcpServers": {
    "mindex": {
      "command": "/path/to/target/release/mindex",
      "args": ["stdio", "--local"]
    }
  }
}
```

### Streamable HTTP Daemon (`2026-07-28`)

Start the daemon:

```bash
mindex --data-dir ~/.local/share/mindex serve --http 127.0.0.1:8742
```

Connect MCP v2.x clients to:

```text
http://127.0.0.1:8742/mcp
```

## MCP v2.x API Surface

- **Tools (7):** `memory_remember`, `memory_get`, `memory_query`, `memory_link`, `memory_context`, `memory_namespaces`, `memory_maintain`
- **Resource Templates (5):**
  - `mindex://memory/{id}`
  - `mindex://memory/{id}/graph`
  - `mindex://namespace/{domain}/recent`
  - `mindex://session/{session_id}`
  - `mindex://git/{oid}`
- **Prompts (3):** `mindex_session_bootstrap`, `mindex_capture_policy`, `mindex_session_wrapup`

## Benchmark Results

Measured via `cargo run -p mindex-mcp --example bench --release --offline` (`CaptureMode::Explicit` persisted writes on 1,000-node corpus):

| Workload | Concurrency | Throughput | Latency (`p50` / `p99`) |
| --- | --- | --- | --- |
| Parallel writes (`eventual`, 800 items) | 1 / 4 / 8 / 16 tasks | `18,420.1` / `41,305.3` / `44,338.6` / `43,682.1` ops/s | `0.16ms` / `0.52ms` (8 tasks); `0.21ms` / `1.73ms` (16 tasks) |
| Parallel writes (`immediate`, 200 items) | 8 tasks | `72,621.4` ops/s | `0.08ms` / `0.25ms` |
| Point lookups (`MemoryStore::get`, 20k ops) | 1 / 4 / 8 / 16 tasks | `941,762.1` / `2,398,972.7` / `4,269,957.8` / `3,656,912.2` ops/s | `1.0us` / `2.0us` (8 tasks) |
| Hybrid queries (BM25 + 2-hop graph + budget pack) | 1 / 4 / 8 / 16 tasks | `744.1` / `2,317.1` / `2,711.9` / `2,735.4` QPS | `2.85ms` / `3.68ms` (16 tasks) |
| Mixed readers + active writers | 8 readers + 4 writers | `2,561.3` QPS / `20,294.7` ops/s | readers `2.92ms` / `5.56ms`; writers `0.08ms` / `2.00ms` |
