# Memory Index (`mindex`) — Implementation Map & Roadmap

> **Status:** Approved Architecture — Active Implementation

`mindex` is a high-concurrency, local-first **Associative Memory Engine** exposed as a **Model Context Protocol (MCP) v2.x** server in Rust. It enables AI agents to automatically or explicitly capture compact, immutable, cross-linked memories during sessions and recall relevant context in parallel with minimal context-window overhead.

---

## 1. Environment & Approved Baseline

| Dimension | Baseline |
| :--- | :--- |
| **Rust Toolchain** | `rustc 1.100.1` (`2026-11-25`), `cargo 1.100.1` (`2026-11-05`), `x86_64-unknown-linux-gnu`, Rust Edition `2024`, MSRV `1.100` |
| **MCP Specification** | **MCP `2026-07-28` ("v2.x")** — stateless core, `server/discover`, `Mcp-Method`/`Mcp-Name` routing headers, JSON Schema `2020-12`, `_meta` cache hints, MRTR/Elicitation, Tasks (`sep-2663`), backward compatible with `2025-11-25` |
| **Rust MCP SDK** | **`rmcp` `3.10+`** (`modelcontextprotocol/rust-sdk`, Apache-2.0) |
| **Storage Stack** | **`SurrealKV 1.4.0`** (`surrealkv ^1.0`, Apache-2.0) + **`Tantivy 0.27.0`** (`0.27`, MIT) + Lock-Free Hot RAM Index |
| **Epistemic Model** | **Two-Axis Epistemic & Associative Systematic** (Typed `EdgeKind` assertions + deterministic `EffectiveState` fold) |
| **Data Directory** | `resolve_data_dir`: `--data-dir` / `MINDEX_DATA_DIR`, existing `./.mindex` CWD auto-detect, or XDG local data dir (`~/.local/share/mindex`) |
| **IPC & Transports** | Streamable HTTP (`127.0.0.1:8742`) + `stdio` backed by transparent Unix Domain Socket (`mindex.sock`) auto-broker |

---

## 2. Multi-Crate Workspace Structure

```text
mindex/
├── AGENTS.md
├── Cargo.toml                  # Workspace manifest (Edition 2024)
├── README.md                   # Overview, quickstart CLI/MCP setup, observed benchmarks
├── rustfmt.toml                # Formatter rules (Edition 2024, max_width = 100)
├── implementation_map/         # Single source of truth for design & specs
│   ├── index.md                # This roadmap & map index
│   ├── system.md               # System context, invariants, topology, metrics, compromises
│   ├── 01-memory-model-and-systematic.md
│   ├── 02-storage-engine-and-layout.md
│   ├── 03-concurrency-and-ipc.md
│   ├── 04-query-associative-ranking.md
│   └── 05-mcp-v2-api-and-agent-capture.md
└── crates/
    ├── mindex-core/            # Domain types, ULID, EdgeKind, EffectiveState fold, secret/size guards
    ├── mindex-store/           # SurrealKV + Tantivy + Hot RAM Delta/Adjacency Cache + Export/Import/Scrub
    ├── mindex-query/           # Hybrid planner, BM25 + spreading activation + token-budget packer
    └── mindex-mcp/             # Binary CLI (`stdio`, `serve`, `inspect`, `export`, `import`, `rebuild-fts`, `scope`), UDS broker, `rmcp 3.10+` ServerHandler
```

---

## 3. Subsystem Map

| Document | Scope (Unique Source of Truth) |
| :--- | :--- |
| [`system.md`](system.md) | System context, core invariants, crate/runtime topology, targets & metrics, compromises, cross-cutting risks |
| [`01-memory-model-and-systematic.md`](01-memory-model-and-systematic.md) | Memory item schema, ULID IDs, token budgets, `RefTarget`, `EdgeKind`, `EffectiveState` fold |
| [`02-storage-engine-and-layout.md`](02-storage-engine-and-layout.md) | `KvBackend` abstraction (`SurrealKV` + `Tantivy`), composite keys + `0x0C` outbox, tokenization, recovery & `scrub` |
| [`03-concurrency-and-ipc.md`](03-concurrency-and-ipc.md) | Parallel reads/writes, `HotGraphCache`/`HotDeltaBuffer`, `LinesCodec` UDS multi-process broker |
| [`04-query-associative-ranking.md`](04-query-associative-ranking.md) | Query planner, noisy-OR spreading activation, supersession DAG, keyset cursors, token packing |
| [`05-mcp-v2-api-and-agent-capture.md`](05-mcp-v2-api-and-agent-capture.md) | MCP `2026-07-28` (`rmcp 3.10+`) wiring, shared schemas, path containment, tools, resources, auto-capture |

---

## 4. Phased Implementation Roadmap & Progress

- [x] **Phase 0 — Workspace Scaffolding & Dependency Verification:** Initialize git, workspace `Cargo.toml`, `.gitignore`, crate skeletons, verify exact `rmcp 3.10+`, `surrealkv 1.0`, `tantivy 0.27` APIs.
- [x] **Phase 1 — Core Memory Domain (`mindex-core`):** `MemoryId` (ULID), `MemoryItem`, `MemoryCard`, `EdgeAssertion`, `EdgeKind`, `RefTarget`, `EffectiveState` fold, size/token validator, SimHash/XXH3, secret scanner + unit tests.
- [x] **Phase 2 — Hybrid Local Storage Engine (`mindex-store`):** `SurrealKV` disjoint composite keyspace, `Tantivy` `code_ident` indexer + async micro-batcher + Hot Delta Buffer, `HotGraphCache`, crash recovery & rebuild + concurrency tests.
- [x] **Phase 3 — Associative Query & Ranking (`mindex-query`):** Unified `MemoryQuery` planner, multi-hop spreading activation, `follow_supersedes`, `as_of` time travel, hybrid ranking, greedy `max_tokens` packer + unit/integration tests.
- [x] **Phase 4 — MCP v2.x Server Surface (`mindex-mcp`):** `rmcp 3.10+` `ServerHandler`, `server/discover` & `initialize`, 7 tools, 5 resources, 3 prompts, `_meta` cache hints, Tasks/MRTR + protocol tests.
- [x] **Phase 5 — Multi-Process Auto-Broker & CLI:** `mindex.lock` + `mindex.sock` UDS leader election & proxy, Streamable HTTP + `stdio` + CLI admin commands + multi-process concurrency stress test.
- [x] **Phase 6 — Benchmarks, Audit Hardening & Docs:** Parallel read/write throughput benchmarks, design audit remediation (`0x0C` FTS outbox, `KvBackend`, `LinesCodec` IPC + UDS readiness/idempotency, noisy-OR activation + cursors, `schemars` reuse, HTTP path containment), clippy clean pass, `implementation_map/` sync.
