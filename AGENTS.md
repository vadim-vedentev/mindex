# AGENTS.md — Memory Index (`mindex`)

Local engineering rules and navigation guide for AI coding agents working in `/home/vadim/projects/mcp/mindex`.

## 1. Authoritative Implementation Map (Single Source of Truth)

- **Entry Point & Roadmap:** Always start at [`implementation_map/index.md`](implementation_map/index.md) (workspace index) and [`implementation_map/system.md`](implementation_map/system.md) (system context, invariants, topology, metrics, and compromises) before modifying code.
- **Unique Implementation Details Rule:** **Always write unique implementation details into dedicated `.md` files under `implementation_map/`**.
  - `implementation_map/` is the single source of truth for design and implementation details; do not maintain separate duplicate plans or embed lengthy subsystem specs in `AGENTS.md`.
  - When adding or modifying a subsystem, protocol behavior, or architectural decision, update its dedicated file in `implementation_map/<topic>.md` and ensure it is linked from [`implementation_map/index.md`](implementation_map/index.md).

### Current Implementation Map

- [`implementation_map/index.md`](implementation_map/index.md) — Workspace overview, approved decisions, phased roadmap, and module index.
- [`implementation_map/system.md`](implementation_map/system.md) — System context, boundaries, core invariants, crate/runtime topology, targets/metrics, compromises, and cross-cutting risks.
- [`implementation_map/01-memory-model-and-systematic.md`](implementation_map/01-memory-model-and-systematic.md) — Memory item schema, ULID identity, context-window budgets, typed references, and the Two-Axis Epistemic & Associative Systematic.
- [`implementation_map/02-storage-engine-and-layout.md`](implementation_map/02-storage-engine-and-layout.md) — Local database engine (`SurrealKV` + `Tantivy`), conflict-free composite keyspace layout, and index recovery.
- [`implementation_map/03-concurrency-and-ipc.md`](implementation_map/03-concurrency-and-ipc.md) — Lock-free parallel reads, non-blocking parallel writes, immediate read-your-writes delta buffer, and multi-process UDS auto-broker.
- [`implementation_map/04-query-associative-ranking.md`](implementation_map/04-query-associative-ranking.md) — Query planner, spreading activation traversal, supersession resolution, temporal `as_of`, and token-budget packing.
- [`implementation_map/05-mcp-v2-api-and-agent-capture.md`](implementation_map/05-mcp-v2-api-and-agent-capture.md) — MCP v2.x (`2026-07-28` via `rmcp 3.10+`) transport, tools, resources, prompts, `_meta` cache hints, and automatic agent capture guardrails.

## 2. Toolchain & Workspace Conventions

- **Rust Toolchain:** Use the locally installed Rust toolchain (`rustc 1.100.1` / `cargo 1.100.1`, MSRV `1.100`, Rust Edition `2024`).
- **Workspace Layout:** Multi-crate Cargo workspace (`mindex-core`, `mindex-store`, `mindex-query`, `mindex-mcp`).
- **MCP Target:** Official `rmcp` crate (`3.10+`) implementing MCP `2026-07-28` (v2.x generation, backward compatible with `2025-11-25`).
- **Workspace Discipline:**
  - Never write arbitrary logs or non-JSON-RPC bytes to `stdout` when running in `stdio` transport mode; route all diagnostics via `tracing` to `stderr`.
  - Never use `.unwrap()` or `.expect()` on runtime inputs, storage operations, or MCP request paths; propagate structured errors cleanly.
  - Keep git commits clean and scoped per subsystem/phase.

## 3. Core System Invariants (Do Not Violate)

1. **Immutability:** Memory items and graph assertions are strictly append-only / readonly once persisted. Never update or delete stored memory payloads in place; express corrections, retractions, resolutions, and proofs as new timestamped items/edges.
2. **Conflict-Free Parallel Writes:** Every primary record and secondary index key must terminate with a unique monotonic `MemoryId` (ULID) so concurrent writers never contend on shared mutable keys.
3. **Context-Window Discipline:** Enforce compact `summary` and bounded `body` sizes; store bulk artifacts (files, commits, transcripts) as typed `RefTarget` pointers rather than inline blobs.
4. **Read-First Performance:** Reads must never acquire write locks or block on background indexing/compaction.
